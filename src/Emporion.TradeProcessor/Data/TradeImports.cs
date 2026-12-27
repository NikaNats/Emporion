using System.Diagnostics;
using Npgsql;

namespace Emporion.TradeProcessor.Data;

/// <summary>
///     Copies batches into the table. After each one the next COPY is started on the same connection, before
///     there is anything to store: the database has then already agreed when trades arrive, and they are sent
///     at once instead of after another round trip.
/// </summary>
/// <remarks>
///     A started COPY is an open transaction that holds a snapshot and a lock on the table. That would keep
///     VACUUM from cleaning up and other instances from changing the table, so it is ended, without any rows,
///     if no batch needs it within <see cref="MaxAge" />.
/// </remarks>
internal sealed class TradeImports : IAsyncDisposable
{
    internal static readonly TimeSpan MaxAge = TimeSpan.FromSeconds(1);

    private sealed record Import(NpgsqlConnection Connection, Stream Stream);

    private readonly record struct Started(Task<Import> Task, long At);

    private readonly NpgsqlDataSource _dataSource;
    private readonly int _maxStarted;
    private readonly Lock _lock = new();
    private readonly List<Started> _started = []; // guarded by the lock, oldest first
    private readonly CancellationTokenSource _stopping = new();
    private readonly Task _expiry;
    private bool _disposed; // guarded by the lock

    /// <param name="dataSource">Where the table is.</param>
    /// <param name="maxStarted">As many as are used at the same time.</param>
    public TradeImports(NpgsqlDataSource dataSource, int maxStarted)
    {
        _dataSource = dataSource;
        _maxStarted = maxStarted;
        _expiry = Task.Run(EndUnusedAsync);
    }

    /// <summary>Started and waiting for a batch.</summary>
    internal int StartedCount
    {
        get
        {
            lock (_lock) return _started.Count;
        }
    }

    /// <summary>
    ///     Stores all rows in one statement, which is also its transaction. If it fails, none of them is kept.
    /// </summary>
    public async Task StoreAsync(TradeCopyBuffer rows, CancellationToken ct)
    {
        var import = await TakeAsync().ConfigureAwait(false) ??
                     await OpenAsync(ct).ConfigureAwait(false);
        try
        {
            await WriteAsync(import.Stream, rows, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            await import.Connection.DisposeAsync().ConfigureAwait(false);
            // The others were most likely lost together with this one.
            if (ex is not PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
                await EndAsync(TakeOlderThan(TimeSpan.Zero)).ConfigureAwait(false);
            throw;
        }

        if (!TryStartNext(import.Connection)) await import.Connection.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>Starts a COPY into a table with the columns of the trades.</summary>
    public static async Task<Stream> BeginAsync(NpgsqlConnection connection, string table, CancellationToken ct)
        => await connection.BeginRawBinaryCopyAsync($"""
                                                     COPY "{table}" ({TradeCopyBuffer.Columns})
                                                     FROM STDIN (FORMAT BINARY)
                                                     """, ct).ConfigureAwait(false);

    /// <summary>Sends all rows and ends the COPY.</summary>
    public static async Task WriteAsync(Stream import, TradeCopyBuffer rows, CancellationToken ct)
    {
        await using var _ = import.ConfigureAwait(false);
        try
        {
            await import.WriteAsync(rows.Complete(), ct).ConfigureAwait(false);
        }
        catch
        {
            // Disposing the stream ends the import successfully, which would store part of the batch.
            await ((NpgsqlRawCopyStream)import).CancelAsync().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            throw;
        }
    }

    private async Task<Import> OpenAsync(CancellationToken ct)
    {
        var connection = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await StartAsync(connection, ct).ConfigureAwait(false);
    }

    private static async Task<Import> StartAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        try
        {
            return new Import(connection, await BeginAsync(connection, "Trades", ct).ConfigureAwait(false));
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private bool TryStartNext(NpgsqlConnection connection)
    {
        lock (_lock)
        {
            if (_disposed || _started.Count >= _maxStarted) return false;

            _started.Add(new Started(StartAsync(connection, CancellationToken.None), Stopwatch.GetTimestamp()));
            return true;
        }
    }

    /// <summary>Returns the newest one that is ready, or else the newest that soon will be.</summary>
    private async Task<Import?> TakeAsync()
    {
        while (true)
        {
            Started started;
            lock (_lock)
            {
                if (_started.Count == 0) return null;

                var index = _started.FindLastIndex(static s => s.Task.IsCompleted);
                if (index < 0) index = _started.Count - 1;
                started = _started[index];
                _started.RemoveAt(index);
            }

            try
            {
                return await started.Task.ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is NpgsqlException or IOException)
            {
                // Nothing was sent yet, so this does not count as a failed attempt.
            }
        }
    }

    private Started[] TakeOlderThan(TimeSpan age)
    {
        lock (_lock)
        {
            var old = _started.FindAll(s => Stopwatch.GetElapsedTime(s.At) >= age).ToArray();
            _started.RemoveAll(s => old.Contains(s));
            return old;
        }
    }

    private async Task EndUnusedAsync()
    {
        using var timer = new PeriodicTimer(MaxAge / 2);
        try
        {
            while (await timer.WaitForNextTickAsync(_stopping.Token).ConfigureAwait(false))
                await EndAsync(TakeOlderThan(MaxAge)).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static async Task EndAsync(Started[] imports)
    {
        foreach (var started in imports)
            try
            {
                var import = await started.Task.ConfigureAwait(false);
                await using var _ = import.Connection.ConfigureAwait(false);
                // Cancelling it would leave an error in the database's log.
                await WriteAsync(import.Stream, new TradeCopyBuffer(0), CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is NpgsqlException or IOException)
            {
                // The connection is gone, and the COPY with it.
            }
    }

    /// <summary>No batch may be on its way any more.</summary>
    public async ValueTask DisposeAsync()
    {
        lock (_lock) _disposed = true;
        await _stopping.CancelAsync().ConfigureAwait(false);
        await _expiry.ConfigureAwait(false);
        await EndAsync(TakeOlderThan(TimeSpan.Zero)).ConfigureAwait(false);
        _stopping.Dispose();
    }
}
