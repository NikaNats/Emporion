using System.Net.Sockets;
using Emporion.TradeProcessor.Data;
using Npgsql;

namespace Emporion.TradeProcessor;

/// <summary>
///     Batches are committed without waiting for the database's disk, so a crash of the database can lose
///     the newest of them. This keeps a copy of every stored trade until it is certain to be on disk, and
///     only then lets Kafka's offsets move past it. After a crash of the database the copies are stored
///     again; after a crash of this service Kafka repeats the trades.
/// </summary>
/// <remarks>
///     PostgreSQL writes its log in sequence. One small transaction that does wait for the disk therefore
///     confirms everything that was committed before it, unless the database crashed in between. All
///     confirmations use one session, which no crash survives: while it lives, there was none.
/// </remarks>
internal sealed class DiskConfirmation(
    NpgsqlDataSource dataSource,
    Func<TradeCopyBuffer, CancellationToken, Task<int>> storeAgain,
    Action<int, long> confirmed,
    ILogger logger)
{
    /// <summary>At this number of waiting trades the next batch has to wait for the disk after all.</summary>
    private const int MaxTrades = 50_000;

    private const int MaxAttempts = 5;

    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan ShutdownLimit = TimeSpan.FromSeconds(10);

    private sealed class Trades
    {
        // Room for one more batch. Memory that is never written to costs nothing.
        public TradeCopyBuffer Rows { get; } = new(MaxTrades + 12_000);
        public Dictionary<int, long> Offsets { get; } = [];

        /// <summary>The oldest session that was open when one of the trades was stored.</summary>
        public int Session { get; set; } = int.MaxValue;

        public void Clear()
        {
            Rows.Clear();
            Offsets.Clear();
            Session = int.MaxValue;
        }
    }

    private readonly Lock _lock = new();
    private readonly SemaphoreSlim _due = new(0);
    private readonly CancellationTokenSource _shutdown = new();
    private Trades _waiting = new(); // guarded by the lock
    private TaskCompletionSource? _roomAgain; // guarded by the lock
    private bool _completed; // guarded by the lock
    private bool _ended; // guarded by the lock

    private NpgsqlConnection? _connection;
    private int _serverProcess;
    private volatile int _session;

    /// <summary>To be read before a batch is stored, and given to <see cref="AddAsync" /> afterwards.</summary>
    public int Session => _session;

    /// <summary>Takes over a stored batch. Batches have to be added in the order in which they were read.</summary>
    public async ValueTask AddAsync(TradeBatch batch, int session)
    {
        while (true)
        {
            Task roomAgain;
            lock (_lock)
            {
                if (_ended) throw new InvalidOperationException("Stored trades can no longer be confirmed.");

                if (_waiting.Rows.Rows < MaxTrades)
                {
                    _waiting.Rows.Append(batch.CopyData);
                    foreach (var (partition, offset) in batch.Offsets) _waiting.Offsets[partition] = offset;
                    _waiting.Session = Math.Min(_waiting.Session, session);
                    return;
                }

                _roomAgain ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                roomAgain = _roomAgain.Task;
            }

            _due.Release();
            await roomAgain.ConfigureAwait(false);
        }
    }

    /// <summary>No more batches follow. <see cref="RunAsync" /> ends once the last ones are confirmed.</summary>
    public void Complete()
    {
        lock (_lock) _completed = true;
        _shutdown.CancelAfter(ShutdownLimit);
        _due.Release();
    }

    public async Task RunAsync()
    {
        var ct = _shutdown.Token;
        var trades = new Trades();
        try
        {
            while (true)
            {
                bool last;
                lock (_lock)
                {
                    last = _completed;
                    (trades, _waiting) = (_waiting, trades);
                    _roomAgain?.SetResult();
                    _roomAgain = null;
                }

                if (trades.Rows.Rows > 0 || (_connection is null && !last))
                    await ConfirmAsync(trades, ct).ConfigureAwait(false);
                foreach (var (partition, offset) in trades.Offsets) confirmed(partition, offset);
                trades.Clear();

                if (last) return;
                await _due.WaitAsync(Interval, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            lock (_lock)
            {
                _ended = true;
                _roomAgain?.SetResult();
            }

            await CloseAsync().ConfigureAwait(false);
        }
    }

    private async Task ConfirmAsync(Trades trades, CancellationToken ct)
    {
        var retryDelay = TimeSpan.FromSeconds(1);
        for (var attempt = 1; ; attempt++)
            try
            {
                if (_connection is null) await OpenAsync(ct).ConfigureAwait(false);

                // Stored before this session began, so a crash may have gone unnoticed.
                if (trades.Rows.Rows > 0 && trades.Session != _session)
                {
                    var lost = await storeAgain(trades.Rows, ct).ConfigureAwait(false);
                    logger.LogStoredAgain(lost, trades.Rows.Rows);
                    trades.Session = _session;
                }

                if (await WaitForDiskAsync(_connection!, ct).ConfigureAwait(false) == _serverProcess) return;

                // Something between here and the database replaced the session.
                throw new NpgsqlException("The database session has changed.", new IOException());
            }
            catch (Exception ex) when (ex is SocketException or NpgsqlException { IsTransient: true })
            {
                await CloseAsync().ConfigureAwait(false);
                if (attempt == MaxAttempts)
                    throw new InvalidOperationException("Stored trades could not be confirmed.", ex);

                logger.LogConfirmationFailed(attempt, MaxAttempts, ex.Message);
                await Task.Delay(retryDelay, ct).ConfigureAwait(false);
                retryDelay *= 2;
            }
    }

    private async Task OpenAsync(CancellationToken ct)
    {
        var connection = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        try
        {
            // Back to the server's own setting, which may include waiting for a replica.
            await using (var reset = new NpgsqlCommand("RESET synchronous_commit", connection))
            {
                await reset.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            _serverProcess = await WaitForDiskAsync(connection, ct).ConfigureAwait(false);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        _connection = connection;
        _session++; // only now, because a batch that sees the new number relies on the open session
    }

    /// <summary>
    ///     Commits a transaction that writes nothing but a message to the log. Without one PostgreSQL would
    ///     not wait for the disk.
    /// </summary>
    /// <returns>Identifies the session.</returns>
    private static async Task<int> WaitForDiskAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT pg_backend_pid() FROM pg_logical_emit_message(true, 'Emporion', ''::text)", connection);
        return (int)(await command.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
    }

    private async Task CloseAsync()
    {
        if (_connection is not { } connection) return;

        _connection = null;
        // It must not go back to the pool, because its commits wait for the disk.
        NpgsqlConnection.ClearPool(connection);
        await connection.DisposeAsync().ConfigureAwait(false);
    }
}

internal static partial class DiskConfirmationLogExtensions
{
    [LoggerMessage(EventId = 310, Level = LogLevel.Warning,
        Message = "The database connection was lost; {Lost:N0} of the last {Count:N0} trades were missing and are stored again")]
    public static partial void LogStoredAgain(this ILogger logger, int lost, int count);

    [LoggerMessage(EventId = 311, Level = LogLevel.Warning,
        Message = "Waiting for the database's disk failed (attempt {Attempt}/{Max}): {Reason}")]
    public static partial void LogConfirmationFailed(this ILogger logger, int attempt, int max, string reason);
}
