using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using Emporion.TradeProcessor.Data;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using StackExchange.Redis;

namespace Emporion.TradeProcessor;

/// <param name="Offset">
///     Up to where the partition is finished once this item is stored. Kafka's offsets count messages, so
///     only the last trade of a message carries the offset of that message. The trades before it carry the
///     previous one: a batch may end in the middle of a message, and the rest must be read again after a crash.
/// </param>
public readonly record struct TradeWorkItem(
    TradeBatchRow? Record,
    int Partition,
    long Offset,
    ActivityContext TraceContext = default)
{
    public static TradeWorkItem Skip(int partition, long offset) => new(null, partition, offset);

    /// <summary>Adds the trades of one message.</summary>
    internal static void AddMessage(
        List<TradeWorkItem> items,
        ReadOnlySpan<TradeMessage> trades,
        int partition,
        long offset,
        ActivityContext traceContext)
    {
        for (var i = 0; i < trades.Length; i++)
            items.Add(new TradeWorkItem(
                TradeBatchRow.FromMessage(in trades[i]),
                partition,
                i == trades.Length - 1 ? offset : offset - 1,
                traceContext));
    }
}

/// <summary>Trades that are stored together, and the last offset of each partition among them.</summary>
internal sealed class TradeBatch(int capacity)
{
    public List<TradeWorkItem> Items { get; } = [with(capacity)];
    public Dictionary<int, long> Offsets { get; } = [];
    public bool HasRecords { get; set; }
    public TradeCopyBuffer CopyData { get; } = new(capacity);

    // Only used while encoding; as long as the largest batch so far.
    private long[] _tradeIds = [];
    private int[] _positions = [];

    /// <summary>
    ///     Encodes the trades in the order of their IDs. They arrive grouped by instrument; PostgreSQL then
    ///     had to split half-filled index pages, and the index grew by a quarter more.
    /// </summary>
    public void Encode()
    {
        CopyData.Clear();
        if (_tradeIds.Length < Items.Count)
        {
            _tradeIds = new long[Math.Max(Items.Count, capacity)];
            _positions = new int[_tradeIds.Length];
        }

        // A poison-pill marker has no record. It is part of the batch so that its offset is
        // released together with the records before it.
        var items = CollectionsMarshal.AsSpan(Items);
        var count = 0;
        for (var i = 0; i < items.Length; i++)
            if (items[i].Record is { } record)
            {
                _tradeIds[count] = record.TradeId;
                _positions[count++] = i;
            }

        Array.Sort(_tradeIds, _positions, 0, count);
        foreach (var position in _positions.AsSpan(0, count))
            CopyData.Add(items[position].Record!.Value);
    }

    public void Clear()
    {
        Items.Clear();
        Offsets.Clear();
        CopyData.Clear();
        HasRecords = false;
    }
}

/// <summary>The index for searches by time, setting <c>TradeProcessor:TimeIndex</c>.</summary>
public enum TimeIndex
{
    /// <summary>
    ///     A summary per 32 pages, the default. Costs almost nothing to maintain, but knows no order: the
    ///     newest trades without a limit on the time are only found by reading the whole table.
    /// </summary>
    Brin,

    /// <summary>On time and symbol. Finds the newest trades of a symbol at once, but slows storing down.</summary>
    BTree
}

public sealed class Worker : BackgroundService
{
    private const int BatchSize = 10_000;

    /// <summary>Measured: four store more trades per second than three, a fifth adds nothing.</summary>
    private const int MaxBatchesInFlight = 4;

    /// <summary>With two, a new trade rarely waits for the commit of the trades before it.</summary>
    private const int MaxPartialBatchesInFlight = 2;

    /// <summary>Enough to fill the next batches; the Kafka client buffers far more on its own.</summary>
    private const int QueueCapacity = 4 * BatchSize;

    private const string Topic = "trades";

    /// <summary>How often the trades stored since the last time are added to <see cref="TimeIndex.Brin" />.</summary>
    private static readonly TimeSpan IndexSummaryInterval = TimeSpan.FromSeconds(10);

    /// <summary>Prices are for display, so nobody can use more than one per symbol and screen refresh.</summary>
    private static readonly TimeSpan TickerInterval = TimeSpan.FromMilliseconds(16);

    private const int OffsetDrainIntervalMessages = 1_000;

    /// <summary>The clock is only read once per this many messages.</summary>
    private const int DrainClockCheckMask = 63;

    private static readonly TimeSpan OffsetDrainIntervalTime = TimeSpan.FromMilliseconds(100);

    private static readonly Meter Meter = new("Emporion.TradeProcessor");
    private static readonly ActivitySource ActivitySource = new("Emporion.TradeProcessor");

    private static readonly Counter<long> TradesPersisted = Meter.CreateCounter<long>(
        "tradeprocessor.trades.persisted", "trades", "Total trades persisted to PostgreSQL");

    private static readonly Counter<long> TickerUpdates = Meter.CreateCounter<long>(
        "tradeprocessor.ticker.updates", "updates", "Total ticker updates published to Redis");

    private readonly IConfiguration _config;
    private readonly IConsumer<Ignore, TradeLogEntry> _consumer;

    // O(partitions) watermark instead of an unbounded per-message queue.
    private readonly ConcurrentDictionary<int, long> _committedOffsets = new();

    // Last value handed to the client (owned by the consume loop, then by shutdown).
    private readonly Dictionary<int, long> _storedOffsets = [];
    private readonly ILogger<Worker> _logger;
    private readonly IConnectionMultiplexer _redis;
    private readonly Channel<(string Symbol, long Price)> _redisChannel;

    // Newest price per symbol of the batch being published (owned by the DB writer loop).
    private readonly Dictionary<string, long> _latestPrices = [with(StringComparer.Ordinal)];

    private readonly TimeIndex _timeIndex;

    // Null if every commit waits for the disk itself.
    private readonly DiskConfirmation? _confirmation;
    private long _storedSinceSummary;

    // The last stored batch held trades that were already stored, as after a crash.
    private volatile bool _replaying;
    private readonly IServiceProvider _serviceProvider;
    private readonly Channel<TradeWorkItem> _tradeChannel;

    public Worker(
        ILogger<Worker> logger,
        IServiceProvider serviceProvider,
        IConsumer<Ignore, TradeLogEntry> consumer,
        IConnectionMultiplexer redis,
        IConfiguration config)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _timeIndex = config.GetValue("TradeProcessor:TimeIndex", TimeIndex.Brin);
        if (!WaitsForDisk(config))
        {
            var dataSource = serviceProvider.GetRequiredService<NpgsqlDataSource>();
            _confirmation = new DiskConfirmation(
                dataSource,
                async (rows, ct) => (await MergeAsync(dataSource, rows, ct).ConfigureAwait(false)).Inserted,
                MarkOffsetCommitted,
                logger);
        }

        _tradeChannel = Channel.CreateBounded<TradeWorkItem>(new BoundedChannelOptions(QueueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true
        });

        // The ticker is a latest-price view of already committed trades: if Redis stalls, the
        // oldest updates are discarded instead of slowing down persistence.
        _redisChannel = Channel.CreateBounded<(string Symbol, long Price)>(new BoundedChannelOptions(1_024)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = true
        });
    }

    /// <summary>
    ///     Setting <c>TradeProcessor:WaitForDisk</c>: whether every batch waits until the database has it on
    ///     disk, instead of confirming many batches together. See <see cref="DiskConfirmation" />.
    /// </summary>
    internal static bool WaitsForDisk(IConfiguration config) => config.GetValue("TradeProcessor:WaitForDisk", false);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogTradeProcessorStarting();

        await KafkaUtils.WaitForBrokerReady(_config, _logger, stoppingToken).ConfigureAwait(false);
        await KafkaUtils.EnsureTopicExistsAsync(_config, _logger, Topic).ConfigureAwait(false);

        await EnsureSchemaAsync(stoppingToken).ConfigureAwait(false);
        await WarmUpAsync(stoppingToken).ConfigureAwait(false);

        _consumer.Subscribe(Topic);
        _logger.LogKafkaConsumerSubscribed(Topic);

        using var faultCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var consumeToken = faultCts.Token;

        var consumeTask = Task.Run(() => ConsumeKafkaLoopAsync(consumeToken), CancellationToken.None);
        var confirmTask = _confirmation is null ? null : Task.Run(() => _confirmation.RunAsync(), CancellationToken.None);
        var dbTask = Task.Run(() => DbBatchWriterLoopAsync(stoppingToken, faultCts), CancellationToken.None);
        var redisTask = Task.Run(() => RedisPublisherLoopAsync(), CancellationToken.None);
        var indexTask = _timeIndex == TimeIndex.Brin ? SummarizeTimeIndexLoopAsync(consumeToken) : Task.CompletedTask;

        // Wait for either a fault in any worker OR host shutdown.
        List<Task> loops = [consumeTask, dbTask, redisTask];
        if (confirmTask is not null) loops.Add(confirmTask);
        var first = await Task.WhenAny(loops).ConfigureAwait(false);

        // Stop the consumer and signal the sibling loops to wind down.
        await faultCts.CancelAsync().ConfigureAwait(false);

        await indexTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing); // only searches depend on it

        // 1. Wait for the Kafka consumer to stop reading, then complete the input channel.
        //    A faulted loop must not skip the flush/commit/close below, so nothing throws yet.
        await consumeTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        _tradeChannel.Writer.TryComplete();

        // 2. Let the DB writer flush every in-flight batch and the database confirm all of them BEFORE
        //    committing offsets, and the Redis pump publish what was committed.
        await dbTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (confirmTask is not null)
        {
            _confirmation!.Complete();
            await confirmTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        _redisChannel.Writer.TryComplete();
        await redisTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        // 3. NOW it is safe to store final offsets, commit and close the consumer.
        DrainAndStoreOffsets();
        try
        {
            _consumer.Commit();
        }
        catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_NoOffset)
        {
            // Everything was already committed.
        }
        catch (Exception ex)
        {
            _logger.LogKafkaCommitError($"Final commit failed: {ex.Message}");
        }

        try
        {
            _consumer.Close();
        }
        catch
        {
            // Best-effort close
        }

        // 4. Surface the fault that stopped the pipeline so the host restarts the service.
        if (first.IsFaulted)
            await first.ConfigureAwait(false);
        await Task.WhenAll(loops).ConfigureAwait(false);
    }

    private async Task EnsureSchemaAsync(CancellationToken stoppingToken)
    {
        using var scope = _serviceProvider.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TradeDbContext>();
        // Building an index on a large table can take minutes; with the default limit of 30 seconds
        // the service would start over forever.
        db.Database.SetCommandTimeout(0);
        const string schema = """
                                             -- Instances that start together take turns, until all of this is done.
                                             SELECT pg_advisory_xact_lock(hashtext('Emporion.Trades.Schema'));
                                             -- The database server's clock, read for every row. It is declared STABLE on
                                             -- purpose: if a column default is VOLATILE, as clock_timestamp() itself is,
                                             -- COPY inserts and logs every row on its own instead of a page at a time.
                                             DO $clock$
                                             BEGIN
                                                 IF EXISTS (
                                                     SELECT 1 FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
                                                     WHERE p.oid = to_regprocedure('"TradeInsertedAt"()') AND l.lanname = 'internal'
                                                 ) THEN
                                                     RETURN;
                                                 END IF;

                                                 -- Without an interpreter in between, but only a superuser may create this one.
                                                 CREATE OR REPLACE FUNCTION "TradeInsertedAt"() RETURNS timestamp with time zone
                                                     LANGUAGE internal STABLE AS 'clock_timestamp';
                                             EXCEPTION
                                                 WHEN insufficient_privilege THEN
                                                     CREATE OR REPLACE FUNCTION "TradeInsertedAt"() RETURNS timestamp with time zone
                                                         LANGUAGE plpgsql STABLE AS 'BEGIN RETURN clock_timestamp(); END';
                                             END $clock$;
                                             CREATE TABLE IF NOT EXISTS "Trades" (
                                                 "Id" bigint GENERATED BY DEFAULT AS IDENTITY,
                                                 "TradeId" bigint NOT NULL,
                                                 "MakerOrderId" bigint NOT NULL,
                                                 "TakerOrderId" bigint NOT NULL,
                                                 "Price" bigint NOT NULL,
                                                 "Quantity" bigint NOT NULL,
                                                 "Symbol" text NOT NULL,
                                                 "Timestamp" bigint NOT NULL,
                                                 "InsertedAt" timestamp with time zone NOT NULL DEFAULT "TradeInsertedAt"(),
                                                 "LogId" bigint NOT NULL DEFAULT 0,
                                                 "MakerAccountId" bigint NOT NULL DEFAULT 0,
                                                 "TakerAccountId" bigint NOT NULL DEFAULT 0
                                             );
                                             -- Legacy volume upgrade MUST run before the unique
                                             -- index, otherwise old volumes without TradeId fail.
                                             DO $upgrade$
                                             BEGIN
                                                 IF NOT EXISTS (
                                                     SELECT 1 FROM information_schema.columns
                                                     WHERE table_schema = current_schema()
                                                       AND table_name = 'Trades'
                                                       AND column_name = 'TradeId'
                                                 ) THEN
                                                     ALTER TABLE "Trades" ADD COLUMN "TradeId" bigint;
                                                 END IF;

                                                 IF EXISTS (
                                                     SELECT 1 FROM information_schema.columns
                                                     WHERE table_schema = current_schema()
                                                       AND table_name = 'Trades'
                                                       AND column_name = 'TradeId'
                                                       AND is_nullable = 'YES'
                                                 ) THEN
                                                     UPDATE "Trades" SET "TradeId" = "Id" WHERE "TradeId" IS NULL;
                                                     ALTER TABLE "Trades" ALTER COLUMN "TradeId" SET NOT NULL;
                                                 END IF;

                                                 -- Each connection takes IDs in blocks. Otherwise parallel
                                                 -- batches wait for each other at the sequence, once per row.
                                                 -- This leaves gaps, so IDs only identify rows.
                                                 IF EXISTS (
                                                     SELECT 1 FROM information_schema.columns
                                                     WHERE table_schema = current_schema()
                                                       AND table_name = 'Trades'
                                                       AND column_name = 'Id'
                                                       AND is_identity = 'YES'
                                                 ) THEN
                                                     ALTER TABLE "Trades" ALTER COLUMN "Id" SET CACHE 1000;
                                                 END IF;
                                             END $upgrade$;

                                             -- A constant default does not rewrite the table. Rows from
                                             -- before log positions were used belong to log 0.
                                             ALTER TABLE "Trades"
                                                 ADD COLUMN IF NOT EXISTS "LogId" bigint NOT NULL DEFAULT 0,
                                                 ADD COLUMN IF NOT EXISTS "MakerAccountId" bigint NOT NULL DEFAULT 0,
                                                 ADD COLUMN IF NOT EXISTS "TakerAccountId" bigint NOT NULL DEFAULT 0,
                                                 ALTER COLUMN "InsertedAt" SET DEFAULT "TradeInsertedAt"();

                                             -- Trade IDs are positions in an order log, so they repeat when the
                                             -- topic is recreated: the old index on TradeId alone would then
                                             -- reject real trades.
                                             -- LogId comes first because it stays the same: PostgreSQL then sees that
                                             -- parallel batches each continue a run of trades, and fills the index pages
                                             -- instead of leaving them half empty. Existing tables keep their index,
                                             -- which can have the columns reversed.
                                             CREATE UNIQUE INDEX IF NOT EXISTS "IX_Trades_LogId_TradeId" ON "Trades" ("LogId", "TradeId");
                                             DROP INDEX IF EXISTS "IX_Trades_TradeId";
                                             -- The unique index is also the primary key. Earlier versions had the
                                             -- key on "Id", one more index to write for every trade that no query
                                             -- used. It stays if another table or a view depends on it.
                                             DO $key$
                                             DECLARE
                                                 id_key name;
                                             BEGIN
                                                 SELECT c.conname INTO id_key
                                                 FROM pg_constraint c
                                                 JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attname = 'Id'
                                                 WHERE c.conrelid = '"Trades"'::regclass AND c.contype = 'p'
                                                   AND c.conkey = ARRAY[a.attnum];

                                                 IF id_key IS NOT NULL THEN
                                                     EXECUTE format('ALTER TABLE "Trades" DROP CONSTRAINT %I', id_key);
                                                 END IF;

                                                 IF NOT EXISTS (
                                                     SELECT 1 FROM pg_constraint
                                                     WHERE conrelid = '"Trades"'::regclass AND contype = 'p'
                                                 ) THEN
                                                     ALTER TABLE "Trades" ADD CONSTRAINT "IX_Trades_LogId_TradeId"
                                                         PRIMARY KEY USING INDEX "IX_Trades_LogId_TradeId";
                                                 END IF;
                                             EXCEPTION
                                                 WHEN dependent_objects_still_exist THEN
                                                     RAISE NOTICE 'Keeping the primary key on "Trades"."Id"';
                                             END $key$;
                                             DROP INDEX IF EXISTS "IX_Trades_Symbol_Timestamp";
                                             DROP INDEX IF EXISTS "IX_Trades_Timestamp";
                                             """;
        // The other index is only dropped once its replacement exists.
        const string bTree = """

                                             -- The time comes first although searches are mostly for one symbol: new
                                             -- entries then go to the end of the index, which costs about a quarter less
                                             -- processor time per trade than an index by symbol. A search reads the index
                                             -- entries of the other symbols in its time range as well.
                                             CREATE INDEX IF NOT EXISTS "IX_Trades_Timestamp_Symbol" ON "Trades" ("Timestamp", "Symbol");
                                             DROP INDEX IF EXISTS "IX_Trades_Timestamp_Brin";
                                             """;
        const string brin = """

                                             -- Its own summaries need autovacuum, which falls behind at high rates and
                                             -- then logs a line for every range. See SummarizeTimeIndexLoopAsync.
                                             CREATE INDEX IF NOT EXISTS "IX_Trades_Timestamp_Brin" ON "Trades"
                                                 USING brin ("Timestamp") WITH (pages_per_range = 32, autosummarize = off);
                                             DROP INDEX IF EXISTS "IX_Trades_Timestamp_Symbol";
                                             """;
        var sql = schema + (_timeIndex == TimeIndex.Brin ? brin : bTree);
        await db.Database.ExecuteSqlRawAsync(sql, stoppingToken).ConfigureAwait(false);
    }

    /// <summary>
    ///     Adds new trades to the block range index on the time. Until then a search for a time range
    ///     still finds them, but has to read all of them.
    /// </summary>
    private async Task SummarizeTimeIndexLoopAsync(CancellationToken ct)
    {
        var dataSource = _serviceProvider.GetRequiredService<NpgsqlDataSource>();
        using var timer = new PeriodicTimer(IndexSummaryInterval);
        while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
        {
            if (Interlocked.Exchange(ref _storedSinceSummary, 0) == 0) continue;

            try
            {
                await SummarizeTimeIndexAsync(dataSource, ct).ConfigureAwait(false);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
            {
                // A vacuum is running, which does the same.
            }
            catch (Exception ex) when (ex is NpgsqlException or SocketException)
            {
                // Only searches depend on this; storing trades has its own error handling.
                _logger.LogIndexSummaryFailed(ex.Message);
            }
        }
    }

    internal static async Task SummarizeTimeIndexAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        // Waiting for a second would make PostgreSQL cancel a vacuum that is in the way, and on a
        // large table no vacuum would ever finish.
        await using var command = new NpgsqlCommand("""
                                                    SET LOCAL lock_timeout = '200ms';
                                                    SELECT brin_summarize_new_values('"IX_Trades_Timestamp_Brin"');
                                                    """, conn, tx);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    ///     Sends full batches through the whole storage path before the first trade arrives. This opens
    ///     the connections and gets the code compiled, which would otherwise delay the first trades.
    ///     Everything is rolled back.
    /// </summary>
    private async Task WarmUpAsync(CancellationToken ct)
    {
        const int rounds = 5;
        var dataSource = _serviceProvider.GetRequiredService<NpgsqlDataSource>();

        async Task RunAsync()
        {
            var batch = new TradeBatch(BatchSize);
            for (var i = 0; i < BatchSize; i++)
                batch.Items.Add(new TradeWorkItem(new TradeBatchRow(i, 1, 2, 1, 1, "WARMUP", i), 0, i));

            await using var conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
            for (var round = 0; round < rounds; round++)
            {
                await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
                await using (var createTemp = new NpgsqlCommand("""
                                                                -- Not while another instance that starts changes the table.
                                                                SELECT pg_advisory_xact_lock_shared(hashtext('Emporion.Trades.Schema'));
                                                                CREATE TEMP TABLE "_TradesWarmUp"
                                                                (LIKE "Trades" INCLUDING ALL) ON COMMIT DROP;
                                                                """, conn, tx))
                {
                    await createTemp.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                batch.Encode();
                await CopyAsync(conn, "_TradesWarmUp", batch.CopyData, ct).ConfigureAwait(false);
            }
        }

        try
        {
            await Task.WhenAll(Enumerable.Range(0, MaxBatchesInFlight).Select(_ => RunAsync())).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is NpgsqlException or SocketException)
        {
            // Storing trades does not depend on this, and has its own retries.
            _logger.LogWarning("Database warm-up failed: {Message}", ex.Message);
        }
    }

    private async Task ConsumeKafkaLoopAsync(CancellationToken token)
    {
        using var reader = new KafkaLogReader<TradeLogEntry>(
            _consumer, new TradeLogEntryDeserializer(new SymbolCache()), KafkaTracing.IsEnabled(_config));
        if (!reader.IsNative) _logger.LogManagedConsume();

        List<TradeWorkItem> workItems = [];
        var sinceLastDrain = 0;
        var drainClock = Stopwatch.StartNew();

        void DrainIfDue(bool force)
        {
            if (!force && ++sinceLastDrain < OffsetDrainIntervalMessages &&
                ((sinceLastDrain & DrainClockCheckMask) != 0 || drainClock.Elapsed < OffsetDrainIntervalTime))
                return;

            DrainAndStoreOffsets();
            sinceLastDrain = 0;
            drainClock.Restart();
        }

        try
        {
            while (!token.IsCancellationRequested)
            {
                DrainIfDue(force: true);

                try
                {
                    var found = reader.TryRead(10, out var logged);

                    while (found && !token.IsCancellationRequested)
                    {
                        // Redis publication happens only after the PostgreSQL commit (see
                        // PersistBatchWithRetryAsync) so clients never see phantom tickers.
                        ToWorkItems(in logged, workItems);
                        foreach (var workItem in workItems)
                            if (!_tradeChannel.Writer.TryWrite(workItem))
                                await _tradeChannel.Writer.WriteAsync(workItem, token).ConfigureAwait(false);

                        found = reader.TryRead(0, out logged);
                        DrainIfDue(force: false);
                    }
                }
                catch (KafkaException ex)
                {
                    if (ex.Error.IsFatal) throw;

                    _logger.LogKafkaConsumeWarning(ex.Error.Reason);
                    await Task.Delay(50, token).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
    }

    private void ToWorkItems(in LoggedMessage<TradeLogEntry> logged, List<TradeWorkItem> items)
    {
        items.Clear();
        var trades = logged.Value.Trades;
        if (trades.IsEmpty)
        {
            _logger.LogKafkaConsumeWarning($"Discarding unparsable trades at {Topic} [{logged.Partition}] @{logged.Offset}");

            // The skip travels through the batch channel so its offset is released only after
            // every earlier trade has been committed.
            items.Add(TradeWorkItem.Skip(logged.Partition, logged.Offset));
            return;
        }

        TradeWorkItem.AddMessage(items, trades, logged.Partition, logged.Offset, KafkaTracing.Extract(logged.Headers));
    }

    private void DrainAndStoreOffsets()
    {
        foreach (var (partition, offset) in _committedOffsets)
        {
            if (_storedOffsets.TryGetValue(partition, out var stored) && stored == offset) continue;

            try
            {
                // StoreOffset expects the next offset to read (offset + 1)
                _consumer.StoreOffset(new TopicPartitionOffset(Topic, partition, offset + 1));
                _storedOffsets[partition] = offset;
            }
            catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_State)
            {
                // Another instance owns the partition now and may be further ahead. It repeats at most
                // the batch that was in flight here, and the unique index drops those trades.
                _committedOffsets.TryRemove(KeyValuePair.Create(partition, offset));
                _storedOffsets.Remove(partition);
                _logger.LogPartitionReleased(Topic, partition);
            }
            catch (Exception ex)
            {
                _logger.LogKafkaCommitError(ex.Message);
            }
        }
    }

    /// <summary>
    ///     Stores trades in batches. While <see cref="MaxPartialBatchesInFlight" /> batches are being stored
    ///     only full ones may start: under light load a trade then waits for the oldest and shares the
    ///     next. Batches are released in the order in which they were read, whichever finishes first.
    /// </summary>
    private async Task DbBatchWriterLoopAsync(
        CancellationToken stoppingToken,
        CancellationTokenSource faultCts)
    {
        var dataSource = _serviceProvider.GetRequiredService<NpgsqlDataSource>();
        var inFlight = new Queue<(TradeBatch Batch, int Session, Task<int> Inserted)>(MaxBatchesInFlight);
        // First in, first out: a partly filled batch stays in front until it is stored.
        Queue<TradeBatch> idle = [with(MaxBatchesInFlight)];
        for (var i = 0; i < MaxBatchesInFlight; i++) idle.Enqueue(new TradeBatch(BatchSize));
        Task<bool>? moreTrades = null;

        async Task ReleaseOldestAsync()
        {
            var (batch, session, inserted) = inFlight.Peek();
            await ReleaseAsync(batch, session, await inserted.ConfigureAwait(false)).ConfigureAwait(false);
            inFlight.Dequeue();
            batch.Clear();
            idle.Enqueue(batch);
        }

        try
        {
            // Drain until the channel is completed so in-flight items are flushed on graceful shutdown.
            while (true)
            {
                while (idle.Count == 0 || (inFlight.TryPeek(out var oldest) && oldest.Inserted.IsCompleted))
                    await ReleaseOldestAsync().ConfigureAwait(false);

                var next = idle.Peek();
                Fill(next, _tradeChannel.Reader);

                if (next.Items.Count == 0)
                {
                    // The oldest batch is released as soon as it is stored, even if no trade follows.
                    moreTrades ??= _tradeChannel.Reader.WaitToReadAsync(CancellationToken.None).AsTask();
                    if (inFlight.Count > 0)
                        await Task.WhenAny(moreTrades, inFlight.Peek().Inserted).ConfigureAwait(false);
                    if (inFlight.Count > 0 && !moreTrades.IsCompleted) continue;

                    if (!await moreTrades.ConfigureAwait(false)) break;
                    moreTrades = null;
                    continue;
                }

                if (next.Items.Count < BatchSize && inFlight.Count >= MaxPartialBatchesInFlight)
                {
                    await ReleaseOldestAsync().ConfigureAwait(false);
                    continue;
                }

                idle.Dequeue();
                inFlight.Enqueue((next, _confirmation?.Session ?? 0, PersistBatchAsync(dataSource, next, stoppingToken)));
            }

            while (inFlight.Count > 0) await ReleaseOldestAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogWarning(
                "Shutdown 10s flush grace elapsed for {Count:N0} trades; Kafka will replay uncommitted offsets.",
                inFlight.Sum(static b => b.Batch.Items.Count));
        }
        catch (Exception)
        {
            await faultCts.CancelAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            // Only after a failure is anything left here. Later batches may have been stored, but their
            // offsets stay unreleased: Kafka repeats them and the unique index drops the repeats.
            foreach (var (_, _, inserted) in inFlight)
                await ((Task)inserted).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private static void Fill(TradeBatch batch, ChannelReader<TradeWorkItem> reader)
    {
        while (batch.Items.Count < BatchSize && reader.TryRead(out var item))
        {
            batch.Items.Add(item);
            batch.Offsets[item.Partition] = item.Offset;
            batch.HasRecords |= item.Record is not null;
        }
    }

    /// <summary>Stores a batch and returns how many of its trades were new.</summary>
    private async Task<int> PersistBatchAsync(
        NpgsqlDataSource dataSource, TradeBatch batch, CancellationToken stoppingToken)
    {
        // Poison-pill-only batch: nothing to persist, its offsets are released in order.
        if (!batch.HasRecords) return 0;

        // If the host stops before or during a batch, grant the database a clean
        // 10-second grace period instead of aborting the COPY immediately.
        using var flushCts = new CancellationTokenSource();
        using var reg = stoppingToken.Register(
            static state => ((CancellationTokenSource)state!).CancelAfter(TimeSpan.FromSeconds(10)),
            flushCts);

        batch.Encode();
        return await PersistBatchWithRetryAsync(dataSource, batch, flushCts.Token).ConfigureAwait(false);
    }

    /// <summary>Publishes the prices of a stored batch and lets Kafka's offsets move past it, at once or later.</summary>
    /// <param name="session">What <see cref="DiskConfirmation.Session" /> was before the batch was stored.</param>
    private async ValueTask ReleaseAsync(TradeBatch batch, int session, int insertedCount)
    {
        // Redis hears of a batch ONLY after PostgreSQL committed it, so everyone can read its trades.
        // A batch that is a pure repeat (the engine replays after a crash) holds old prices.
        _latestPrices.Clear();
        if (insertedCount > 0)
            CollectLatestPrices(batch.Items, _latestPrices);

        foreach (var (symbol, price) in _latestPrices)
            _redisChannel.Writer.TryWrite((symbol, price));

        // Offsets are only released once the trades are on the database's disk: a crash before
        // that replays the batch, and the unique index makes that replay harmless.
        if (_confirmation is not null)
        {
            await _confirmation.AddAsync(batch, session).ConfigureAwait(false);
            return;
        }

        foreach (var (partition, offset) in batch.Offsets)
            MarkOffsetCommitted(partition, offset);
    }

    /// <summary>Test seam: feed a work item through the real batch pipeline without reflection.</summary>
    internal ValueTask EnqueueWorkItemForTest(TradeWorkItem item)
        => _tradeChannel.Writer.WriteAsync(item);

    private void MarkOffsetCommitted(int partition, long offset)
        => _committedOffsets.AddOrUpdate(
            partition,
            static (_, added) => added,
            static (_, existing, added) => Math.Max(existing, added),
            offset);

    private async Task<int> PersistBatchWithRetryAsync(
        NpgsqlDataSource dataSource, TradeBatch batch, CancellationToken ct)
    {
        var retryDelay = TimeSpan.FromSeconds(1);
        const int maxRetries = 5;

        for (var attempt = 1; ; attempt++)
            try
            {
                // No listeners => StartActivity returns null.
                var links = CollectTraceLinks(batch.Items);
                using var batchActivity = links is not null
                    ? ActivitySource.StartActivity(
                        "TradeProcessor.PersistBatch", ActivityKind.Consumer, default(ActivityContext), links: links)
                    : null;

                var sw = Stopwatch.StartNew();

                // Repeats only follow a crash, so a batch goes straight into the table. If that hits a
                // trade that is already stored, nothing of the batch is kept and the slower path runs,
                // which stays in use until a batch without repeats shows that the replay is over.
                var recordCount = _replaying
                    ? -1
                    : await TryCopyAsync(dataSource, batch, ct).ConfigureAwait(false);
                var insertedCount = recordCount;

                if (recordCount < 0)
                {
                    (recordCount, insertedCount) =
                        await MergeAsync(dataSource, batch.CopyData, ct).ConfigureAwait(false);
                    _replaying = insertedCount < recordCount;
                }

                sw.Stop();

                TradesPersisted.Add(insertedCount);
                Interlocked.Add(ref _storedSinceSummary, insertedCount);
                _logger.LogBatchSaved(insertedCount, recordCount - insertedCount, sw.ElapsedMilliseconds);
                return insertedCount;
            }
            // Only transient infrastructure failures are retried; permanent SQL/schema
            // errors fail fast instead of stalling the pipeline for 15 seconds.
            catch (Exception ex) when (ex is SocketException or NpgsqlException { IsTransient: true })
            {
                if (attempt == maxRetries)
                {
                    _logger.LogCritical(ex, "Failed to persist trades batch after {Max} attempts.", maxRetries);
                    throw new InvalidOperationException("Postgres persistence failed permanently.", ex);
                }

                _logger.LogWarning(
                    "Database write failed (Attempt {Attempt}/{Max}). Retrying in {Delay}ms... Error: {Msg}",
                    attempt, maxRetries, retryDelay.TotalMilliseconds, ex.Message);

                await Task.Delay(retryDelay, ct).ConfigureAwait(false);
                retryDelay *= 2;
            }
    }

    /// <summary>
    ///     Copies a batch straight into the table in one statement, which is also its transaction.
    ///     Returns the number of trades, or -1 if one was stored before; then none of the batch was kept.
    /// </summary>
    private static async Task<int> TryCopyAsync(
        NpgsqlDataSource dataSource, TradeBatch batch, CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        try
        {
            // InsertedAt comes from the column default, the clock of the database server.
            await CopyAsync(conn, "Trades", batch.CopyData, ct).ConfigureAwait(false);
            return batch.CopyData.Rows;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            return -1;
        }
    }

    /// <summary>Stores those trades that are not stored yet, through a staging table.</summary>
    private static async Task<(int Records, int Inserted)> MergeAsync(
        NpgsqlDataSource dataSource, TradeCopyBuffer rows, CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (var createTemp = new NpgsqlCommand($"""
                                                         CREATE TEMP TABLE "_TradesStaging" ON COMMIT DROP AS
                                                         SELECT {TradeCopyBuffer.Columns} FROM "Trades" WITH NO DATA;
                                                         """, conn, tx))
        {
            await createTemp.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await CopyAsync(conn, "_TradesStaging", rows, ct).ConfigureAwait(false);

        int insertedCount;
        await using (var mergeCmd = new NpgsqlCommand($"""
                                                       INSERT INTO "Trades" ({TradeCopyBuffer.Columns})
                                                       SELECT {TradeCopyBuffer.Columns} FROM "_TradesStaging"
                                                       ON CONFLICT ("LogId", "TradeId") DO NOTHING;
                                                       """, conn, tx))
        {
            insertedCount = await mergeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return (rows.Rows, insertedCount);
    }

    private static async Task CopyAsync(
        NpgsqlConnection conn, string table, TradeCopyBuffer rows, CancellationToken ct)
    {
        await using var stream = await conn.BeginRawBinaryCopyAsync($"""
                                                                     COPY "{table}" ({TradeCopyBuffer.Columns})
                                                                     FROM STDIN (FORMAT BINARY)
                                                                     """, ct).ConfigureAwait(false);
        try
        {
            await stream.WriteAsync(rows.Complete(), ct).ConfigureAwait(false);
        }
        catch
        {
            // Disposing the stream ends the import successfully, which would store part of the batch.
            await stream.CancelAsync().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            throw;
        }
    }

    // The loops over a batch are kept out of the async methods above on purpose. When a loop inside
    // a large async method became hot, the JIT compiled all of it on the spot, which held up the
    // first big batch for seven seconds. These small methods are compiled in the background.

    /// <summary>Links sampled producer traces to the batch span; bounded, since a batch can hold thousands.</summary>
    private static List<ActivityLink>? CollectTraceLinks(List<TradeWorkItem> batch)
    {
        const int maxLinks = 16;
        List<ActivityLink>? links = null;
        foreach (ref readonly var item in CollectionsMarshal.AsSpan(batch))
        {
            if (item.TraceContext == default) continue;

            (links ??= [with(maxLinks)]).Add(new ActivityLink(item.TraceContext));
            if (links.Count == maxLinks) break;
        }

        return links;
    }

    private static void CollectLatestPrices(List<TradeWorkItem> batch, Dictionary<string, long> latestPrices)
    {
        foreach (ref readonly var item in CollectionsMarshal.AsSpan(batch))
            if (item.Record is { } record)
                latestPrices[record.Symbol] = record.Price;
    }

    private async Task RedisPublisherLoopAsync()
    {
        var redisDb = _redis.GetDatabase();
        var latestBySymbol = new Dictionary<string, long>(StringComparer.Ordinal);

        try
        {
            // Drains committed trades until the channel is completed by ExecuteAsync.
            while (await _redisChannel.Reader.WaitToReadAsync(CancellationToken.None).ConfigureAwait(false))
            {
                latestBySymbol.Clear();

                // Coalesce whatever queued up while the previous publish was in flight.
                while (_redisChannel.Reader.TryRead(out var update))
                    latestBySymbol[update.Symbol] = update.Price;

                if (latestBySymbol.Count == 0) continue;

                var pause = Task.Delay(TickerInterval);
                var batchTasks = new List<Task>(latestBySymbol.Count * 2);
                foreach (var (symbol, price) in latestBySymbol)
                {
                    var payload = FormatRedisPayload(symbol, price);
                    batchTasks.Add(redisDb.StringSetAsync($"ticker:{symbol}", price));
                    batchTasks.Add(redisDb.PublishAsync(RedisChannel.Literal("market_updates"), payload));
                }

                try
                {
                    await Task.WhenAll(batchTasks).WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
                    TickerUpdates.Add(latestBySymbol.Count);
                }
                catch (Exception ex)
                {
                    // Redis failures are now visible instead of being swallowed by FireAndForget.
                    _logger.LogWarning("Redis ticker update failed: {Message}", ex.Message);
                }

                // The first price after a quiet time goes out at once, later ones wait their turn.
                await pause.ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>
    ///     Builds "SYMBOL:price" with a single allocation. No symbol-sized stackalloc,
    ///     so no symbol length can ever overflow the stack.
    /// </summary>
    internal static string FormatRedisPayload(string symbol, long price)
    {
        Span<char> priceBuffer = stackalloc char[21];
        price.TryFormat(priceBuffer, out var priceLength);

        return string.Create(symbol.Length + 1 + priceLength, (symbol, price), static (span, state) =>
        {
            state.symbol.AsSpan().CopyTo(span);
            span[state.symbol.Length] = ':';
            state.price.TryFormat(span[(state.symbol.Length + 1)..], out _);
        });
    }
}

internal static partial class TradeProcessorLogExtensions
{
    [LoggerMessage(EventId = 301, Level = LogLevel.Information, Message = "TradeProcessor Worker starting...")]
    public static partial void LogTradeProcessorStarting(this ILogger logger);

    [LoggerMessage(EventId = 302, Level = LogLevel.Information,
        Message = "Trade Processor Started. Listening to topic '{Topic}'...")]
    public static partial void LogKafkaConsumerSubscribed(this ILogger logger, string topic);

    [LoggerMessage(EventId = 303, Level = LogLevel.Warning, Message = "Kafka Consume Warning: {Reason}. Retrying...")]
    public static partial void LogKafkaConsumeWarning(this ILogger logger, string reason);

    [LoggerMessage(EventId = 304, Level = LogLevel.Warning, Message = "Failed to commit Kafka offsets: {Message}")]
    public static partial void LogKafkaCommitError(this ILogger logger, string message);

    [LoggerMessage(EventId = 305, Level = LogLevel.Information,
        Message = "Saved {Count:N0} trades to database in {Time}ms ({Repeats:N0} repeats dropped)")]
    public static partial void LogBatchSaved(this ILogger logger, int count, int repeats, long time);

    [LoggerMessage(EventId = 306, Level = LogLevel.Information,
        Message = "{Topic} [{Partition}] is now processed by another instance")]
    public static partial void LogPartitionReleased(this ILogger logger, string topic, int partition);

    [LoggerMessage(EventId = 307, Level = LogLevel.Warning,
        Message = "The Kafka client's native handle was not found; trades are read through its public API, which allocates per trade.")]
    public static partial void LogManagedConsume(this ILogger logger);

    [LoggerMessage(EventId = 308, Level = LogLevel.Warning,
        Message = "The index on the time was not updated, searches by time may be slow: {Message}")]
    public static partial void LogIndexSummaryFailed(this ILogger logger, string message);
}
