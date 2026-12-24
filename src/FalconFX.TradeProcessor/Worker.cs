using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;
using Confluent.Kafka;
using FalconFX.Protos;
using FalconFX.ServiceDefaults;
using FalconFX.TradeProcessor.Data;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using NpgsqlTypes;
using StackExchange.Redis;

namespace FalconFX.TradeProcessor;

public readonly record struct TradeWorkItem(
    TradeBatchRow? Record,
    int Partition,
    long Offset,
    ActivityContext TraceContext = default)
{
    public static TradeWorkItem Skip(int partition, long offset) => new(null, partition, offset);
}

public sealed class Worker : BackgroundService
{
    private const int BatchSize = 10_000;
    private const string Topic = "trades";
    private const int OffsetDrainIntervalMessages = 1_000;

    /// <summary>The clock is only read once per this many messages.</summary>
    private const int DrainClockCheckMask = 63;

    private static readonly TimeSpan OffsetDrainIntervalTime = TimeSpan.FromMilliseconds(100);

    private static readonly Meter Meter = new("FalconFX.TradeProcessor");
    private static readonly ActivitySource ActivitySource = new("FalconFX.TradeProcessor");

    private static readonly Counter<long> TradesPersisted = Meter.CreateCounter<long>(
        "tradeprocessor.trades.persisted", "trades", "Total trades persisted to PostgreSQL");

    private static readonly Counter<long> TickerUpdates = Meter.CreateCounter<long>(
        "tradeprocessor.ticker.updates", "updates", "Total ticker updates published to Redis");

    private readonly IConfiguration _config;
    private readonly IConsumer<Ignore, TradeMessage> _consumer;

    // O(partitions) watermark instead of an unbounded per-message queue.
    private readonly ConcurrentDictionary<int, long> _committedOffsets = new();

    // Last value handed to the client (owned by the consume loop, then by shutdown).
    private readonly Dictionary<int, long> _storedOffsets = [];
    private readonly ILogger<Worker> _logger;
    private readonly IConnectionMultiplexer _redis;
    private readonly Channel<(string Symbol, long Price)> _redisChannel;

    // Newest price per symbol of the batch being published (owned by the DB writer loop).
    private readonly Dictionary<string, long> _latestPrices = [with(StringComparer.Ordinal)];
    private readonly IServiceProvider _serviceProvider;
    private readonly Channel<TradeWorkItem> _tradeChannel;

    public Worker(
        ILogger<Worker> logger,
        IServiceProvider serviceProvider,
        IConsumer<Ignore, TradeMessage> consumer,
        IConnectionMultiplexer redis,
        IConfiguration config)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        _config = config ?? throw new ArgumentNullException(nameof(config));

        _tradeChannel = Channel.CreateBounded<TradeWorkItem>(new BoundedChannelOptions(500_000)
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

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogTradeProcessorStarting();

        await KafkaUtils.WaitForBrokerReady(_config, _logger, stoppingToken).ConfigureAwait(false);
        await KafkaUtils.EnsureTopicExistsAsync(_config, _logger, Topic).ConfigureAwait(false);

        await EnsureSchemaAsync(stoppingToken).ConfigureAwait(false);

        _consumer.Subscribe(Topic);
        _logger.LogKafkaConsumerSubscribed(Topic);

        using var faultCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var consumeToken = faultCts.Token;

        var consumeTask = Task.Run(() => ConsumeKafkaLoopAsync(consumeToken), CancellationToken.None);
        var dbTask = Task.Run(() => DbBatchWriterLoopAsync(stoppingToken, faultCts), CancellationToken.None);
        var redisTask = Task.Run(() => RedisPublisherLoopAsync(), CancellationToken.None);

        // Wait for either a fault in any worker OR host shutdown.
        var first = await Task.WhenAny(consumeTask, dbTask, redisTask).ConfigureAwait(false);

        // Stop the consumer and signal the sibling loops to wind down.
        await faultCts.CancelAsync().ConfigureAwait(false);

        // 1. Wait for the Kafka consumer to stop reading, then complete the input channel.
        //    A faulted loop must not skip the flush/commit/close below, so nothing throws yet.
        await consumeTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        _tradeChannel.Writer.TryComplete();

        // 2. Let the DB writer flush every in-flight batch BEFORE committing offsets, and the
        //    Redis pump publish what was committed.
        await dbTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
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
        await Task.WhenAll(consumeTask, dbTask, redisTask).ConfigureAwait(false);
    }

    private async Task EnsureSchemaAsync(CancellationToken stoppingToken)
    {
        using var scope = _serviceProvider.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TradeDbContext>();
        await db.Database.ExecuteSqlRawAsync("""
                                             CREATE TABLE IF NOT EXISTS "Trades" (
                                                 "Id" bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                                                 "TradeId" bigint NOT NULL,
                                                 "MakerOrderId" bigint NOT NULL,
                                                 "TakerOrderId" bigint NOT NULL,
                                                 "Price" bigint NOT NULL,
                                                 "Quantity" bigint NOT NULL,
                                                 "Symbol" text NOT NULL,
                                                 "Timestamp" bigint NOT NULL,
                                                 "InsertedAt" timestamp with time zone NOT NULL,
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
                                             END $upgrade$;

                                             -- A constant default does not rewrite the table. Rows from
                                             -- before log positions were used belong to log 0.
                                             ALTER TABLE "Trades"
                                                 ADD COLUMN IF NOT EXISTS "LogId" bigint NOT NULL DEFAULT 0,
                                                 ADD COLUMN IF NOT EXISTS "MakerAccountId" bigint NOT NULL DEFAULT 0,
                                                 ADD COLUMN IF NOT EXISTS "TakerAccountId" bigint NOT NULL DEFAULT 0;

                                             -- Trade IDs are positions in an order log, so they repeat when the
                                             -- topic is recreated: the old index on TradeId alone would then
                                             -- reject real trades.
                                             CREATE UNIQUE INDEX IF NOT EXISTS "IX_Trades_LogId_TradeId" ON "Trades" ("LogId", "TradeId");
                                             DROP INDEX IF EXISTS "IX_Trades_TradeId";
                                             CREATE INDEX IF NOT EXISTS "IX_Trades_Symbol_Timestamp" ON "Trades" ("Symbol", "Timestamp");
                                             CREATE INDEX IF NOT EXISTS "IX_Trades_Timestamp" ON "Trades" ("Timestamp");
                                             """, stoppingToken).ConfigureAwait(false);
    }

    private async Task ConsumeKafkaLoopAsync(CancellationToken token)
    {
        using var reader = new KafkaLogReader<TradeMessage>(
            _consumer, new TradeMessageDeserializer(new SymbolCache()), KafkaTracing.IsEnabled(_config));
        if (!reader.IsNative) _logger.LogManagedConsume();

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
                        var workItem = ToWorkItem(in logged);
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

    private TradeWorkItem ToWorkItem(in LoggedMessage<TradeMessage> logged)
    {
        ref readonly var trade = ref logged.Value;
        if (trade.IsMalformed)
        {
            _logger.LogKafkaConsumeWarning($"Discarding unparsable trade at {Topic} [{logged.Partition}] @{logged.Offset}");

            // The skip travels through the batch channel so its offset is released only after
            // every earlier trade has been committed.
            return TradeWorkItem.Skip(logged.Partition, logged.Offset);
        }

        return new TradeWorkItem(
            TradeBatchRow.FromMessage(in trade),
            logged.Partition,
            logged.Offset,
            KafkaTracing.Extract(logged.Headers));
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

    private async Task DbBatchWriterLoopAsync(
        CancellationToken stoppingToken,
        CancellationTokenSource faultCts)
    {
        var batch = new List<TradeWorkItem>(BatchSize);
        var partitionOffsets = new Dictionary<int, long>();
        var dataSource = _serviceProvider.GetRequiredService<NpgsqlDataSource>();

        try
        {
            // Drain until the channel is completed so in-flight items are flushed on graceful shutdown.
            while (await _tradeChannel.Reader.WaitToReadAsync(CancellationToken.None).ConfigureAwait(false))
            {
                var hasRecords = false;
                while (batch.Count < BatchSize && _tradeChannel.Reader.TryRead(out var item))
                {
                    batch.Add(item);
                    hasRecords |= item.Record is not null;
                }

                if (batch.Count == 0) continue;

                if (!hasRecords)
                {
                    // Poison-pill-only batch: nothing to persist, release offsets in order.
                    foreach (var item in batch)
                        MarkOffsetCommitted(item.Partition, item.Offset);
                    batch.Clear();
                    continue;
                }

                // If the host stops before or during a batch, grant the database a clean
                // 10-second grace period instead of aborting the COPY immediately.
                using var flushCts = new CancellationTokenSource();
                using var reg = stoppingToken.Register(
                    static state => ((CancellationTokenSource)state!).CancelAfter(TimeSpan.FromSeconds(10)),
                    flushCts);

                if (stoppingToken.IsCancellationRequested)
                    flushCts.CancelAfter(TimeSpan.FromSeconds(10));

                try
                {
                    await PersistBatchWithRetryAsync(dataSource, batch, partitionOffsets, flushCts.Token)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    _logger.LogWarning(
                        "Shutdown 10s flush grace elapsed for {Count:N0} trades; Kafka will replay uncommitted offsets.",
                        batch.Count);
                    batch.Clear();
                    partitionOffsets.Clear();
                    break;
                }

                batch.Clear();
                partitionOffsets.Clear();
            }
        }
        catch (Exception)
        {
            await faultCts.CancelAsync().ConfigureAwait(false);
            throw;
        }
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

    private async Task PersistBatchWithRetryAsync(
        NpgsqlDataSource dataSource,
        List<TradeWorkItem> batch,
        Dictionary<int, long> partitionOffsets,
        CancellationToken ct)
    {
        var retryDelay = TimeSpan.FromSeconds(1);
        const int maxRetries = 5;

        for (var attempt = 1;; attempt++)
            try
            {
                // No listeners => StartActivity returns null.
                var links = CollectTraceLinks(batch);
                using var batchActivity = links is not null
                    ? ActivitySource.StartActivity(
                        "TradeProcessor.PersistBatch", ActivityKind.Consumer, default(ActivityContext), links: links)
                    : null;

                var sw = Stopwatch.StartNew();

                await using var conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
                await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
                int recordCount;
                int insertedCount;

                // Staging table enables idempotent deduplication while preserving binary COPY speed.
                await using (var createTemp = new NpgsqlCommand("""
                                                               CREATE TEMP TABLE IF NOT EXISTS "_TradesStaging" (
                                                                   "LogId" bigint NOT NULL,
                                                                   "TradeId" bigint NOT NULL,
                                                                   "MakerOrderId" bigint NOT NULL,
                                                                   "TakerOrderId" bigint NOT NULL,
                                                                   "MakerAccountId" bigint NOT NULL,
                                                                   "TakerAccountId" bigint NOT NULL,
                                                                   "Price" bigint NOT NULL,
                                                                   "Quantity" bigint NOT NULL,
                                                                   "Symbol" text NOT NULL,
                                                                   "Timestamp" bigint NOT NULL
                                                               ) ON COMMIT DELETE ROWS;
                                                               """, conn, tx))
                {
                    await createTemp.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await using (var writer = await conn.BeginBinaryImportAsync("""
                                                                            COPY "_TradesStaging" ("LogId", "TradeId", "MakerOrderId", "TakerOrderId", "MakerAccountId", "TakerAccountId", "Price", "Quantity", "Symbol", "Timestamp")
                                                                            FROM STDIN (FORMAT BINARY)
                                                                            """, ct).ConfigureAwait(false))
                {
                    recordCount = WriteRows(writer, batch, partitionOffsets);
                    await writer.CompleteAsync(ct).ConfigureAwait(false);
                }

                // clock_timestamp() stamps the commit-side wall-clock on the database server,
                // making InsertedAt - Timestamp a true end-to-disk latency metric.
                await using (var mergeCmd = new NpgsqlCommand("""
                                                              INSERT INTO "Trades" ("LogId", "TradeId", "MakerOrderId", "TakerOrderId", "MakerAccountId", "TakerAccountId", "Price", "Quantity", "Symbol", "Timestamp", "InsertedAt")
                                                              SELECT "LogId", "TradeId", "MakerOrderId", "TakerOrderId", "MakerAccountId", "TakerAccountId", "Price", "Quantity", "Symbol", "Timestamp", clock_timestamp()
                                                              FROM "_TradesStaging"
                                                              ON CONFLICT ("LogId", "TradeId") DO NOTHING;
                                                              """, conn, tx))
                {
                    insertedCount = await mergeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                sw.Stop();

                // Publish to Redis ONLY after PostgreSQL durably committed the batch.
                // A batch that is a pure repeat (the engine replays after a crash) holds old prices.
                _latestPrices.Clear();
                if (insertedCount > 0)
                    CollectLatestPrices(batch, _latestPrices);

                foreach (var (symbol, price) in _latestPrices)
                    _redisChannel.Writer.TryWrite((symbol, price));

                // Offsets are only released after the transaction committed: a crash before
                // this point replays the batch, and ON CONFLICT makes that replay harmless.
                foreach (var (partition, offset) in partitionOffsets)
                    MarkOffsetCommitted(partition, offset);

                TradesPersisted.Add(insertedCount);
                _logger.LogBatchSaved(insertedCount, recordCount - insertedCount, sw.ElapsedMilliseconds);
                return;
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

    // The loops over a batch are kept out of the async method above on purpose. It is large, and when a
    // loop inside it became hot the JIT compiled all of it on the spot, which held up the first
    // big batch for seven seconds. These small methods are compiled in the background.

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

    /// <summary>Copies the trades of a batch to the import and returns how many there were.</summary>
    private static int WriteRows(
        NpgsqlBinaryImporter writer, List<TradeWorkItem> batch, Dictionary<int, long> partitionOffsets)
    {
        var recordCount = 0;
        foreach (ref readonly var item in CollectionsMarshal.AsSpan(batch))
        {
            // A poison-pill marker has no record. It shares this transaction's commit boundary so
            // its offset is released together with the records before it.
            if (item.Record is { } record)
            {
                WriteRow(writer, in record);
                recordCount++;
            }

            partitionOffsets[item.Partition] = item.Offset;
        }

        return recordCount;
    }

    // Synchronous writes target Npgsql's internal binary buffer; only the final flush is
    // async. This removes ~80k state machines per batch.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void WriteRow(NpgsqlBinaryImporter writer, in TradeBatchRow row)
    {
        writer.StartRow();
        writer.Write(row.LogId, NpgsqlDbType.Bigint);
        writer.Write(row.TradeId, NpgsqlDbType.Bigint);
        writer.Write(row.MakerOrderId, NpgsqlDbType.Bigint);
        writer.Write(row.TakerOrderId, NpgsqlDbType.Bigint);
        writer.Write(row.MakerAccountId, NpgsqlDbType.Bigint);
        writer.Write(row.TakerAccountId, NpgsqlDbType.Bigint);
        writer.Write(row.Price, NpgsqlDbType.Bigint);
        writer.Write(row.Quantity, NpgsqlDbType.Bigint);
        writer.Write(row.Symbol, NpgsqlDbType.Text);
        writer.Write(row.Timestamp, NpgsqlDbType.Bigint);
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
}
