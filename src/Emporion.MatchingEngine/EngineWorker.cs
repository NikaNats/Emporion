using System.Diagnostics;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Confluent.Kafka;
using Emporion.MatchingEngine.Models;
using Emporion.MatchingEngine.Services;
using Emporion.Protos;
using Emporion.ServiceDefaults;

namespace Emporion.MatchingEngine;

/// <summary>
///     Ultra-low latency matching engine. Every matching core runs on a real dedicated OS
///     thread (spin-then-park) and owns all mutable state it touches, so no locks are needed
///     inside OrderBook, OrderPool or PriceLevelBitset.
/// </summary>
public sealed class EngineWorker : BackgroundService
{
    private const int SnapshotIntervalOrders = 1_000_000;

    /// <summary>A running snapshot copies this many chunks of 64 orders after each processed order.</summary>
    private const int SnapshotChunksPerOrder = 4;

    private const int SnapshotChunksWhenIdle = 64;

    /// <summary>While busy, the snapshot clock is only read once per this many orders.</summary>
    private const int SnapshotClockCheckMask = 255;

    /// <summary>Given to the order book, whose trades get their time in <see cref="PublishTrade" />.</summary>
    private const long TimestampOnTrade = -1;

    private static readonly TimeSpan SnapshotDeliveryTimeout = TimeSpan.FromSeconds(10);

    private sealed record InstrumentConfig(
        OrderBook Book,
        PreTradeRiskChecker RiskChecker,
        TradeRoute Route,
        InstrumentDefinition Definition);

    /// <summary>All state a matching thread owns. Nothing here is shared with another shard.</summary>
    private sealed class MatchingShard
    {
        public MatchingShard(EngineWorker engine, int index, int queueCapacity)
        {
            Index = index;
            Queue = new OrderQueue(queueCapacity);
            Trades = engine._tradePublisher.CreateWriter();
        }

        public readonly int Index;
        public readonly OrderQueue Queue;
        public readonly Dictionary<string, InstrumentConfig> Instruments = [with(StringComparer.Ordinal)];

        /// <summary>The same instruments again, to find one by the instance of its symbol.</summary>
        public InstrumentConfig[] InstrumentList = [];

        public readonly ITradeWriter Trades;
        public readonly TaskCompletionSource Completion =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly Stopwatch SnapshotClock = Stopwatch.StartNew();

        // Context of the order currently being matched, read by PublishTrade.
        public Activity? CurrentActivity;
        public InstrumentConfig? CurrentInstrument;
        public DeliveryWatermarkTracker.OrderAckTicket CurrentTicket;
        public int CurrentFills;

        // The message of the order log that is being processed. Its trades are numbered consecutively.
        public DeliveryWatermarkTracker.PartitionWindow? MessageWindow;
        public long MessageOffset = -1;
        public int MessageFills;

        /// <summary>
        ///     The books contain a part of a message. They must not be saved in this state, because after a
        ///     restart the message can only be read as a whole.
        /// </summary>
        public bool IsWithinMessage;

        /// <summary>It is time to see if a snapshot is due, as soon as the message ends.</summary>
        public bool CheckSnapshot;

        public long CurrentFilledQuantity;
        public long CurrentTimestamp;
        public List<long>? CurrentSelfTradeCancels;

        /// <summary>Set by whoever wants to see the books, answered by the matching thread.</summary>
        public TaskCompletionSource<BookDepth[]>? DepthRequest;

        public Thread? Thread;
        public long OrdersProcessed;
        public long OrdersRejectedByRisk;
        public long OrdersRejectedByBook;
        public long TradesMatched;
        public long SelfTradeCancels;
        public long EnvelopesSinceSnapshot;
    }

    private readonly struct MatchHandler(EngineWorker engine, MatchingShard shard) : IMatchHandler
    {
        public void OnTrade(in Trade trade) => engine.PublishTrade(shard, in trade);

        public void OnSelfTradeCancel(long orderId)
        {
            shard.SelfTradeCancels++;
            (shard.CurrentSelfTradeCancels ??= []).Add(orderId);
        }
    }

    /// <summary>The state a snapshot will contain, while the orders are still being copied.</summary>
    private sealed record SnapshotCapture(
        List<DeliveryWatermarkTracker.SnapshotBarrier> Barriers,
        Dictionary<TopicPartition, long> Offsets,
        List<KeyValuePair<string, OrderBook>> Books);

    private readonly MatchingShard[] _shards;
    private readonly EngineOptions _options;
    private readonly bool _enableSnapshot;
    private readonly ILogger<EngineWorker> _logger;
    private readonly ITradePublisher _tradePublisher;
    private readonly DeliveryWatermarkTracker _watermarkTracker = new();
    private readonly int _shardCount;

    private readonly TaskCompletionSource _matchingCompletion =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Only for orders without a log position (in-process callers); see TradeIdentity for the rest.
    private readonly SnowflakeIdGenerator? _tradeIdGenerator;
    private long _nextTradeId;

    // Snapshot state. The captured copies are owned by the matching thread while _snapshotWrite
    // is complete and by the writer while it is running.
    private readonly SnapshotStore _snapshotStore;
    private SnapshotCapture? _snapshotCapture;
    private Task _snapshotWrite = Task.CompletedTask;
    private volatile bool _snapshotRetryNeeded;
    private string _snapshotSourceId = "";
    private bool _snapshotRestored;

    /// <summary>Short form of the order log's identity, published with every trade.</summary>
    private long _logId;

    // Closed until the restored snapshot has been checked against the live Kafka log.
    private readonly ManualResetEventSlim _startGate;
    private volatile bool _sourceVerified;

    public EngineWorker(
        ILogger<EngineWorker> logger,
        IProducer<long, TradeExecuted> tradeProducer,
        long? initialTradeId = null,
        bool enableSnapshot = true,
        int? shardCount = null,
        EngineOptions? options = null)
        : this(
            logger,
            new ClientTradePublisher(tradeProducer ?? throw new ArgumentNullException(nameof(tradeProducer)), logger),
            initialTradeId, enableSnapshot, shardCount, options)
    {
    }

    internal EngineWorker(
        ILogger<EngineWorker> logger,
        ITradePublisher tradePublisher,
        long? initialTradeId = null,
        bool enableSnapshot = true,
        int? shardCount = null,
        EngineOptions? options = null)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _tradePublisher = tradePublisher ?? throw new ArgumentNullException(nameof(tradePublisher));

        _options = options ?? EngineOptions.FromEnvironment();
        _shardCount = shardCount is { } requested
            ? Math.Clamp(requested, 1, Math.Max(1, Environment.ProcessorCount))
            : _options.ShardCount;

        // Cross-shard snapshots would need a global barrier; snapshots remain a single-shard
        // feature. Losing resting orders on restart must be an explicit decision.
        var wantsSnapshot = enableSnapshot && !_options.BenchmarkMode;
        if (wantsSnapshot && _shardCount > 1 && !_options.AllowVolatileSharding)
            throw new InvalidOperationException(
                "Sharded matching cannot snapshot order books, so resting orders would be lost on restart. " +
                "Use Engine:ShardCount=1, or set Engine:AllowVolatileSharding=true to accept that.");

        _enableSnapshot = wantsSnapshot && _shardCount == 1;

        if (initialTradeId is { } seed)
            _nextTradeId = seed;
        else
            _tradeIdGenerator = new SnowflakeIdGenerator(_options.NodeId); // thread-safe

        _shards = new MatchingShard[_shardCount];
        for (var i = 0; i < _shardCount; i++)
            _shards[i] = new MatchingShard(this, i, _options.QueueCapacity);

        // Register each instrument only in the shard that owns it.
        foreach (var definition in InstrumentCatalog.All)
        {
            // Every fill of an order needs its own number in the trade ID.
            if (definition.MaxOrderQuantity > TradeIdentity.MaxFillsPerOrder)
                throw new InvalidOperationException(
                    $"{definition.Symbol}: MaxOrderQuantity must not exceed {TradeIdentity.MaxFillsPerOrder}.");

            _shards[ShardIndexFor(definition.Symbol)].Instruments[definition.Symbol] = new InstrumentConfig(
                new OrderBook(definition.MinPrice, definition.MaxPrice,
                    _options.OrderPoolSize ?? definition.PoolSize, _options.CompletedOrderWindow),
                new PreTradeRiskChecker(
                    definition.MaxOrderQuantity, definition.MaxNotionalValue, definition.MaxPriceDeviation),
                new TradeRoute(
                    KafkaPartitioning.GetSymbolKey(definition.Symbol), Encoding.UTF8.GetBytes(definition.Symbol)),
                definition);
        }

        foreach (var shard in _shards) shard.InstrumentList = [.. shard.Instruments.Values];

        _snapshotStore = new SnapshotStore(_options.SnapshotDirectory);
        if (_enableSnapshot)
        {
            _snapshotStore.Acquire();
            LoadSnapshot();
        }

        _startGate = new ManualResetEventSlim(!(_enableSnapshot && _options.RequireSnapshotVerification));
        _sourceVerified = _startGate.IsSet;
    }

    private OrderQueue QueueFor(in QueuedOrder order)
        => _shards[_shardCount == 1 ? 0 : ShardIndexFor(order.Symbol ?? InstrumentCatalog.DefaultSymbol)].Queue;

    private int ShardIndexFor(string symbol)
        => (int)(KafkaPartitioning.GetSymbolKey(symbol) % (uint)_shardCount);

    public long OrdersProcessed => SumShards(static s => Volatile.Read(ref s.OrdersProcessed));
    public long OrdersRejectedByRisk => SumShards(static s => Volatile.Read(ref s.OrdersRejectedByRisk));
    public long OrdersRejectedByBook => SumShards(static s => Volatile.Read(ref s.OrdersRejectedByBook));
    public long SelfTradeCancels => SumShards(static s => Volatile.Read(ref s.SelfTradeCancels));
    public long TradesMatched => SumShards(static s => Volatile.Read(ref s.TradesMatched));

    private long SumShards(Func<MatchingShard, long> selector)
    {
        long total = 0;
        foreach (var shard in _shards) total += selector(shard);
        return total;
    }

    public DeliveryWatermarkTracker WatermarkTracker => _watermarkTracker;
    public Task MatchingCompletion => _matchingCompletion.Task;

    /// <summary>Receives the outcome of orders that carry a correlation ID. Set before orders arrive.</summary>
    public IOrderAckRouter? AckRouter { get; set; }

    /// <summary>Last offset per partition that is contained in the restored snapshot.</summary>
    public IReadOnlyDictionary<TopicPartition, long> LoadedSnapshotOffsets { get; private set; } =
        new Dictionary<TopicPartition, long>();

    /// <summary>
    ///     Checks the restored books against the live order log, returns the offset from which every
    ///     partition must be read, and then lets matching start. Must be called before any Kafka
    ///     order is enqueued.
    /// </summary>
    /// <param name="sourceId">Identity of the order log (the Kafka topic ID).</param>
    /// <param name="partitions">Every partition of the order log.</param>
    /// <remarks>
    ///     A snapshot of a different log (the topic was recreated) is quarantined. When orders are
    ///     missing, because the replay position no longer exists or because the snapshot is gone,
    ///     this throws so an operator decides instead of the engine guessing.
    /// </remarks>
    public IReadOnlyList<TopicPartitionOffset> PrepareReplay(
        string sourceId,
        IReadOnlyList<OrderLogPartition> partitions)
    {
        ArgumentException.ThrowIfNullOrEmpty(sourceId);
        ArgumentNullException.ThrowIfNull(partitions);
        if (partitions.Count > TradeIdentity.MaxPartitions)
            throw new InvalidOperationException(
                $"The order log has {partitions.Count} partitions; at most {TradeIdentity.MaxPartitions} are supported.");

        // Without required verification matching may already be running, so the books must not be
        // touched. Otherwise the matching threads are still parked on the gate.
        if (!_sourceVerified && _snapshotSourceId.Length > 0 && _snapshotSourceId != sourceId)
        {
            _logger.LogSnapshotStale(_snapshotSourceId, sourceId);
            _snapshotStore.Quarantine();
            ClearRestoredState();
        }

        var start = new List<TopicPartitionOffset>(partitions.Count);
        var missingSnapshot = _enableSnapshot && !_snapshotRestored &&
                              partitions.Any(p => p.Committed is not null || p.Low > 0);
        if (missingSnapshot) ApplyMissingSnapshotPolicy(partitions);

        foreach (var log in partitions)
        {
            long from;
            if (LoadedSnapshotOffsets.TryGetValue(log.Partition, out var restored))
                from = restored + 1;
            else if (missingSnapshot && _options.MissingSnapshot == MissingSnapshotPolicy.Replay)
                from = 0;
            else
                from = _snapshotRestored ? log.Committed ?? 0 : CommittedOrOldest(in log);

            if (from < log.Low || from > log.High)
                throw new InvalidOperationException(
                    $"{log.Partition} must be read from offset {from}, but the log holds " +
                    $"[{log.Low}, {log.High}). Orders are missing. Restore the log, or delete " +
                    $"'{_snapshotStore.Path}' and set Engine:MissingSnapshot=StartEmpty to continue " +
                    "with empty books.");

            start.Add(new TopicPartitionOffset(log.Partition, from));
        }

        // Threads that match without verification may already read these two.
        Volatile.Write(ref _logId, CreateLogId(sourceId));
        _snapshotSourceId = sourceId;
        _sourceVerified = true;
        _startGate.Set();
        return start;
    }

    /// <summary>Used when the books start empty, so an unusable committed offset does no further harm.</summary>
    private static long CommittedOrOldest(in OrderLogPartition log)
        => log.Committed is { } committed && committed >= log.Low && committed <= log.High ? committed : log.Low;

    private void ApplyMissingSnapshotPolicy(IReadOnlyList<OrderLogPartition> partitions)
    {
        switch (_options.MissingSnapshot)
        {
            case MissingSnapshotPolicy.StartEmpty:
                _logger.LogSnapshotMissingStartEmpty(_snapshotStore.Path);
                break;
            case MissingSnapshotPolicy.Replay when partitions.All(p => p.Low == 0):
                _logger.LogSnapshotMissingReplay(_snapshotStore.Path, partitions.Sum(p => p.High));
                break;
            case MissingSnapshotPolicy.Replay:
                throw new InvalidOperationException(
                    "Engine:MissingSnapshot=Replay needs the complete order log, but its oldest orders have " +
                    "been deleted. Restore a snapshot, or set Engine:MissingSnapshot=StartEmpty to accept " +
                    "that resting orders are lost.");
            default:
                throw new InvalidOperationException(
                    $"Orders were processed before, but there is no usable snapshot at '{_snapshotStore.Path}', " +
                    "so the resting orders are unknown. Restore the snapshot, or decide once with " +
                    "Engine:MissingSnapshot: 'Replay' rebuilds the books from the first order in the log, " +
                    "'StartEmpty' accepts that all resting orders are lost.");
        }
    }

    /// <summary>Never 0, which marks trades without a log position.</summary>
    private static long CreateLogId(string sourceId)
        => BinaryPrimitives.ReadInt64LittleEndian(SHA256.HashData(Encoding.UTF8.GetBytes(sourceId))) | 1;

    /// <summary>Returns false when the queue is full or the engine no longer accepts orders.</summary>
    public bool TryEnqueueOrder(in OrderEnvelope envelope) => TryEnqueue(QueuedOrder.From(in envelope));

    internal bool TryEnqueue(in QueuedOrder order) => QueueFor(in order).TryEnqueue(in order);

    internal ValueTask EnqueueAsync(QueuedOrder order, CancellationToken token)
        => QueueFor(in order).EnqueueAsync(order, token);

    public bool EnqueueOrder(Order order) => TryEnqueueOrder(new OrderEnvelope(order));

    public ValueTask EnqueueOrderAsync(OrderEnvelope envelope, CancellationToken token = default)
        => EnqueueAsync(QueuedOrder.From(in envelope), token);

    public ValueTask EnqueueOrderAsync(Order order, CancellationToken token = default)
        => EnqueueOrderAsync(new OrderEnvelope(order), token);

    /// <summary>
    ///     The best prices of every instrument. The matching threads copy them between two orders, so
    ///     each book is consistent and nothing has to be locked. Cancelled once the engine stops.
    /// </summary>
    internal async Task<IReadOnlyList<BookDepth>> CaptureDepthAsync(CancellationToken token)
    {
        var captures = Array.ConvertAll(_shards, shard =>
        {
            var request = new TaskCompletionSource<BookDepth[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            request = Interlocked.CompareExchange(ref shard.DepthRequest, request, null) ?? request;
            // Checked after the request is visible: either this or Shutdown cancels it.
            if (shard.Completion.Task.IsCompleted) request.TrySetCanceled(CancellationToken.None);
            return request.Task;
        });
        var books = await Task.WhenAll(captures).WaitAsync(token).ConfigureAwait(false);
        return [.. books.SelectMany(b => b)];
    }

    private static void AnswerDepthRequest(MatchingShard shard)
    {
        if (Interlocked.Exchange(ref shard.DepthRequest, null) is not { } request) return;

        var books = new BookDepth[shard.Instruments.Count];
        var count = 0;
        foreach (var (symbol, instrument) in shard.Instruments)
            books[count++] = BookDepth.Of(symbol, instrument.Book);
        request.TrySetResult(books);
    }

    /// <summary>Called by KafkaWorker on shutdown so the matching loops can drain to completion.</summary>
    public void CompleteInput()
    {
        foreach (var shard in _shards) shard.Queue.Complete();
        _startGate.Set();
    }

    public override void Dispose()
    {
        CompleteInput();
        var allStopped = true;
        foreach (var shard in _shards)
        {
            if (shard.Thread is { IsAlive: true } && !shard.Thread.Join(TimeSpan.FromSeconds(15)))
                allStopped = false;
        }

        // A thread that is still running would fault on a disposed wait handle.
        if (allStopped)
        {
            foreach (var shard in _shards) shard.Queue.Dispose();
            _startGate.Dispose();
            _snapshotStore.Dispose();
        }

        base.Dispose();
    }

    /// <summary>
    ///     Cancels a resting order owned by <paramref name="accountId" />, looking only inside the
    ///     calling shard's instrument set.
    /// </summary>
    private static bool CancelOrder(long orderId, long accountId, string? symbol, MatchingShard shard)
    {
        if (symbol is not null)
            return FindInstrument(symbol, shard) is { } instrument
                   && instrument.Book.CancelOrder(orderId, accountId);

        foreach (var (_, candidate) in shard.Instruments)
            if (candidate.Book.CancelOrder(orderId, accountId))
                return true;

        return false;
    }

    /// <summary>Stores every offset whose contiguous prefix has been fully delivery-confirmed.</summary>
    public void DrainDeliveryWatermarks<TKey, TValue>(IConsumer<TKey, TValue> consumer, ILogger logger)
        => _watermarkTracker.DrainTo(consumer, logger, _enableSnapshot);

    public override Task StopAsync(CancellationToken cancellationToken)
    {
        CompleteInput();
        return base.StopAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogEngineStarting();

        using var statsCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);

        for (var i = 0; i < _shards.Length; i++)
        {
            var shard = _shards[i];
            shard.Thread = new Thread(() => RunMatchingLoopSync(shard))
            {
                Name = _shardCount == 1 ? "Emporion.MatchingCore" : $"Emporion.MatchingCore.{i}",
                IsBackground = true,
                Priority = ThreadPriority.AboveNormal
            };
            shard.Thread.Start();
        }

        var completions = _shards.Select(s => s.Completion.Task).ToArray();
        _ = Task.WhenAll(completions).ContinueWith(task =>
        {
            if (task.IsFaulted) _matchingCompletion.TrySetException(task.Exception!.InnerExceptions);
            else _matchingCompletion.TrySetResult();
        }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

        var statsThread = Task.Run(() => RunStatsLoopAsync(statsCts.Token), CancellationToken.None);

        try
        {
            await _matchingCompletion.Task.ConfigureAwait(false);
        }
        finally
        {
            await statsCts.CancelAsync().ConfigureAwait(false);
            await statsThread.ConfigureAwait(false);
        }
    }

    private void RunMatchingLoopSync(MatchingShard shard)
    {
        var faulted = false;
        try
        {
            if (_options.PinCore >= 0 &&
                !ThreadAffinity.TryPinCurrentThread(_options.PinCore + shard.Index))
                _logger.LogPinFailed(_options.PinCore + shard.Index);

            _startGate.Wait();
            if (!_sourceVerified)
            {
                // Shutting down before the log was verified: nothing may touch the books, and
                // unsealed Kafka tickets keep their offsets uncommitted for the next start.
                RejectQueued(shard, "Engine is shutting down");
                return;
            }

            var queue = shard.Queue;
            var spinner = new SpinWait();

            while (true)
            {
                ref readonly var queued = ref queue.Peek();
                if (!Unsafe.IsNullRef(in queued))
                {
                    spinner.Reset();
                    Process(in queued, shard);
                    queue.Release();
                    continue;
                }

                shard.Trades.Flush();
                if (Volatile.Read(ref shard.DepthRequest) is not null) AnswerDepthRequest(shard);

                // Exit only once KafkaWorker/StopAsync completed the input and it was drained.
                if (queue.IsDrained) break;

                if (_snapshotCapture is not null)
                {
                    ContinueSnapshot(SnapshotChunksWhenIdle);
                    continue;
                }

                if (spinner.Count < 64)
                {
                    spinner.SpinOnce(-1);
                    continue;
                }

                // Idle is where the time-based snapshot cadence is honoured at low order rates.
                SnapshotIfDue(shard);
                queue.Park(10);
            }
        }
        catch (Exception ex)
        {
            faulted = true;
            _logger.LogMatchingCoreFaulted(ex, shard.Index);
            shard.Completion.TrySetException(ex);

            // One faulted shard stops the whole engine so the host restarts from a consistent
            // state instead of silently serving only some instruments.
            CompleteInput();
            RejectQueued(shard, "Matching core faulted");
        }
        finally
        {
            Shutdown(shard, faulted);
        }
    }

    private void RejectQueued(MatchingShard shard, string reason)
    {
        // After a fault the first order is the one that failed; its caller is waiting as well.
        while (!shard.Queue.IsDrained)
        {
            ref readonly var queued = ref shard.Queue.Peek();
            if (Unsafe.IsNullRef(in queued))
            {
                Thread.Yield(); // a producer has reserved the slot and is about to publish it
                continue;
            }

            // An order from the log is not lost: it is processed after the restart.
            var isLogged = queued.Ticket.Window is { Partition: >= 0 };
            if (queued.WantsAck)
                Acknowledge(in queued, new OrderAck(
                    queued.OrderId,
                    false,
                    isLogged ? OrderAck.OutcomeUnknown : (int)OrderResult.Rejected_InvalidOrder,
                    reason));
            shard.Queue.Release();
        }
    }

    private void Acknowledge(in QueuedOrder queued, in OrderAck ack)
    {
        queued.OnProcessed?.Invoke(ack);
        if (queued.CorrelationId != 0) AckRouter?.Route(queued.CorrelationId, in ack);
    }

    private void Shutdown(MatchingShard shard, bool faulted)
    {
        try
        {
            shard.Trades.Flush();
            _tradePublisher.WaitForDelivery(TimeSpan.FromSeconds(10));
        }
        catch (Exception ex)
        {
            _logger.LogTradeProduceError($"Flush failed on shutdown: {ex.Message}");
        }

        try
        {
            // A faulted core may have left a book half-updated: never persist it.
            // The same goes for a message that was only read in part; the last snapshot then stays valid.
            if (!faulted && !shard.IsWithinMessage && _sourceVerified && _enableSnapshot)
            {
                // The state only gets newer from here, so a capture in progress is given up.
                _snapshotCapture = null;
                _snapshotWrite.GetAwaiter().GetResult();
                BeginSnapshot(shard);
                ContinueSnapshot(int.MaxValue);
                _snapshotWrite.GetAwaiter().GetResult();
            }
        }
        catch (Exception ex)
        {
            _logger.LogSnapshotWriteFailed(ex.Message);
        }
        finally
        {
            shard.Completion.TrySetResult();
            Interlocked.Exchange(ref shard.DepthRequest, null)?.TrySetCanceled(CancellationToken.None);
        }
    }

    private void Process(in QueuedOrder queued, MatchingShard shard)
    {
        var details = queued.Details;
        using var activity = details is null || details.TraceContext == default
            ? null
            : Instrumentation.ActivitySource.StartActivity(
                "MatchingEngine.Match", ActivityKind.Internal, details.TraceContext);

        // KafkaWorker creates tickets in strict consume order. Direct/gRPC enqueues fall back.
        var ticket = queued.Ticket.Window is not null
            ? queued.Ticket
            : _watermarkTracker.CreateTicket(details?.KafkaOffset);

        if (_watermarkTracker.HasPermanentDeliveryFailure)
            throw new InvalidOperationException(
                "Halting engine due to permanent Kafka trade delivery failure.");

        if (ticket.Offset >= 0)
        {
            if (ticket.Offset != shard.MessageOffset || ticket.Window != shard.MessageWindow)
            {
                shard.MessageOffset = ticket.Offset;
                shard.MessageWindow = ticket.Window;
                shard.MessageFills = 0;
            }

            shard.IsWithinMessage = !ticket.EndsMessage;
        }

        shard.CurrentFills = 0;
        if (queued.Action == QueuedAction.New)
            ProcessNewOrder(in queued, shard, activity, in ticket);
        else if (queued.Action == QueuedAction.Cancel)
            ProcessCancel(in queued, shard);

        // Skipped (unparsable or invalid) orders only advance the watermark.
        ticket.Seal(shard.CurrentFills);

        if (_snapshotCapture is not null) ContinueSnapshot(SnapshotChunksPerOrder);
        if (Volatile.Read(ref shard.DepthRequest) is not null) AnswerDepthRequest(shard);

        // Cancels and skips count too: they change the book or the replay position.
        if ((++shard.EnvelopesSinceSnapshot & SnapshotClockCheckMask) == 0 ||
            shard.EnvelopesSinceSnapshot >= SnapshotIntervalOrders)
            shard.CheckSnapshot = true;
        if (shard.CheckSnapshot && !shard.IsWithinMessage)
        {
            shard.CheckSnapshot = false;
            SnapshotIfDue(shard);
        }
    }

    private void ProcessCancel(in QueuedOrder queued, MatchingShard shard)
    {
        var cancelSymbol = string.IsNullOrWhiteSpace(queued.Symbol)
            ? null
            : queued.Symbol;

        if (_shardCount > 1 && cancelSymbol is null)
        {
            Acknowledge(in queued, new OrderAck(
                queued.OrderId,
                false,
                (int)OrderResult.Rejected_InvalidOrder,
                "Symbol is required for cancel in sharded mode"));
            return;
        }

        var cancelled = CancelOrder(queued.OrderId, queued.AccountId, cancelSymbol, shard);
        Acknowledge(in queued, new OrderAck(
            queued.OrderId,
            cancelled,
            cancelled ? 0 : (int)OrderResult.Rejected_InvalidOrder,
            cancelled ? "Cancelled" : "Order not found"));
    }

    private void ProcessNewOrder(
        in QueuedOrder queued,
        MatchingShard shard,
        Activity? activity,
        in DeliveryWatermarkTracker.OrderAckTicket ticket)
    {
        shard.OrdersProcessed++;

        if (FindInstrument(queued.Symbol, shard) is not { } instrument)
        {
            shard.OrdersRejectedByBook++;
            if (queued.WantsAck)
                Acknowledge(in queued, new OrderAck(
                    queued.OrderId, false, (int)OrderResult.Rejected_InvalidOrder, $"Unknown symbol '{queued.Symbol}'"));
            return;
        }

        var order = queued.ToOrder();
        var referencePrice = ResolveReferencePrice(in order, instrument.Book);
        var riskStatus = instrument.RiskChecker.ValidateOrder(in order, referencePrice);
        if (riskStatus != RiskCheckResult.Passed)
        {
            shard.OrdersRejectedByRisk++;
            if (queued.WantsAck)
                Acknowledge(in queued, new OrderAck(
                    order.Id, false, OrderAck.RiskRejectReasonBase + (int)riskStatus, riskStatus.ToString()));
            return;
        }

        if (order.ExecutionType == OrderExecutionType.Market)
            order = LimitMarketOrder(in order, referencePrice, instrument.Definition);

        if (shard.CurrentInstrument != instrument) shard.CurrentInstrument = instrument;
        // References are only written when they change, which saves the garbage collector's bookkeeping.
        if (shard.CurrentActivity != activity) shard.CurrentActivity = activity;
        if (shard.CurrentSelfTradeCancels is not null) shard.CurrentSelfTradeCancels = null;
        shard.CurrentTicket.Assign(in ticket);
        shard.CurrentFilledQuantity = 0;

        var handler = new MatchHandler(this, shard);
        var result = instrument.Book.ProcessOrder(in order, TimestampOnTrade, ref handler);

        var accepted = result is OrderResult.Success or OrderResult.PartiallyFilled_PoolExhausted;
        if (!accepted) shard.OrdersRejectedByBook++;
        if (!queued.WantsAck) return;

        var rests = result == OrderResult.Success && order.ExecutionType == OrderExecutionType.Limit;
        Acknowledge(in queued, new OrderAck(
            order.Id,
            accepted,
            (int)result,
            result == OrderResult.Success ? "" : result.ToString(),
            shard.CurrentFilledQuantity,
            rests ? order.RemainingQuantity - shard.CurrentFilledQuantity : 0,
            shard.CurrentSelfTradeCancels));
    }

    /// <summary>
    ///     A market order takes the best price, but only as far from it as other orders may be priced.
    ///     Exchanges do the same: in a thin book it would otherwise trade at any price that somebody
    ///     left there. What cannot trade within that distance is cancelled.
    /// </summary>
    private static Order LimitMarketOrder(in Order order, long bestPrice, InstrumentDefinition definition)
    {
        if (bestPrice <= 0) return order; // nothing to trade with

        var limit = order.Side == OrderSide.Buy
            ? Math.Min(bestPrice + definition.MaxPriceDeviation, definition.MaxPrice)
            : Math.Max(bestPrice - definition.MaxPriceDeviation, definition.MinPrice);
        return new Order(order.Id, order.Side, limit, order.OriginalQuantity, order.AccountId, order.Symbol,
            OrderExecutionType.ImmediateOrCancel);
    }

    private static InstrumentConfig? FindInstrument(string? symbol, MatchingShard shard)
    {
        // Symbols of logged orders are the catalog's own strings, so this needs no hashing.
        foreach (var instrument in shard.InstrumentList)
            if (ReferenceEquals(instrument.Definition.Symbol, symbol))
                return instrument;

        return shard.Instruments.GetValueOrDefault(
            string.IsNullOrWhiteSpace(symbol) ? InstrumentCatalog.DefaultSymbol : symbol);
    }

    private void PublishTrade(MatchingShard shard, in Trade trade)
    {
        shard.TradesMatched++;
        shard.CurrentFilledQuantity += trade.Quantity;
        ref readonly var ticket = ref shard.CurrentTicket;
        var fill = shard.CurrentFills++;
        var instrument = shard.CurrentInstrument!;

        // Most orders do not trade, so the clock is only read here. All fills of an order share the time.
        if (fill == 0) shard.CurrentTimestamp = DateTime.UtcNow.Ticks;

        // An order from the log always produces the same trade IDs, however often a crash makes the
        // engine process it again. That is what lets consumers drop the repeats.
        var isLogged = ticket.Offset >= 0;
        var message = new TradeMessage
        {
            Id = isLogged
                ? TradeIdentity.Create(ticket.Window!.Partition, ticket.Offset, shard.MessageFills++)
                : _tradeIdGenerator?.NextId() ?? Interlocked.Increment(ref _nextTradeId),
            LogId = isLogged ? Volatile.Read(ref _logId) : 0,
            MakerAccountId = trade.MakerAccountId,
            TakerAccountId = trade.TakerAccountId,
            MakerOrderId = trade.MakerOrderId,
            TakerOrderId = trade.TakerOrderId,
            Price = trade.Price,
            Quantity = trade.Quantity,
            Symbol = instrument.Definition.Symbol,
            Timestamp = shard.CurrentTimestamp
        };
        shard.Trades.Write(in message, instrument.Route, in ticket, shard.CurrentActivity);
    }

    private void SnapshotIfDue(MatchingShard shard)
    {
        if (!_enableSnapshot || _snapshotCapture is not null || !_snapshotWrite.IsCompleted) return;
        if (shard.IsWithinMessage) return; // checked again at its end
        if (shard.EnvelopesSinceSnapshot == 0 && !_snapshotRetryNeeded) return;

        if (shard.EnvelopesSinceSnapshot >= SnapshotIntervalOrders ||
            shard.SnapshotClock.Elapsed >= _options.SnapshotInterval)
            BeginSnapshot(shard);
    }

    /// <summary>
    ///     Fixes the state to save. <see cref="ContinueSnapshot" /> then copies the resting orders a
    ///     few at a time between incoming ones, so the pause does not grow with the book. Finally a
    ///     pool thread waits for delivery confirmations and writes the file, so matching never
    ///     blocks on Kafka or the disk.
    /// </summary>
    private void BeginSnapshot(MatchingShard shard)
    {
        shard.EnvelopesSinceSnapshot = 0;
        shard.SnapshotClock.Restart();
        _snapshotRetryNeeded = false;

        if (_watermarkTracker.HasPermanentDeliveryFailure)
        {
            _logger.LogSnapshotWriteFailed("Skipped snapshot because a trade delivery has failed.");
            return;
        }

        try
        {
            var barriers = _watermarkTracker.CaptureSnapshotBarriers();
            var offsets = new Dictionary<TopicPartition, long>(barriers.Count);
            foreach (var barrier in barriers)
                if (barrier.Partition is { } partition)
                    offsets[partition] = barrier.Offset;

            var books = new List<KeyValuePair<string, OrderBook>>(shard.Instruments.Count);
            foreach (var (symbol, instrument) in shard.Instruments)
                books.Add(new(symbol, instrument.Book));

            foreach (var (_, book) in books) book.BeginCapture();
            _snapshotCapture = new SnapshotCapture(barriers, offsets, books);
        }
        catch (Exception ex)
        {
            _snapshotRetryNeeded = true;
            _logger.LogSnapshotWriteFailed(ex.Message);
        }
    }

    private void ContinueSnapshot(int maxChunks)
    {
        if (_snapshotCapture is not { } capture) return;

        foreach (var (_, book) in capture.Books)
            if (!book.ContinueCapture(maxChunks))
                return;

        _snapshotCapture = null;
        _snapshotWrite = Task.Run(() => PersistSnapshotAsync(capture));
    }

    private async Task PersistSnapshotAsync(SnapshotCapture capture)
    {
        try
        {
            var waited = Stopwatch.StartNew();
            foreach (var barrier in capture.Barriers)
            {
                // The snapshot may only replace its predecessor once every trade it implies is
                // on the broker; otherwise a crash would restore a book whose trades were lost.
                while (barrier.Seq >= 0 && !barrier.Window.IsDeliveredThrough(barrier.Seq))
                {
                    if (_watermarkTracker.HasPermanentDeliveryFailure ||
                        waited.Elapsed > SnapshotDeliveryTimeout)
                    {
                        _snapshotRetryNeeded = true;
                        _logger.LogSnapshotWriteFailed(
                            "Skipped snapshot because trade deliveries are still pending or faulted.");
                        return;
                    }

                    await Task.Delay(1).ConfigureAwait(false);
                }
            }

            _snapshotStore.Persist(_snapshotSourceId, capture.Offsets, capture.Books);
            _watermarkTracker.RecordSnapshotOffsets(capture.Offsets);
        }
        catch (Exception ex)
        {
            _snapshotRetryNeeded = true;
            _logger.LogSnapshotWriteFailed(ex.Message);
        }
    }

    private void LoadSnapshot()
    {
        try
        {
            if (!_snapshotStore.TryLoad(BookFor, out var sourceId, out var offsets)) return;

            _snapshotSourceId = sourceId;
            _snapshotRestored = true;
            LoadedSnapshotOffsets = offsets;
            _watermarkTracker.RecordSnapshotOffsets(offsets);
            _logger.LogSnapshotRestored(
                BookFor(InstrumentCatalog.DefaultSymbol)!.GetDepths(), offsets.Count);
        }
        catch (Exception ex)
        {
            _logger.LogSnapshotLoadFailed(ex.Message);
            ClearRestoredState();

            // Keep the unreadable file: the next snapshot would otherwise overwrite the evidence.
            try
            {
                _snapshotStore.Quarantine();
            }
            catch (Exception moveError) when (moveError is IOException or UnauthorizedAccessException)
            {
                _logger.LogSnapshotLoadFailed($"Could not set the file aside: {moveError.Message}");
            }
        }
    }

    private OrderBook? BookFor(string symbol)
        => _shards[ShardIndexFor(symbol)].Instruments.TryGetValue(symbol, out var instrument)
            ? instrument.Book
            : null;

    private void ClearRestoredState()
    {
        foreach (var shard in _shards)
            foreach (var (_, instrument) in shard.Instruments)
                instrument.Book.Clear();

        _snapshotSourceId = "";
        _snapshotRestored = false;
        LoadedSnapshotOffsets = new Dictionary<TopicPartition, long>();
        _watermarkTracker.Reset();
    }

    /// <summary>
    ///     Price the risk limits are measured against. For priced orders it is the last trade: the
    ///     best quote would let anyone block other traders with a one-unit order far away from the
    ///     market. A market order executes at the best opposite quote, so that is its value.
    /// </summary>
    private static long ResolveReferencePrice(in Order order, OrderBook book)
    {
        if (order.ExecutionType == OrderExecutionType.Market)
        {
            var opposite = order.Side == OrderSide.Buy ? book.GetBestAskPrice() : book.GetBestBidPrice();
            if (opposite != -1) return opposite;
        }

        return book.LastTradedPrice != -1 ? book.LastTradedPrice : order.Price;
    }

    private async Task RunStatsLoopAsync(CancellationToken token)
    {
        try
        {
            while (!token.IsCancellationRequested)
            {
                await Task.Delay(1000, token).ConfigureAwait(false);
                _logger.LogEngineStats(OrdersProcessed, OrdersRejectedByRisk, OrdersRejectedByBook, TradesMatched);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
    }
}

internal static partial class EngineLogExtensions
{
    [LoggerMessage(EventId = 101, Level = LogLevel.Information, Message = "Matching Engine Starting...")]
    public static partial void LogEngineStarting(this ILogger logger);

    [LoggerMessage(EventId = 103, Level = LogLevel.Information,
        Message = "STATS: Processed: {Orders:N0} | Risk Rejected: {RiskRejected:N0} | Book Rejected: {BookRejected:N0} | Matches: {Trades:N0}")]
    public static partial void LogEngineStats(
        this ILogger logger, long orders, long riskRejected, long bookRejected, long trades);

    [LoggerMessage(EventId = 105, Level = LogLevel.Warning, Message = "OrderBook snapshot write failed: {Message}")]
    public static partial void LogSnapshotWriteFailed(this ILogger logger, string message);

    [LoggerMessage(EventId = 106, Level = LogLevel.Information,
        Message = "Restored OrderBook snapshot: {Depths} | watermarks: {Partitions:N0}")]
    public static partial void LogSnapshotRestored(this ILogger logger, (int BidCount, int AskCount) depths, int partitions);

    [LoggerMessage(EventId = 107, Level = LogLevel.Warning, Message = "OrderBook snapshot load failed: {Message}")]
    public static partial void LogSnapshotLoadFailed(this ILogger logger, string message);

    [LoggerMessage(EventId = 108, Level = LogLevel.Warning,
        Message = "Discarding snapshot of a different order log (snapshot {SnapshotSource}, live {LiveSource}); starting with empty books.")]
    public static partial void LogSnapshotStale(this ILogger logger, string snapshotSource, string liveSource);

    [LoggerMessage(EventId = 109, Level = LogLevel.Critical, Message = "Matching core {Shard} faulted.")]
    public static partial void LogMatchingCoreFaulted(this ILogger logger, Exception ex, int shard);

    [LoggerMessage(EventId = 110, Level = LogLevel.Warning, Message = "Could not pin matching core to CPU {Core}.")]
    public static partial void LogPinFailed(this ILogger logger, int core);

    [LoggerMessage(EventId = 111, Level = LogLevel.Warning,
        Message = "No usable snapshot at '{Path}': starting with empty books, resting orders are lost (Engine:MissingSnapshot=StartEmpty).")]
    public static partial void LogSnapshotMissingStartEmpty(this ILogger logger, string path);

    [LoggerMessage(EventId = 112, Level = LogLevel.Warning,
        Message = "No usable snapshot at '{Path}': rebuilding the books from {Orders:N0} logged orders (Engine:MissingSnapshot=Replay).")]
    public static partial void LogSnapshotMissingReplay(this ILogger logger, string path, long orders);
}

/// <summary>State of one partition of the order log when the engine starts.</summary>
/// <param name="Partition">The partition.</param>
/// <param name="Low">Oldest offset that still exists.</param>
/// <param name="High">Offset the next order will get.</param>
/// <param name="Committed">Next offset to process according to the consumer group, if it ever committed.</param>
public readonly record struct OrderLogPartition(TopicPartition Partition, long Low, long High, long? Committed = null);
