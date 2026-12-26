using System.Diagnostics;
using Confluent.Kafka;
using Emporion.MatchingEngine.Models;
using Emporion.MatchingEngine.Services;
using Emporion.Protos;
using Emporion.ServiceDefaults;

namespace Emporion.MatchingEngine;

/// <summary>
///     Feeds the order log into the engine. Partitions are assigned explicitly instead of through a
///     consumer group: the order books exist only in this process, so handing a partition to another
///     group member would continue it with empty books. It also removes rebalancing, and with it the
///     wait for the old session to expire after a crash. The group ID is still used to publish
///     progress (consumer lag) and to notice that a snapshot is missing.
/// </summary>
public sealed class KafkaWorker : BackgroundService
{
    private const string OrdersTopic = "orders";
    private const string TradesTopic = "trades";
    private const string ServiceName = "KafkaWorker";
    private const int OffsetDrainIntervalMessages = 1_000;

    /// <summary>The clock is only read once per this many messages.</summary>
    private const int DrainClockCheckMask = 63;

    private static readonly TimeSpan OffsetDrainIntervalTime = TimeSpan.FromMilliseconds(100);

    private readonly IConfiguration _config;
    private readonly IConsumer<Ignore, OrderLogEntry> _consumer;
    private readonly bool _readHeaders;
    private readonly EngineWorker _engine;
    private readonly ILogger<KafkaWorker> _logger;

    public KafkaWorker(
        ILogger<KafkaWorker> logger,
        EngineWorker engine,
        IConsumer<Ignore, OrderLogEntry> consumer,
        IConfiguration config)
    {
        _readHeaders = KafkaTracing.IsEnabled(config);
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _engine = engine ?? throw new ArgumentNullException(nameof(engine));
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        _config = config ?? throw new ArgumentNullException(nameof(config));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogKafkaWorkerStarting(ServiceName);

        await KafkaUtils.WaitForBrokerReady(_config, _logger, stoppingToken).ConfigureAwait(false);
        await KafkaUtils.EnsureTopicExistsAsync(_config, _logger, OrdersTopic).ConfigureAwait(false);
        await KafkaUtils.EnsureTopicExistsAsync(_config, _logger, TradesTopic).ConfigureAwait(false);

        // Matching stays closed until the restored snapshot is known to belong to this log.
        var start = await PrepareReplayAsync(stoppingToken).ConfigureAwait(false);

        // Ensure ExecuteAsync awaits the actual consumer loop rather than returning a detached task.
        await Task.Run(() => StartConsumerLoopAsync(_consumer, start, stoppingToken), CancellationToken.None)
            .ConfigureAwait(false);
    }

    private async Task<IReadOnlyList<TopicPartitionOffset>> PrepareReplayAsync(CancellationToken token)
    {
        const int maxAttempts = 10;
        for (var attempt = 1;; attempt++)
        {
            try
            {
                var topic = await KafkaUtils.DescribeTopicAsync(_config, OrdersTopic, token).ConfigureAwait(false);
                return _engine.PrepareReplay(topic.Id, ReadLogState(topic.PartitionCount));
            }
            catch (KafkaException ex) when (attempt < maxAttempts)
            {
                // Metadata of a just-created topic can take a moment to reach the broker we ask.
                _logger.LogKafkaTransientError(ex.Error.Reason);
                await Task.Delay(TimeSpan.FromSeconds(1), token).ConfigureAwait(false);
            }
        }
    }

    private List<OrderLogPartition> ReadLogState(int partitionCount)
    {
        var timeout = TimeSpan.FromSeconds(10);
        var partitions = Enumerable.Range(0, partitionCount).Select(p => new TopicPartition(OrdersTopic, p)).ToList();
        return _consumer.Committed(partitions, timeout).ConvertAll(committed =>
        {
            var range = _consumer.QueryWatermarkOffsets(committed.TopicPartition, timeout);
            return new OrderLogPartition(
                committed.TopicPartition, range.Low.Value, range.High.Value,
                committed.Offset.IsSpecial ? null : committed.Offset.Value);
        });
    }

    private async Task StartConsumerLoopAsync(
        IConsumer<Ignore, OrderLogEntry> consumer,
        IReadOnlyList<TopicPartitionOffset> start,
        CancellationToken token)
    {
        // Indexed by partition, so the hot loop needs no dictionary lookups.
        var windows = new DeliveryWatermarkTracker.PartitionWindow[start.Count];
        var nextOffsets = new long[start.Count];
        foreach (var position in start)
        {
            windows[position.Partition.Value] = _engine.WatermarkTracker.WindowFor(position.TopicPartition);
            nextOffsets[position.Partition.Value] = position.Offset.Value;
            _logger.LogReadingFrom(position.TopicPartition, position.Offset);
        }

        consumer.Assign(start);
        using var reader = new KafkaLogReader<OrderLogEntry>(
            consumer,
            new OrderLogEntryDeserializer(new SymbolCache([.. InstrumentCatalog.All.Select(i => i.Symbol)])),
            _readHeaders);
        if (!reader.IsNative) _logger.LogManagedConsume();
        _logger.LogConsumerLoopStarted();

        var sinceLastDrain = 0;
        var drainClock = Stopwatch.StartNew();

        // CRITICAL: drain inside the hot consume loop so offsets are stored continuously under
        // sustained load and queues never grow unboundedly.
        void DrainIfDue(bool force)
        {
            if (!force && ++sinceLastDrain < OffsetDrainIntervalMessages &&
                ((sinceLastDrain & DrainClockCheckMask) != 0 || drainClock.Elapsed < OffsetDrainIntervalTime))
                return;

            DrainProcessedOffsets(consumer);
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
                        var partition = logged.Partition;
                        var offset = logged.Offset;

                        // The books already contain everything before the expected offset, so an order
                        // that is delivered again must never be matched again.
                        if (offset >= nextOffsets[partition])
                        {
                            nextOffsets[partition] = offset + 1;

                            // Tickets are created in strict consumption order, before any shard can
                            // process an order out of order. The entry stays valid until the next read.
                            var entry = logged.Value;
                            var count = Math.Max(1, entry.Orders.Length); // a malformed message is one skip
                            for (var i = 0; i < count; i++)
                            {
                                var ticket = windows[partition].Enqueue(offset, endsMessage: i == count - 1);
                                var order = ToQueuedOrder(in logged, i, ticket);
                                if (!_engine.TryEnqueue(in order))
                                    await _engine.EnqueueAsync(order, token).ConfigureAwait(false);
                            }
                        }

                        found = reader.TryRead(0, out logged);
                        DrainIfDue(force: false);
                    }
                }
                catch (KafkaException ex)
                {
                    // An offset reset means the next order was deleted before it was processed.
                    // Continuing would silently skip orders.
                    if (ex.Error.IsFatal || ex.Error.Code == ErrorCode.Local_AutoOffsetReset)
                    {
                        _logger.LogKafkaFatalError(ex.Error.Reason);
                        throw;
                    }

                    _logger.LogKafkaTransientError(ex.Error.Reason);
                    await Task.Delay(50, token).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Graceful shutdown
        }
        finally
        {
            // Coordinate shutdown: stop accepting input, let the engine drain everything it
            // already accepted, THEN drain offsets and close the consumer.
            _engine.CompleteInput();
            try
            {
                await _engine.MatchingCompletion.WaitAsync(TimeSpan.FromSeconds(15)).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                _logger.LogShutdownWarning("Timed out waiting for EngineWorker to drain during shutdown.");
            }
            catch (OperationCanceledException)
            {
                // Host is tearing down; still perform best-effort drain/close below.
            }
            catch (Exception ex)
            {
                // An engine fault must not skip the final drain/commit/close sequence.
                _logger.LogShutdownWarning($"Engine faulted during shutdown: {ex.Message}");
            }

            DrainProcessedOffsets(consumer);
            reader.Dispose(); // closing the consumer waits for messages that were read ahead

            try
            {
                consumer.Commit();
            }
            catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_NoOffset)
            {
                // Everything was already committed.
            }
            catch (Exception ex)
            {
                _logger.LogKafkaTransientError($"Final offset commit failed: {ex.Message}");
            }

            try
            {
                consumer.Close();
            }
            catch
            {
                // Ignore close errors during teardown
            }

            _logger.LogKafkaWorkerStopped(ServiceName);
        }
    }

    /// <summary>
    ///     Validates one order. Messages that cannot be executed are queued as skips, so their
    ///     offsets are stored only after all earlier orders were processed.
    /// </summary>
    private QueuedOrder ToQueuedOrder(
        in LoggedMessage<OrderLogEntry> logged, int index, DeliveryWatermarkTracker.OrderAckTicket ticket)
    {
        var orders = logged.Value.Orders;
        if (orders.IsEmpty)
        {
            _logger.LogKafkaBadMessage(ticket.Window!.Partition, ticket.Offset);
            return new QueuedOrder { Ticket = ticket };
        }

        ref readonly var order = ref orders[index];

        // With several shards each instrument numbers its trades on its own, so the trades of two
        // instruments in one message would get the same IDs.
        if (index > 0 && !ReferenceEquals(order.Symbol, orders[0].Symbol) && order.Symbol != orders[0].Symbol)
        {
            _logger.LogKafkaInvalidOrder(order.Id, "All orders of a message must have the same symbol.");
            return new QueuedOrder { Ticket = ticket };
        }

        if (OrderRequestValidator.Validate(order.Action, order.Side, order.OrderType, order.Symbol) is { } error)
        {
            _logger.LogKafkaInvalidOrder(order.Id, error);
            return new QueuedOrder { Ticket = ticket };
        }

        return new QueuedOrder
        {
            Action = order.Action == OrderAction.Cancel ? QueuedAction.Cancel : QueuedAction.New,
            OrderId = order.Id,
            AccountId = order.AccountId,
            Price = order.Price,
            Quantity = order.Quantity,
            Side = (OrderSide)order.Side,
            ExecutionType = (OrderExecutionType)order.OrderType,
            Symbol = order.Symbol,
            CorrelationId = order.CorrelationId,
            Ticket = ticket,
            Details = logged.Headers is null ? null : QueuedOrderDetails.Create(KafkaTracing.Extract(logged.Headers))
        };
    }

    private void DrainProcessedOffsets(IConsumer<Ignore, OrderLogEntry> consumer)
    {
        // A single contiguous watermark covers every envelope (skip, cancel, rejection and
        // trade-producing orders), so no later offset can ever leapfrog an earlier one.
        _engine.DrainDeliveryWatermarks(consumer, _logger);
    }
}

internal static partial class KafkaWorkerLogExtensions
{
    [LoggerMessage(EventId = 201, Level = LogLevel.Information, Message = "🚀 {ServiceName} starting...")]
    public static partial void LogKafkaWorkerStarting(this ILogger logger, string serviceName);

    [LoggerMessage(EventId = 202, Level = LogLevel.Information,
        Message = "🚀 Kafka Consumer Loop Started. Reading all partitions of 'orders'.")]
    public static partial void LogConsumerLoopStarted(this ILogger logger);

    [LoggerMessage(EventId = 203, Level = LogLevel.Warning, Message = "Kafka transient consume error: {Reason}")]
    public static partial void LogKafkaTransientError(this ILogger logger, string reason);

    [LoggerMessage(EventId = 204, Level = LogLevel.Error, Message = "Kafka fatal error: {Reason}")]
    public static partial void LogKafkaFatalError(this ILogger logger, string reason);

    [LoggerMessage(EventId = 205, Level = LogLevel.Critical, Message = "Unhandled exception in Kafka Consumer loop.")]
    public static partial void LogKafkaWorkerCriticalError(this ILogger logger, Exception ex);

    [LoggerMessage(EventId = 206, Level = LogLevel.Error,
        Message = "Discarding unparsable order message at partition {Partition}, offset {Offset}")]
    public static partial void LogKafkaBadMessage(this ILogger logger, int partition, long offset);

    [LoggerMessage(EventId = 207, Level = LogLevel.Information,
        Message = "Reading orders of {Partition} from offset {Offset}")]
    public static partial void LogReadingFrom(this ILogger logger, TopicPartition partition, Offset offset);

    [LoggerMessage(EventId = 208, Level = LogLevel.Information, Message = "🛑 {ServiceName} stopped gracefully.")]
    public static partial void LogKafkaWorkerStopped(this ILogger logger, string serviceName);

    [LoggerMessage(EventId = 209, Level = LogLevel.Warning, Message = "Kafka shutdown: {Message}")]
    public static partial void LogShutdownWarning(this ILogger logger, string message);

    [LoggerMessage(EventId = 210, Level = LogLevel.Error,
        Message = "Discarding invalid order {OrderId}: {Reason}")]
    public static partial void LogKafkaInvalidOrder(this ILogger logger, long orderId, string reason);

    [LoggerMessage(EventId = 211, Level = LogLevel.Warning,
        Message = "The Kafka client's native handle was not found; orders are read through its public API, which allocates per order.")]
    public static partial void LogManagedConsume(this ILogger logger);
}
