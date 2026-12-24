using Confluent.Kafka;
using FalconFX.MatchingEngine.Models;
using FalconFX.Protos;
using FalconFX.ServiceDefaults;

namespace FalconFX.MatchingEngine.Services;

/// <summary>
///     Appends gRPC orders to the same Kafka topic every other order comes from. The engine's own
///     consumer reads them back in one global order, which makes them replayable after a crash.
/// </summary>
public sealed class KafkaOrderLog : IOrderLog, IOrderAckRouter, IDisposable
{
    private static readonly TopicPartition Orders = new("orders", Partition.Any);

    [ThreadStatic] private static Message<long, SubmitOrderRequest>? _message;

    private readonly IProducer<long, SubmitOrderRequest> _producer;
    private readonly ILogger<KafkaOrderLog> _logger;
    private readonly PendingAcks _pending = new();
    private readonly SemaphoreSlim _capacity = new(PendingAcks.Capacity, PendingAcks.Capacity);
    private readonly Action<DeliveryReport<long, SubmitOrderRequest>> _onDelivery;
    private volatile bool _stopped;

    public KafkaOrderLog(
        EngineWorker engine,
        IProducer<long, SubmitOrderRequest> producer,
        ILogger<KafkaOrderLog> logger)
    {
        ArgumentNullException.ThrowIfNull(engine);
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _onDelivery = OnDelivery; // one delegate for all orders

        engine.AckRouter = this;
        engine.MatchingCompletion.ContinueWith(
            _ => FailAll(), CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
    }

    public async ValueTask AppendAsync(
        SubmitOrderRequest order, IOrderAckReceiver receiver, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(order);
        ArgumentNullException.ThrowIfNull(receiver);

        await _capacity.WaitAsync(token).ConfigureAwait(false);

        var correlationId = _pending.Add(order.Id, receiver);
        order.CorrelationId = (ulong)correlationId;

        while (!TryProduce(order, correlationId))
            try
            {
                await Task.Delay(1, token).ConfigureAwait(false); // the client's send queue is full
            }
            catch (OperationCanceledException)
            {
                Finish(correlationId, OrderAck.OrderLogUnavailable, "Order was not sent");
                return;
            }

        // Checked after the order is registered: either FailAll sees the order, or this sees the flag.
        if (_stopped) Finish(correlationId, OrderAck.OutcomeUnknown, EngineStopped);
    }

    private const string EngineStopped = "Engine stopped; the order may execute after it restarts";

    /// <summary>Returns false when the producer queue is full and the caller has to retry.</summary>
    private bool TryProduce(SubmitOrderRequest order, long correlationId)
    {
        // Reuse is safe: Produce serializes the message before it returns.
        var message = _message ??= new Message<long, SubmitOrderRequest> { Headers = new Headers() };
        message.Key = KafkaPartitioning.GetSymbolKey(order.Symbol);
        message.Value = order;
        try
        {
            _producer.Produce(Orders, message, _onDelivery);
            return true;
        }
        catch (ProduceException<long, SubmitOrderRequest> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
        {
            return false;
        }
        catch (ProduceException<long, SubmitOrderRequest> ex)
        {
            _logger.LogOrderAppendFailed(ex.Error.Reason);
            Finish(correlationId, OrderAck.OrderLogUnavailable, "Order log is unavailable");
            return true;
        }
        finally
        {
            message.Value = null!;

            // The tracing wrapper around the producer adds its headers to the list it is given. A
            // reused list would grow with every traced order and be sent along each time.
            if (message.Headers.Count > 0) message.Headers = [];
        }
    }

    private void OnDelivery(DeliveryReport<long, SubmitOrderRequest> report)
    {
        // Success needs no action: the acknowledgement follows once the engine has read the order.
        if (!report.Error.IsError) return;

        _logger.LogOrderAppendFailed(report.Error.Reason);
        var correlationId = (long)report.Message.Value.CorrelationId;
        if (report.Status == PersistenceStatus.NotPersisted)
            Finish(correlationId, OrderAck.OrderLogUnavailable, "Order log is unavailable");
        else
            Finish(correlationId, OrderAck.OutcomeUnknown, "Order log did not confirm the order; it may still execute");
    }

    public void Route(long correlationId, in OrderAck ack)
    {
        if (!_pending.TryTake(correlationId, out _, out var receiver)) return; // a replayed order

        _capacity.Release();
        receiver.OnAck(in ack);
    }

    private void Finish(long correlationId, int reason, string message)
    {
        if (!_pending.TryTake(correlationId, out var orderId, out var receiver)) return;

        _capacity.Release();
        receiver.OnAck(new OrderAck(orderId, false, reason, message));
    }

    private void FailAll()
    {
        _stopped = true;
        foreach (var correlationId in _pending.Snapshot())
            Finish(correlationId, OrderAck.OutcomeUnknown, EngineStopped);
    }

    public void Dispose() => FailAll();
}

internal static partial class KafkaOrderLogExtensions
{
    [LoggerMessage(EventId = 220, Level = LogLevel.Error, Message = "Order could not be appended to the log: {Reason}")]
    public static partial void LogOrderAppendFailed(this ILogger logger, string reason);
}
