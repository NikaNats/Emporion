using System.Collections.Concurrent;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;

namespace Emporion.MatchingEngine.Services;

/// <summary>
///     Appends gRPC orders to the same Kafka topic every other order comes from. The engine's own
///     consumer reads them back in one global order, which makes them replayable after a crash.
/// </summary>
internal sealed class KafkaOrderLog : IOrderLog, IOrderAckRouter, IDisposable
{
    private const string EngineStopped = "Engine stopped; the order may execute after it restarts";

    private readonly IOrderProducer _producer;
    private readonly ILogger<KafkaOrderLog> _logger;
    private readonly PendingAcks _pending = new();
    private readonly ConcurrentBag<IOrderBatch> _idleBatches = [];
    private volatile bool _stopped;

    public KafkaOrderLog(EngineWorker engine, IOrderProducer producer, ILogger<KafkaOrderLog> logger)
    {
        ArgumentNullException.ThrowIfNull(engine);
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        _producer.Failed = OnFailed;
        engine.AckRouter = this;
        engine.MatchingCompletion.ContinueWith(
            _ => FailAll(), CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
    }

    public IOrderWriter CreateWriter(IOrderAckReceiver receiver)
    {
        ArgumentNullException.ThrowIfNull(receiver);
        return new Writer(this, receiver, _idleBatches.TryTake(out var batch) ? batch : _producer.CreateBatch());
    }

    private void OnFailed(long correlationId, bool mayExecute, string reason)
    {
        _logger.LogOrderAppendFailed(reason);
        if (mayExecute)
            Finish(correlationId, OrderAck.OutcomeUnknown, "Order log did not confirm the order; it may still execute");
        else
            Finish(correlationId, OrderAck.OrderLogUnavailable, "Order log is unavailable");
    }

    public void Route(long correlationId, in OrderAck ack)
    {
        if (_pending.TryTake(correlationId, out _, out var receiver)) // otherwise a replayed order
            receiver.OnAck(in ack);
    }

    private void Finish(long correlationId, int reason, string message)
    {
        if (_pending.TryTake(correlationId, out var orderId, out var receiver))
            receiver.OnAck(new OrderAck(orderId, false, reason, message));
    }

    private void FailAll()
    {
        _stopped = true;
        foreach (var correlationId in _pending.Snapshot())
            Finish(correlationId, OrderAck.OutcomeUnknown, EngineStopped);
    }

    public void Dispose() => FailAll();

    private sealed class Writer(KafkaOrderLog log, IOrderAckReceiver receiver, IOrderBatch batch) : IOrderWriter
    {
        private readonly PendingAcks.Sender _pending = log._pending.CreateSender();
        private IOrderBatch? _batch = batch;

        public ValueTask AppendAsync(SubmitOrderRequest order, CancellationToken token)
        {
            ArgumentNullException.ThrowIfNull(order);
            if (!_pending.TryAdd(order.Id, receiver, out var correlationId)) return WaitAndAppendAsync(order, token);

            Append(order, correlationId);
            return ValueTask.CompletedTask;
        }

        /// <summary>Too many orders of all clients wait for their outcome.</summary>
        private async ValueTask WaitAndAppendAsync(SubmitOrderRequest order, CancellationToken token)
        {
            Flush(); // orders held back here would never get their outcome
            long correlationId;
            while (!_pending.TryAdd(order.Id, receiver, out correlationId))
                await Task.Delay(1, token).ConfigureAwait(false);

            Append(order, correlationId);
        }

        private void Append(SubmitOrderRequest order, long correlationId)
        {
            ObjectDisposedException.ThrowIf(_batch is null, this);
            _batch.Add(order, correlationId);

            // Checked after the order is registered: either FailAll sees the order, or this sees the flag.
            if (log._stopped) log.Finish(correlationId, OrderAck.OutcomeUnknown, EngineStopped);
        }

        public void Flush()
        {
            _batch?.Flush();
            _pending.Release();
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _batch, null) is not { } batch) return;

            batch.Flush();
            _pending.Release();
            log._idleBatches.Add(batch);
        }
    }
}

internal static partial class KafkaOrderLogExtensions
{
    [LoggerMessage(EventId = 220, Level = LogLevel.Error, Message = "Order could not be appended to the log: {Reason}")]
    public static partial void LogOrderAppendFailed(this ILogger logger, string reason);
}
