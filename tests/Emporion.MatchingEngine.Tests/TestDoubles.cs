using Confluent.Kafka;
using Emporion.MatchingEngine.Models;
using Emporion.MatchingEngine.Services;
using Emporion.Protos;
using Microsoft.Extensions.Logging.Abstractions;

namespace Emporion.MatchingEngine.Tests;

/// <summary>
///     Hand-written trade producer: it allocates nothing, so engine allocations can be measured,
///     and it can hold delivery reports back to simulate an unreachable broker.
/// </summary>
internal sealed class FakeTradeProducer : IProducer<long, TradeExecuted>
{
    private readonly DeliveryReport<long, TradeExecuted> _success = DeliveryReportFactory.Success();
    private readonly List<Action<DeliveryReport<long, TradeExecuted>>> _held = [];
    private long _produced;
    private long _lastMakerOrderId;

    /// <summary>While true, delivery reports are queued until <see cref="ReleaseDeliveries" />.</summary>
    public bool HoldDeliveries { get; init; }

    public long ProducedCount => Interlocked.Read(ref _produced);
    public long LastMakerOrderId => Interlocked.Read(ref _lastMakerOrderId);

    /// <summary>When set, a copy of every produced trade is added to it.</summary>
    public System.Collections.Concurrent.ConcurrentQueue<TradeExecuted>? Trades { get; init; }

    public void ReleaseDeliveries()
    {
        lock (_held)
        {
            foreach (var handler in _held) handler(_success);
            _held.Clear();
        }
    }

    public void Produce(string topic, Message<long, TradeExecuted> message,
        Action<DeliveryReport<long, TradeExecuted>>? deliveryHandler = null)
    {
        Interlocked.Exchange(ref _lastMakerOrderId, message.Value.MakerOrderId);
        Trades?.Enqueue(message.Value.Clone()); // the engine reuses the message
        Interlocked.Increment(ref _produced);
        if (deliveryHandler is null) return;

        if (!HoldDeliveries)
        {
            deliveryHandler(_success);
            return;
        }

        lock (_held) _held.Add(deliveryHandler);
    }

    public void Produce(TopicPartition topicPartition, Message<long, TradeExecuted> message,
        Action<DeliveryReport<long, TradeExecuted>>? deliveryHandler = null)
        => Produce(topicPartition.Topic, message, deliveryHandler);

    public Task<DeliveryResult<long, TradeExecuted>> ProduceAsync(string topic,
        Message<long, TradeExecuted> message, CancellationToken cancellationToken = default)
        => throw new NotSupportedException();

    public Task<DeliveryResult<long, TradeExecuted>> ProduceAsync(TopicPartition topicPartition,
        Message<long, TradeExecuted> message, CancellationToken cancellationToken = default)
        => throw new NotSupportedException();

    public int Poll(TimeSpan timeout) => 0;
    public int Flush(TimeSpan timeout) => 0;
    public void Flush(CancellationToken cancellationToken = default) { }
    public void InitTransactions(TimeSpan timeout) { }
    public void BeginTransaction() { }
    public void CommitTransaction(TimeSpan timeout) { }
    public void CommitTransaction() { }
    public void AbortTransaction(TimeSpan timeout) { }
    public void AbortTransaction() { }

    public void SendOffsetsToTransaction(IEnumerable<TopicPartitionOffset> offsets,
        IConsumerGroupMetadata groupMetadata, TimeSpan timeout) { }

    public int AddBrokers(string brokers) => 0;
    public void SetSaslCredentials(string username, string password) { }
    public Handle Handle => throw new NotSupportedException();
    public string Name => "fake-trade-producer";
    public void Dispose() { }
}

/// <summary>Order log without a broker: flushed orders go straight to the engine.</summary>
internal sealed class InProcessOrderLog(EngineWorker engine) : IOrderLog
{
    public IOrderWriter CreateWriter(IOrderAckReceiver receiver) => new Writer(engine, receiver);

    private sealed class Writer(EngineWorker engine, IOrderAckReceiver receiver) : IOrderWriter
    {
        private readonly List<OrderEnvelope> _held = [];

        public ValueTask AppendAsync(SubmitOrderRequest order, CancellationToken token)
        {
            _held.Add(new OrderEnvelope(
                new Order(order.Id, (OrderSide)order.Side, order.Price, order.Quantity, order.AccountId, order.Symbol,
                    (OrderExecutionType)order.OrderType),
                OnProcessed: ack => receiver.OnAck(in ack)));
            return ValueTask.CompletedTask;
        }

        public void Flush()
        {
            foreach (var order in _held) engine.EnqueueOrderAsync(order).AsTask().GetAwaiter().GetResult();
            _held.Clear();
        }

        public void Dispose() => Flush();
    }
}

internal sealed class TempDirectory : IDisposable
{
    public string Path { get; } = Directory.CreateTempSubdirectory("emporion-test-").FullName;

    public string SnapshotFile => System.IO.Path.Combine(Path, "orderbook.snapshot.bin");

    public void Dispose() => Directory.Delete(Path, recursive: true);
}

internal static class EngineTestHelpers
{
    public static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(10);

    public static EngineWorker CreateEngine(FakeTradeProducer producer, EngineOptions? options = null,
        bool enableSnapshot = false)
        => new(NullLogger<EngineWorker>.Instance, producer, initialTradeId: 0, enableSnapshot: enableSnapshot,
            options: options ?? new EngineOptions { OrderPoolSize = 100_000 });

    /// <summary>Enqueues one envelope and waits for the matching thread's answer.</summary>
    public static async Task<OrderAck> SubmitAsync(this EngineWorker engine, OrderEnvelope envelope)
    {
        var answer = new TaskCompletionSource<OrderAck>(TaskCreationOptions.RunContinuationsAsynchronously);
        await engine.EnqueueOrderAsync(envelope with { OnProcessed = answer.SetResult },
            TestContext.Current.CancellationToken);
        return await answer.Task.WaitAsync(WaitLimit, TestContext.Current.CancellationToken);
    }

    public static Task<OrderAck> SubmitAsync(this EngineWorker engine, Order order,
        TopicPartitionOffset? offset = null)
        => engine.SubmitAsync(new OrderEnvelope(order, offset));

    public static async Task WaitUntilAsync(Func<bool> condition, string description)
    {
        var deadline = DateTime.UtcNow + WaitLimit;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"Timed out waiting for: {description}");
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }
    }
}
