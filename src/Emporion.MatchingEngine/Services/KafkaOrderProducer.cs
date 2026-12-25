using System.Collections.Frozen;
using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using static Emporion.ServiceDefaults.Librdkafka;

namespace Emporion.MatchingEngine.Services;

/// <summary>Told once about every order that did not reach the log for certain.</summary>
/// <param name="correlationId">As given to <see cref="IOrderBatch.Add" />.</param>
/// <param name="mayExecute">The broker may have the order although it did not confirm it.</param>
/// <param name="reason">For the service's own log.</param>
internal delegate void OrderFailedHandler(long correlationId, bool mayExecute, string reason);

/// <summary>Sends orders to the broker.</summary>
internal interface IOrderProducer
{
    /// <summary>Must be set before the first order is sent.</summary>
    OrderFailedHandler? Failed { set; }

    IOrderBatch CreateBatch();
}

/// <summary>Orders of one sender. Not thread-safe.</summary>
internal interface IOrderBatch
{
    /// <summary>Accepts an order of a known instrument. It may be held back until <see cref="Flush" />.</summary>
    void Add(SubmitOrderRequest order, long correlationId);

    void Flush();
}

/// <summary>Writes orders to the topic that every other order comes from.</summary>
internal sealed unsafe class KafkaOrderProducer(
    ProducerConfig config,
    ILogger<KafkaOrderProducer> logger,
    bool traceOrders = false)
    : NativeProducer(FailuresOnly(config), "orders", logger), IOrderProducer
{
    private static readonly FrozenDictionary<string, (long Key, byte[] SymbolUtf8)> Routes =
        InstrumentCatalog.All.ToFrozenDictionary(
            i => i.Symbol,
            i => (KafkaPartitioning.GetSymbolKey(i.Symbol), Encoding.UTF8.GetBytes(i.Symbol)),
            StringComparer.Ordinal);

    public OrderFailedHandler? Failed { private get; set; }

    public IOrderBatch CreateBatch() => new OrderBatch(this);

    /// <summary>An order that arrived needs no report, because the engine reads it back.</summary>
    private static ProducerConfig FailuresOnly(ProducerConfig config)
    {
        config.Set("delivery.report.only.error", "true");
        return config;
    }

    protected override void OnRefused(nint opaque, ErrorCode error)
        => Failed?.Invoke(opaque, mayExecute: false, new Error(error).Reason);

    protected override void OnDeliveryReports(ReadOnlySpan<nint> messages)
    {
        foreach (var pointer in messages)
        {
            var message = (Message*)pointer;
            if (message->Error != ErrorCode.NoError)
                Failed?.Invoke(
                    message->Opaque, GetStatus(message) != MessageNotPersisted, new Error(message->Error).Reason);
        }
    }

    private sealed class OrderBatch(KafkaOrderProducer producer) : IOrderBatch
    {
        private readonly Batch _batch = new(producer);

        public void Add(SubmitOrderRequest order, long correlationId)
        {
            var (key, symbolUtf8) = Routes[order.Symbol];
            var size = OrderMessage.Encode(order, correlationId, symbolUtf8, _batch.NextValue);
            _batch.Add(key, size, (nint)correlationId, producer.TraceOrders ? Activity.Current : null);
        }

        public void Flush() => _batch.Flush();
    }

    private bool TraceOrders { get; } = traceOrders;
}
