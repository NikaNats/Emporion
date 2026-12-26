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

    // Refused orders are reported by the thread that sends them, all others by the event thread.
    private readonly ThreadLocal<(OrderLogEntry Entry, SymbolCache Symbols)> _failed =
        new(static () => (new OrderLogEntry(), new SymbolCache([.. InstrumentCatalog.All.Select(i => i.Symbol)])));

    protected override void OnRefused(in Message message, ErrorCode error)
        => ReportFailure(in message, mayExecute: false, error);

    /// <summary>A failure concerns every order of the message. Its bytes are still there to name them.</summary>
    private void ReportFailure(in Message message, bool mayExecute, ErrorCode error)
    {
        if (Failed is not { } failed) return;

        var (entry, symbols) = _failed.Value;
        entry.Decode(new ReadOnlySpan<byte>(message.Payload, checked((int)message.PayloadLength)), symbols);
        var reason = new Error(error).Reason;
        foreach (ref readonly var order in entry.Orders) failed(order.CorrelationId, mayExecute, reason);
    }

    protected override void OnDeliveryReports(ReadOnlySpan<nint> messages)
    {
        foreach (var pointer in messages)
        {
            var message = (Message*)pointer;
            if (message->Error != ErrorCode.NoError)
                ReportFailure(in *message, GetStatus(message) != MessageNotPersisted, message->Error);
        }
    }

    private sealed class OrderBatch(KafkaOrderProducer producer) : IOrderBatch
    {
        private readonly SharedMessages _messages = new(producer, OrderLogEntry.MaxOrders);

        public void Add(SubmitOrderRequest order, long correlationId)
        {
            var (key, symbolUtf8) = Routes[order.Symbol];
            var target = _messages.Next(
                key, OrderLogEntry.MaxAppendedSize(symbolUtf8.Length), producer.TraceOrders ? Activity.Current : null);
            _messages.Commit(OrderLogEntry.Append(target, order, correlationId, symbolUtf8));
        }

        public void Flush() => _messages.Flush();
    }

    private bool TraceOrders { get; } = traceOrders;
}
