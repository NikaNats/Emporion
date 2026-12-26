using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using static Emporion.ServiceDefaults.Librdkafka;

namespace Emporion.MarketMaker;

/// <summary>Writes orders to the order log. Not thread-safe.</summary>
internal sealed unsafe class OrderFeed : NativeProducer
{
    private readonly ILogger _logger;
    private readonly Dictionary<string, (long Key, byte[] Utf8)> _symbols;
    private readonly SharedMessages _messages;

    public OrderFeed(ProducerConfig config, IEnumerable<string> symbols, ILogger logger)
        : base(FailuresOnly(config), "orders", logger)
    {
        _logger = logger;
        // All orders of a symbol share one partition, which keeps them in price-time order.
        _symbols = symbols.ToDictionary(
            s => s, s => (KafkaPartitioning.GetSymbolKey(s), Encoding.UTF8.GetBytes(s)), StringComparer.Ordinal);
        _messages = new SharedMessages(this, OrderLogEntry.MaxOrders);
    }

    /// <summary>
    ///     Accepts an order. It may be held back until <see cref="Flush" />. While the client's buffer is
    ///     full this waits, at most until the oldest messages expire.
    /// </summary>
    /// <param name="order">Reused by the caller. Its symbol must be one of the constructor's.</param>
    /// <param name="activity">Sent along if it is sampled.</param>
    public void Add(SubmitOrderRequest order, Activity? activity)
    {
        var (key, utf8) = _symbols[order.Symbol];
        var target = _messages.Next(key, OrderLogEntry.MaxAppendedSize(utf8.Length), activity);
        _messages.Commit(OrderLogEntry.Append(target, order, 0, utf8));
    }

    public void Flush() => _messages.Flush();

    /// <summary>Returns false if some orders are still not confirmed.</summary>
    public bool WaitForDelivery(TimeSpan timeout) => TryFlush(timeout);

    private static ProducerConfig FailuresOnly(ProducerConfig config)
    {
        config.Set("delivery.report.only.error", "true");
        return config;
    }

    protected override void OnRefused(in Message message, ErrorCode error)
        => _logger.LogProduceError(new Error(error).Reason);

    protected override void OnDeliveryReports(ReadOnlySpan<nint> messages)
    {
        foreach (var message in messages)
        {
            var error = ((Message*)message)->Error;
            if (error != ErrorCode.NoError) _logger.LogProduceError(new Error(error).Reason);
        }
    }
}
