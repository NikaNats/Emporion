using System.Diagnostics;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using static Emporion.ServiceDefaults.Librdkafka;

namespace Emporion.MatchingEngine;

/// <summary>Publishes trades in batches and reports their confirmations to the orders behind them.</summary>
internal sealed unsafe class KafkaTradePublisher(ProducerConfig config, ILogger<KafkaTradePublisher> logger)
    : NativeProducer(config, "trades", logger), ITradePublisher
{
    // A confirmation carries one number: the order's partition above its position in that window.
    private const int SeqBits = 54;
    private const long SeqMask = (1L << SeqBits) - 1;

    /// <summary>Index 0 holds the window of orders that did not come from Kafka.</summary>
    private readonly DeliveryWatermarkTracker.PartitionWindow?[] _windows =
        new DeliveryWatermarkTracker.PartitionWindow?[TradeIdentity.MaxPartitions + 1];

    private long[] _seqs = []; // owned by the event thread

    public ITradeWriter CreateWriter() => new Writer(this);

    public void WaitForDelivery(TimeSpan timeout)
    {
        if (!TryFlush(timeout))
            logger.LogTradeProduceError($"Trades were not confirmed within {timeout.TotalSeconds:N0} s.");
    }

    private nint ToOpaque(in DeliveryWatermarkTracker.OrderAckTicket ticket)
    {
        if (ticket.Window is not { } window)
            throw new InvalidOperationException("A trade needs the ticket of its order.");

        // Matching threads always write the same window here; handing the trade over publishes it.
        var index = window.Partition + 1;
        if (_windows[index] != window) _windows[index] = window;
        return (nint)(((long)index << SeqBits) | ticket.Seq);
    }

    protected override void OnRefused(nint opaque, ErrorCode error)
    {
        logger.LogTradeProduceError(new Error(error).Reason);
        _windows[opaque >> SeqBits]!.MarkTradesDelivered([opaque & SeqMask], isError: true);
    }

    /// <summary>Consecutive trades with the same outcome and partition are reported together.</summary>
    protected override void OnDeliveryReports(ReadOnlySpan<nint> messages)
    {
        if (_seqs.Length < messages.Length) _seqs = new long[Math.Max(1024, messages.Length)];

        for (var start = 0; start < messages.Length;)
        {
            ref readonly var first = ref *(Message*)messages[start];
            var window = first.Opaque >> SeqBits;
            var error = first.Error;
            var end = start;
            do
            {
                _seqs[end - start] = ((Message*)messages[end])->Opaque & SeqMask;
                end++;
            } while (end < messages.Length && ((Message*)messages[end])->Opaque >> SeqBits == window &&
                     ((Message*)messages[end])->Error == error);

            var isError = error != ErrorCode.NoError;
            if (isError) logger.LogTradeProduceError(new Error(error).Reason);
            _windows[window]!.MarkTradesDelivered(_seqs.AsSpan(0, end - start), isError);
            start = end;
        }
    }

    private sealed class Writer(KafkaTradePublisher publisher) : ITradeWriter
    {
        private const int MaxSymbolLength = 64;

        private readonly Batch _batch = new(publisher);

        public void Write(
            in TradeMessage trade,
            TradeRoute route,
            in DeliveryWatermarkTracker.OrderAckTicket ticket,
            Activity? activity)
        {
            Debug.Assert(TradeMessage.MaxEncodedSize(MaxSymbolLength) <= Batch.MaxValueSize);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(route.SymbolUtf8.Length, MaxSymbolLength);

            var size = trade.Encode(_batch.NextValue, route.SymbolUtf8);
            _batch.Add(route.Key, size, publisher.ToOpaque(in ticket), activity);
        }

        public void Flush() => _batch.Flush();
    }
}

internal static partial class TradePublisherLogExtensions
{
    [LoggerMessage(EventId = 104, Level = LogLevel.Warning, Message = "Failed to produce trade to Kafka: {Reason}")]
    public static partial void LogTradeProduceError(this ILogger logger, string reason);
}
