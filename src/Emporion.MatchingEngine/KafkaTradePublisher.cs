using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using static Emporion.ServiceDefaults.Librdkafka;

namespace Emporion.MatchingEngine;

/// <summary>
///     Publishes trades and reports their confirmations to the orders behind them. Consecutive trades of
///     an instrument share a message, which saves the client, the broker and the readers most of their work.
/// </summary>
internal sealed class KafkaTradePublisher(ProducerConfig config, ILogger<KafkaTradePublisher> logger)
    : NativeProducer(config, "trades", logger), ITradePublisher
{
    private const int MaxTradesPerMessage = 64;
    private const int MaxMessagesPerBatch = 64;
    private const int MaxValueSize = 8 * 1024 - sizeof(long);
    private const int MaxSymbolLength = 64;

    // A delivery report carries the index of the message's trades here. They are reused afterwards.
    private readonly ConcurrentQueue<MessageTrades> _unused = new();
    private readonly Lock _growing = new();
    private MessageTrades[] _all = [];
    private int _count;

    public ITradeWriter CreateWriter() => new Writer(this);

    public void WaitForDelivery(TimeSpan timeout)
    {
        if (!TryFlush(timeout))
            logger.LogTradeProduceError($"Trades were not confirmed within {timeout.TotalSeconds:N0} s.");
    }

    private MessageTrades Rent()
    {
        if (_unused.TryDequeue(out var trades)) return trades;

        lock (_growing)
        {
            // The event thread reads the array without the lock, so it only ever sees a complete one.
            if (_count == _all.Length)
            {
                var larger = new MessageTrades[Math.Max(256, _count * 2)];
                _all.CopyTo(larger, 0);
                Volatile.Write(ref _all, larger);
            }

            return _all[_count] = new MessageTrades(_count++);
        }
    }

    private void Report(nint opaque, bool isError)
    {
        var trades = Volatile.Read(ref _all)[opaque];
        trades.Window!.MarkTradesDelivered(trades.Seqs, isError);
        trades.Clear();
        _unused.Enqueue(trades);
    }

    protected override void OnRefused(in Message message, ErrorCode error)
    {
        logger.LogTradeProduceError(new Error(error).Reason);
        Report(message.Opaque, isError: true);
    }

    protected override unsafe void OnDeliveryReports(ReadOnlySpan<nint> messages)
    {
        var lastError = ErrorCode.NoError;
        foreach (var pointer in messages)
        {
            ref readonly var message = ref *(Message*)pointer;
            var error = message.Error;
            if (error != ErrorCode.NoError && error != lastError)
                logger.LogTradeProduceError(new Error(error).Reason); // once for a whole series

            lastError = error;
            Report(message.Opaque, error != ErrorCode.NoError);
        }
    }

    /// <summary>What has to be known about the trades of a message until it is confirmed.</summary>
    private sealed class MessageTrades(int index)
    {
        private long[] _seqs = new long[4]; // grows, because most messages are small while the market is quiet
        private int _count;

        public int Index => index;
        public DeliveryWatermarkTracker.PartitionWindow? Window { get; private set; }

        /// <summary>The positions of the orders in the window, once per trade.</summary>
        public ReadOnlySpan<long> Seqs => _seqs.AsSpan(0, _count);

        // Only used until the message is handed over.
        public TradeRoute? Route { get; private set; }
        public int Position { get; set; }
        public int Size { get; set; }

        public bool HasRoom => _count < MaxTradesPerMessage &&
                               MaxValueSize - Size >= TradeLogEntry.MaxAppendedSize(MaxSymbolLength);

        public void Start(TradeRoute route, in DeliveryWatermarkTracker.OrderAckTicket ticket)
        {
            Route = route;
            Window = ticket.Window ?? throw new InvalidOperationException("A trade needs the ticket of its order.");
        }

        public void Add(long seq)
        {
            if (_count == _seqs.Length) Array.Resize(ref _seqs, _count * 2);
            _seqs[_count++] = seq;
        }

        public void Clear()
        {
            _count = 0;
            Size = 0;
            Route = null;
            Window = null;
        }
    }

    private sealed class Writer(KafkaTradePublisher publisher) : ITradeWriter
    {
        private readonly Batch _batch = new(publisher, MaxMessagesPerBatch, MaxValueSize);

        // The newest message of every instrument, which takes further trades. There are only a few.
        private readonly List<MessageTrades> _open = [];

        public void Write(
            in TradeMessage trade,
            TradeRoute route,
            in DeliveryWatermarkTracker.OrderAckTicket ticket,
            Activity? activity)
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThan(route.SymbolUtf8.Length, MaxSymbolLength);

            if (activity is { Recorded: true })
            {
                WriteTraced(in trade, route, in ticket, activity);
                return;
            }

            var message = FindMessage(route, in ticket);
            message.Size += TradeLogEntry.Append(
                _batch.ValueOf(message.Position)[message.Size..], in trade, route.SymbolUtf8);
            _batch.Resize(message.Position, message.Size);
            message.Add(ticket.Seq);
        }

        public void Flush()
        {
            _open.Clear();
            _batch.Flush();
        }

        private MessageTrades FindMessage(TradeRoute route, in DeliveryWatermarkTracker.OrderAckTicket ticket)
        {
            var index = 0;
            while (index < _open.Count && _open[index].Route != (object)route) index++;
            if (index < _open.Count && _open[index] is { HasRoom: true } open && open.Window == ticket.Window)
                return open;

            if (_batch.IsFull)
            {
                Flush();
                index = 0;
            }

            var message = publisher.Rent();
            message.Start(route, in ticket);
            message.Position = _batch.Reserve(route.Key, message.Index);
            if (index < _open.Count) _open[index] = message;
            else _open.Add(message);
            return message;
        }

        /// <summary>The trace context is a header of the message, so this trade gets one of its own.</summary>
        private void WriteTraced(
            in TradeMessage trade,
            TradeRoute route,
            in DeliveryWatermarkTracker.OrderAckTicket ticket,
            Activity activity)
        {
            Flush(); // earlier trades go first
            var message = publisher.Rent();
            message.Start(route, in ticket);
            message.Add(ticket.Seq);
            var size = TradeLogEntry.Append(_batch.NextValue, in trade, route.SymbolUtf8);
            _batch.Add(route.Key, size, message.Index, activity);
        }
    }
}

internal static partial class TradePublisherLogExtensions
{
    [LoggerMessage(EventId = 104, Level = LogLevel.Warning, Message = "Failed to produce trade to Kafka: {Reason}")]
    public static partial void LogTradeProduceError(this ILogger logger, string reason);
}
