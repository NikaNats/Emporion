using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using Confluent.Kafka;
using FalconFX.Protos;
using FalconFX.ServiceDefaults;
using static FalconFX.ServiceDefaults.Librdkafka;

namespace FalconFX.MatchingEngine;

/// <summary>
///     Publishes trades with librdkafka directly. Compared with the managed producer, trades are
///     handed over in batches, encoded in place, and their confirmations are read in batches, all
///     without allocating.
/// </summary>
internal sealed unsafe class KafkaTradePublisher : ITradePublisher, IDisposable
{
    private const string Topic = "trades";
    private const int BatchSize = 256;

    // A confirmation carries one number: the order's partition above its position in that window.
    private const int SeqBits = 54;
    private const long SeqMask = (1L << SeqBits) - 1;

    private readonly ILogger<KafkaTradePublisher> _logger;
    private readonly nint _client;
    private readonly nint _topic;
    private readonly nint _queue;
    private readonly Thread _confirmations;

    /// <summary>Index 0 holds the window of orders that did not come from Kafka.</summary>
    private readonly DeliveryWatermarkTracker.PartitionWindow?[] _windows =
        new DeliveryWatermarkTracker.PartitionWindow?[TradeIdentity.MaxPartitions + 1];

    private volatile bool _stopping;

    public KafkaTradePublisher(ProducerConfig config, ILogger<KafkaTradePublisher> logger)
    {
        ArgumentNullException.ThrowIfNull(config);
        if (!Environment.Is64BitProcess)
            throw new PlatformNotSupportedException("The matching engine needs a 64-bit process.");

        _logger = logger;
        _client = CreateClient(config);
        _queue = GetMainQueue(_client);
        SetLogQueue(_client, _queue);
        _topic = NewTopic(_client, Topic, 0);

        _confirmations = new Thread(ServeEvents) { IsBackground = true, Name = "FalconFX.TradeConfirmations" };
        _confirmations.Start();
    }

    private static nint CreateClient(ProducerConfig config)
    {
        const int errorSize = 512;
        var error = stackalloc byte[errorSize];
        var native = NewConfig();
        try
        {
            foreach (var (key, value) in config)
                if (!key.StartsWith("dotnet.", StringComparison.Ordinal)) // settings of the managed client
                    Set(key, value);

            Set("log.queue", "true");
            EnableEvents(native, EventType.DeliveryReport | EventType.Error | EventType.Log);

            var client = NewClient(ProducerType, native, error, errorSize);
            if (client == 0) throw new InvalidOperationException(Marshal.PtrToStringUTF8((nint)error));

            native = 0;
            return client;
        }
        finally
        {
            if (native != 0) DestroyConfig(native);
        }

        void Set(string key, string value)
        {
            if (SetConfig(native, key, value, error, errorSize) != ConfigOk)
                throw new InvalidOperationException(Marshal.PtrToStringUTF8((nint)error));
        }
    }

    public ITradeWriter CreateWriter() => new Writer(this);

    public void WaitForDelivery(TimeSpan timeout)
    {
        if (Flush(_client, (int)timeout.TotalMilliseconds) != ErrorCode.NoError)
            _logger.LogTradeProduceError($"Trades were not confirmed within {timeout.TotalSeconds:N0} s.");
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

    private void Fail(nint opaque, ErrorCode error)
    {
        _logger.LogTradeProduceError(new Error(error).Reason);
        _windows[opaque >> SeqBits]!.MarkTradesDelivered([opaque & SeqMask], isError: true);
    }

    private void ServeEvents()
    {
        var messages = new nint[1024];
        var seqs = new long[messages.Length];
        while (!_stopping)
        {
            var kafkaEvent = PollQueue(_queue, 100);
            if (kafkaEvent == 0) continue;

            try
            {
                switch (GetEventType(kafkaEvent))
                {
                    case EventType.DeliveryReport:
                        ReadConfirmations(kafkaEvent, messages, seqs);
                        break;
                    case EventType.Error:
                        _logger.LogTradeClientError(Marshal.PtrToStringUTF8(GetEventError(kafkaEvent)));
                        break;
                    case EventType.Log when GetEventLog(kafkaEvent, out _, out var text, out var level) == 0:
                        LogClientMessage(level, Marshal.PtrToStringUTF8(text));
                        break;
                }
            }
            finally
            {
                DestroyEvent(kafkaEvent);
            }
        }
    }

    /// <summary>Consecutive trades with the same outcome and partition are reported together.</summary>
    private void ReadConfirmations(nint kafkaEvent, nint[] messages, long[] seqs)
    {
        fixed (nint* pointers = messages)
        {
            int count;
            while ((count = (int)GetEventMessages(kafkaEvent, (Message**)pointers, (nuint)messages.Length)) > 0)
            {
                for (var start = 0; start < count;)
                {
                    ref readonly var first = ref *(Message*)pointers[start];
                    var window = first.Opaque >> SeqBits;
                    var error = first.Error;
                    var end = start;
                    do
                    {
                        seqs[end - start] = ((Message*)pointers[end])->Opaque & SeqMask;
                        end++;
                    } while (end < count && ((Message*)pointers[end])->Opaque >> SeqBits == window &&
                             ((Message*)pointers[end])->Error == error);

                    var isError = error != ErrorCode.NoError;
                    if (isError) _logger.LogTradeProduceError(new Error(error).Reason);
                    _windows[window]!.MarkTradesDelivered(seqs.AsSpan(0, end - start), isError);
                    start = end;
                }
            }
        }
    }

    private void LogClientMessage(int syslogLevel, string? message)
        => _logger.LogTradeClientMessage(
            syslogLevel switch { <= 3 => LogLevel.Error, 4 => LogLevel.Warning, <= 6 => LogLevel.Information, _ => LogLevel.Debug },
            message);

    /// <summary>All writers must have stopped. Trades that are not confirmed yet are lost.</summary>
    public void Dispose()
    {
        if (_stopping) return;

        _stopping = true;
        _confirmations.Join();
        DestroyTopic(_topic);
        DestroyQueue(_queue);
        DestroyClient(_client);
    }

    private sealed class Writer : ITradeWriter
    {
        private const MessageFlags Flags = MessageFlags.Copy | MessageFlags.Block;
        private const int KeySize = sizeof(long);
        private const int SlotSize = 256;
        private const int MaxSymbolLength = 64;

        private readonly KafkaTradePublisher _publisher;

        // Both arrays are pinned for good, so that native code can read them. The key of every message
        // is stored in front of its value.
        private readonly Message[] _messages = GC.AllocateArray<Message>(BatchSize, pinned: true);
        private readonly byte[] _data = GC.AllocateUninitializedArray<byte>(BatchSize * SlotSize, pinned: true);
        private int _count;

        public Writer(KafkaTradePublisher publisher)
        {
            Debug.Assert(TradeMessage.MaxEncodedSize(MaxSymbolLength) <= SlotSize - KeySize);
            _publisher = publisher;
            var data = (byte*)Marshal.UnsafeAddrOfPinnedArrayElement(_data, 0);
            for (var i = 0; i < _messages.Length; i++)
            {
                _messages[i].Key = data + i * SlotSize;
                _messages[i].KeyLength = KeySize;
                _messages[i].Payload = data + i * SlotSize + KeySize;
            }
        }

        public void Write(
            in TradeMessage trade,
            TradeRoute route,
            in DeliveryWatermarkTracker.OrderAckTicket ticket,
            Activity? activity)
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThan(route.SymbolUtf8.Length, MaxSymbolLength);

            var slot = _data.AsSpan(_count * SlotSize, SlotSize);
            BinaryPrimitives.WriteInt64BigEndian(slot, route.Key);
            ref var message = ref _messages[_count++];
            message.PayloadLength = (nuint)trade.Encode(slot[KeySize..], route.SymbolUtf8);
            message.Opaque = _publisher.ToOpaque(in ticket);

            if (activity is { Recorded: true })
            {
                _count--; // earlier trades go first
                Flush();
                ProduceTraced(in message, activity);
            }
            else if (_count == BatchSize)
            {
                Flush();
            }
        }

        public void Flush()
        {
            var count = _count;
            if (count == 0) return;

            _count = 0;
            var messages = (Message*)Marshal.UnsafeAddrOfPinnedArrayElement(_messages, 0);
            if (ProduceBatch(_publisher._topic, UnassignedPartition, Flags, messages, count) == count) return;

            foreach (ref readonly var message in _messages.AsSpan(0, count))
                if (message.Error != ErrorCode.NoError)
                    _publisher.Fail(message.Opaque, message.Error);
        }

        /// <summary>Batches cannot carry headers, so the few sampled trades are sent one by one.</summary>
        private void ProduceTraced(in Message message, Activity activity)
        {
            var headers = new Headers();
            KafkaTracing.Inject(activity, headers);

            var arguments = stackalloc ProduceArgument[5 + headers.Count];
            var count = 0;
            arguments[count++] = ProduceArgument.Topic(_publisher._topic);
            arguments[count++] = ProduceArgument.Flags(Flags);
            arguments[count++] = ProduceArgument.Key(message.Key, KeySize);
            arguments[count++] = ProduceArgument.Value(message.Payload, (int)message.PayloadLength);
            arguments[count++] = ProduceArgument.Opaque(message.Opaque);

            var pins = new List<GCHandle>(headers.Count * 2);
            try
            {
                foreach (var header in headers)
                {
                    var value = header.GetValueBytes();
                    arguments[count++] = ProduceArgument.Header(
                        Pin(Encoding.UTF8.GetBytes(header.Key + '\0')), Pin(value), value.Length);
                }

                var error = Produce(_publisher._client, arguments, (nuint)count);
                if (error == 0) return;

                _publisher.Fail(message.Opaque, GetErrorCode(error));
                DestroyError(error);
            }
            finally
            {
                foreach (var pin in pins) pin.Free();
            }

            byte* Pin(byte[] bytes)
            {
                var handle = GCHandle.Alloc(bytes, GCHandleType.Pinned);
                pins.Add(handle);
                return (byte*)handle.AddrOfPinnedObject();
            }
        }
    }
}

internal static partial class TradePublisherLogExtensions
{
    [LoggerMessage(EventId = 104, Level = LogLevel.Warning, Message = "Failed to produce trade to Kafka: {Reason}")]
    public static partial void LogTradeProduceError(this ILogger logger, string reason);

    [LoggerMessage(EventId = 120, Level = LogLevel.Warning, Message = "Kafka trade producer: {Reason}")]
    public static partial void LogTradeClientError(this ILogger logger, string? reason);

    [LoggerMessage(EventId = 121, Message = "Kafka trade producer: {Message}")]
    public static partial void LogTradeClientMessage(this ILogger logger, LogLevel level, string? message);
}
