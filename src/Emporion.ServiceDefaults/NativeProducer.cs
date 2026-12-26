using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using static Emporion.ServiceDefaults.Librdkafka;

namespace Emporion.ServiceDefaults;

/// <summary>
///     Writes one topic with librdkafka directly. Compared with the managed producer, messages are
///     handed over in batches, encoded in place, and their delivery reports are read in batches, all
///     without allocating.
/// </summary>
internal abstract unsafe class NativeProducer : IDisposable
{
    private readonly ILogger _logger;
    private readonly nint _client;
    private readonly nint _topic;
    private readonly nint _queue;
    private readonly Thread _events;
    private volatile bool _stopping;

    protected NativeProducer(ProducerConfig config, string topic, ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(config);
        if (!Environment.Is64BitProcess)
            throw new PlatformNotSupportedException("The Kafka producer needs a 64-bit process.");

        _logger = logger;
        _client = CreateClient(config);
        _queue = GetMainQueue(_client);
        SetLogQueue(_client, _queue);
        _topic = NewTopic(_client, topic, 0);

        _events = new Thread(ServeEvents) { IsBackground = true, Name = $"Emporion.Producer.{topic}" };
        _events.Start();
    }

    /// <summary>Called on the event thread. The messages are only valid during the call.</summary>
    protected abstract void OnDeliveryReports(ReadOnlySpan<nint> messages);

    /// <summary>The client did not accept this message, so it will not be sent. It is only valid during the call.</summary>
    protected abstract void OnRefused(in Message message, ErrorCode error);

    /// <summary>Waits until every message was delivered or has failed.</summary>
    protected bool TryFlush(TimeSpan timeout)
        => Librdkafka.Flush(_client, (int)timeout.TotalMilliseconds) == ErrorCode.NoError;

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

    private void ServeEvents()
    {
        var messages = new nint[1024];
        while (!_stopping)
        {
            var kafkaEvent = PollQueue(_queue, 100);
            if (kafkaEvent == 0) continue;

            try
            {
                switch (GetEventType(kafkaEvent))
                {
                    case EventType.DeliveryReport:
                        ReadDeliveryReports(kafkaEvent, messages);
                        break;
                    case EventType.Error:
                        _logger.LogProducerError(Marshal.PtrToStringUTF8(GetEventError(kafkaEvent)));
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

    private void ReadDeliveryReports(nint kafkaEvent, nint[] messages)
    {
        fixed (nint* pointers = messages)
        {
            int count;
            while ((count = (int)GetEventMessages(kafkaEvent, (Message**)pointers, (nuint)messages.Length)) > 0)
                OnDeliveryReports(messages.AsSpan(0, count));
        }
    }

    private void LogClientMessage(int syslogLevel, string? message)
        => _logger.LogProducerMessage(
            syslogLevel switch { <= 3 => LogLevel.Error, 4 => LogLevel.Warning, <= 6 => LogLevel.Information, _ => LogLevel.Debug },
            message);

    /// <summary>All batches must be out of use. Messages that are not confirmed yet are lost.</summary>
    public void Dispose()
    {
        if (_stopping) return;

        _stopping = true;
        _events.Join();
        DestroyTopic(_topic);
        DestroyQueue(_queue);
        DestroyClient(_client);
    }

    /// <summary>
    ///     Items that are encoded in place and may follow each other in one message. Consecutive items with
    ///     the same key share a message, which saves the client, the broker and the readers most of their
    ///     work. Not thread-safe.
    /// </summary>
    /// <param name="producer">Sends the messages.</param>
    /// <param name="maxItems">Items per message.</param>
    protected sealed class SharedMessages(NativeProducer producer, int maxItems)
    {
        private const int MaxValueSize = 8 * 1024 - sizeof(long);

        private struct OpenMessage
        {
            public long Key;
            public int Position;
            public int Size;
            public int Items;
        }

        private readonly Batch _batch = new(producer, capacity: 64, MaxValueSize);

        // The newest message of every key, which takes further items. There are only a few.
        private OpenMessage[] _open = new OpenMessage[8];
        private int _openCount;
        private int _current;
        private long _currentKey;
        private Activity? _currentActivity;

        /// <summary>Where the next item has to be written before <see cref="Commit" />.</summary>
        /// <param name="key">Decides the partition.</param>
        /// <param name="maxSize">Bytes the item needs at most.</param>
        /// <param name="activity">Sent along if it is sampled. It is a header, so the item gets a message of its own.</param>
        public Span<byte> Next(long key, int maxSize, Activity? activity)
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThan(maxSize, MaxValueSize);
            if (activity is { Recorded: true })
            {
                Flush(); // earlier items go first
                _currentKey = key;
                _currentActivity = activity;
                return _batch.NextValue;
            }

            _current = FindMessage(key, maxSize);
            ref readonly var message = ref _open[_current];
            return _batch.ValueOf(message.Position)[message.Size..];
        }

        /// <summary>Accepts the item. It may be held back until <see cref="Flush" />.</summary>
        /// <param name="size">Bytes that were written.</param>
        public void Commit(int size)
        {
            if (_currentActivity is { } activity)
            {
                _currentActivity = null;
                _batch.Add(_currentKey, size, 0, activity);
                return;
            }

            ref var message = ref _open[_current];
            message.Size += size;
            message.Items++;
            _batch.Resize(message.Position, message.Size);
        }

        public void Flush()
        {
            _openCount = 0;
            _batch.Flush();
        }

        private int FindMessage(long key, int size)
        {
            var index = 0;
            while (index < _openCount && _open[index].Key != key) index++;
            if (index < _openCount && _open[index].Items < maxItems && MaxValueSize - _open[index].Size >= size)
                return index;

            if (_batch.IsFull)
            {
                Flush();
                index = 0;
            }

            if (index == _open.Length) Array.Resize(ref _open, index * 2);
            if (index == _openCount) _openCount++;
            _open[index] = new OpenMessage { Key = key, Position = _batch.Reserve(key, 0) };
            return index;
        }
    }

    /// <summary>Messages that are encoded in place and handed over together. Not thread-safe.</summary>
    protected sealed class Batch
    {
        private const MessageFlags Flags = MessageFlags.Copy | MessageFlags.Block;
        private const int KeySize = sizeof(long);

        private readonly NativeProducer _producer;

        // Both arrays are pinned for good, so that native code can read them. The key of every message
        // is stored in front of its value.
        private readonly Message[] _messages;
        private readonly byte[] _data;
        private readonly int _slotSize;
        private int _count;

        /// <param name="producer">Sends the messages.</param>
        /// <param name="capacity">
        ///     Messages that are handed over together. Without linger.ms every batch wakes the client's
        ///     sender, so a busy writer needs large ones.
        /// </param>
        /// <param name="maxValueSize">Longest value that fits.</param>
        public Batch(NativeProducer producer, int capacity, int maxValueSize)
        {
            _producer = producer;
            _slotSize = KeySize + maxValueSize;
            _messages = GC.AllocateArray<Message>(capacity, pinned: true);
            _data = GC.AllocateUninitializedArray<byte>(capacity * _slotSize, pinned: true);
            var data = (byte*)Marshal.UnsafeAddrOfPinnedArrayElement(_data, 0);
            for (var i = 0; i < _messages.Length; i++)
            {
                _messages[i].Key = data + i * _slotSize;
                _messages[i].KeyLength = KeySize;
                _messages[i].Payload = data + i * _slotSize + KeySize;
            }
        }

        public bool IsFull => _count == _messages.Length;

        /// <summary>Where the value of the next message has to be written before <see cref="Add" />.</summary>
        public Span<byte> NextValue => ValueOf(_count);

        /// <summary>
        ///     Adds a message whose value is written later, before the next <see cref="Flush" />, with
        ///     <see cref="ValueOf" /> and <see cref="Resize" />. The batch must not be full.
        /// </summary>
        /// <returns>The position of the message.</returns>
        public int Reserve(long key, nint opaque)
        {
            BinaryPrimitives.WriteInt64BigEndian(_data.AsSpan(_count * _slotSize, KeySize), key);
            _messages[_count].Opaque = opaque;
            return _count++;
        }

        public Span<byte> ValueOf(int position) => _data.AsSpan(position * _slotSize + KeySize, _slotSize - KeySize);

        public void Resize(int position, int valueSize) => _messages[position].PayloadLength = (nuint)valueSize;

        /// <param name="key">Decides the partition.</param>
        /// <param name="valueSize">Bytes that were written to <see cref="NextValue" />.</param>
        /// <param name="opaque">Comes back in the delivery report.</param>
        /// <param name="activity">Sent along if it is sampled.</param>
        public void Add(long key, int valueSize, nint opaque, Activity? activity)
        {
            var position = Reserve(key, opaque);
            Resize(position, valueSize);

            if (activity is { Recorded: true })
            {
                _count--; // earlier messages go first
                Flush();
                ProduceTraced(in _messages[position], activity);
            }
            else if (IsFull)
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
            if (ProduceBatch(_producer._topic, UnassignedPartition, Flags, messages, count) == count) return;

            foreach (ref readonly var message in _messages.AsSpan(0, count))
                if (message.Error != ErrorCode.NoError)
                    _producer.OnRefused(in message, message.Error);
        }

        /// <summary>Batches cannot carry headers, so the few sampled messages are sent one by one.</summary>
        private void ProduceTraced(in Message message, Activity activity)
        {
            var headers = new Headers();
            KafkaTracing.Inject(activity, headers);

            var arguments = stackalloc ProduceArgument[5 + headers.Count];
            var count = 0;
            arguments[count++] = ProduceArgument.Topic(_producer._topic);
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

                var error = Produce(_producer._client, arguments, (nuint)count);
                if (error == 0) return;

                _producer.OnRefused(in message, GetErrorCode(error));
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

internal static partial class NativeProducerLogExtensions
{
    [LoggerMessage(EventId = 120, Level = LogLevel.Warning, Message = "Kafka producer: {Reason}")]
    public static partial void LogProducerError(this ILogger logger, string? reason);

    [LoggerMessage(EventId = 121, Message = "Kafka producer: {Message}")]
    public static partial void LogProducerMessage(this ILogger logger, LogLevel level, string? message);
}
