using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Confluent.Kafka;

namespace FalconFX.ServiceDefaults;

/// <summary>One message of a topic.</summary>
internal struct LoggedMessage<T>
{
    public int Partition;
    public long Offset;
    public T Value;
    public Headers? Headers;
}

/// <summary>
///     Reads messages without allocating. <c>IConsumer.Consume</c> creates about 300 bytes of objects per
///     message. This class takes messages in batches from the same librdkafka consumer and decodes them
///     in place. Configuration, assignment, offset storage and commits stay with the client.
/// </summary>
/// <remarks>
///     The client does not publish its native handle. If a future version hides it completely,
///     <see cref="IsNative" /> is false and the public API is used; a test covers the current version.
/// </remarks>
internal sealed unsafe class KafkaLogReader<T> : IDisposable
{
    private const int BatchSize = 256;

    private readonly IConsumer<Ignore, T> _consumer;
    private readonly IDeserializer<T> _deserializer;
    private readonly bool _readHeaders;
    private readonly nint _client;
    private nint _queue;

    // Messages taken from the client that were not returned yet.
    private readonly nint[] _batch = new nint[BatchSize];
    private int _next;
    private int _count;

    /// <param name="consumer">Must outlive this reader and not be polled by anyone else.</param>
    /// <param name="deserializer">Decodes values on the native path; the public API uses the consumer's own.</param>
    /// <param name="readHeaders">Headers carry trace contexts; skip them when nothing is traced.</param>
    public KafkaLogReader(IConsumer<Ignore, T> consumer, IDeserializer<T> deserializer, bool readHeaders)
    {
        _consumer = consumer;
        _deserializer = deserializer;
        _readHeaders = readHeaders;

        const BindingFlags anyInstance = BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public;
        if (consumer.Handle is not { } client ||
            typeof(Handle).GetProperty("LibrdkafkaHandle", anyInstance)?.GetValue(client)
                is not SafeHandle { IsInvalid: false } handle)
            return;

        _client = handle.DangerousGetHandle();
        _queue = Librdkafka.GetConsumerQueue(_client);
    }

    public bool IsNative => _queue != 0;

    /// <summary>Returns false when no message arrived in time.</summary>
    /// <exception cref="KafkaException">The client reported an error.</exception>
    [SkipLocalsInit]
    public bool TryRead(int timeoutMs, out LoggedMessage<T> result)
    {
        if (!IsNative) return TryReadManaged(timeoutMs, out result);

        if (_next == _count && !TryFill(timeoutMs))
        {
            result = default;
            return false;
        }

        var pointer = (Librdkafka.Message*)_batch[_next++];
        try
        {
            ref readonly var message = ref *pointer;
            var payload = new ReadOnlySpan<byte>(message.Payload, checked((int)message.PayloadLength));
            if (message.Error != ErrorCode.NoError)
                throw new KafkaException(new Error(
                    message.Error, Encoding.UTF8.GetString(payload), message.Error == ErrorCode.Local_Fatal));

            result.Partition = message.Partition;
            result.Offset = message.Offset;
            result.Value = _deserializer.Deserialize(payload, message.Payload is null, SerializationContext.Empty);
            result.Headers = _readHeaders ? ReadHeaders(pointer) : null;
            return true;
        }
        finally
        {
            Librdkafka.DestroyMessage(pointer);
        }
    }

    private bool TryFill(int timeoutMs)
    {
        _next = 0;
        fixed (nint* batch = _batch)
        {
            _count = (int)Librdkafka.ConsumeBatch(_queue, 0, (Librdkafka.Message**)batch, BatchSize);
            if (_count > 0) return true;

            // The batch call would wait for a full batch, this one returns with the first message.
            _count = 0;
            if (timeoutMs == 0) return false;

            var message = Librdkafka.ConsumerPoll(_client, timeoutMs);
            if (message is null) return false;

            batch[_count++] = (nint)message;
            return true;
        }
    }

    private bool TryReadManaged(int timeoutMs, out LoggedMessage<T> result)
    {
        result = default;
        if (_consumer.Consume(timeoutMs) is not { Message: { } message } consumed) return false;

        result.Partition = consumed.Partition.Value;
        result.Offset = consumed.Offset.Value;
        result.Value = message.Value;
        result.Headers = message.Headers;
        return true;
    }

    private static Headers? ReadHeaders(Librdkafka.Message* message)
    {
        if (Librdkafka.GetHeaders(message, out var native) != ErrorCode.NoError || native == 0) return null;

        Headers? headers = null;
        for (nuint i = 0;
             Librdkafka.GetHeader(native, i, out var name, out var value, out var size) == ErrorCode.NoError;
             i++)
        {
            if (Marshal.PtrToStringUTF8(name) is not { } key) continue;
            (headers ??= []).Add(key, new ReadOnlySpan<byte>(value, checked((int)size)).ToArray());
        }

        return headers;
    }

    /// <summary>Must be called before the consumer is closed, which waits for all of its messages.</summary>
    public void Dispose()
    {
        while (_next < _count) Librdkafka.DestroyMessage((Librdkafka.Message*)_batch[_next++]);
        if (_queue == 0) return;

        Librdkafka.DestroyQueue(_queue);
        _queue = 0;
    }
}
