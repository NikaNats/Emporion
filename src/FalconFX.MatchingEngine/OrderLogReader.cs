using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Confluent.Kafka;
using FalconFX.Protos;

namespace FalconFX.MatchingEngine;

/// <summary>One message of the order log.</summary>
internal struct LoggedOrder
{
    public int Partition;
    public long Offset;
    public OrderMessage Order;
    public Headers? Headers;
}

/// <summary>
///     Reads orders without allocating. <c>IConsumer.Consume</c> creates about 300 bytes of objects per
///     message, which at full speed is most of what the engine allocates. This class polls the same
///     librdkafka consumer through the client's own native bindings and decodes the message in
///     place. Configuration, assignment, offset storage and commits stay with the client.
/// </summary>
/// <remarks>
///     The bindings are internal to Confluent.Kafka. If a future version changes them,
///     <see cref="IsNative" /> is false and the public API is used; a test covers the current version.
/// </remarks>
internal sealed unsafe class OrderLogReader
{
    /// <summary>rd_kafka_message_t, part of librdkafka's stable public ABI.</summary>
    [StructLayout(LayoutKind.Sequential)]
    private struct NativeMessage
    {
        public ErrorCode Error;
        public nint Topic;
        public int Partition;
        public byte* Payload;
        public nuint PayloadLength;
        public byte* Key;
        public nuint KeyLength;
        public long Offset;
        public nint Private;
    }

    private delegate nint PollFunction(nint consumer, nint timeoutMs);

    private delegate void DestroyFunction(nint message);

    private delegate ErrorCode HeadersFunction(nint message, out nint headers);

    private delegate ErrorCode HeaderFunction(
        nint headers, nint index, out nint name, out nint value, out nint size);

    private readonly IConsumer<Ignore, OrderMessage> _consumer;
    private readonly SymbolCache _symbols;
    private readonly bool _readHeaders;
    private readonly nint _handle;
    private readonly PollFunction? _poll;
    private readonly DestroyFunction? _destroy;
    private readonly HeadersFunction? _headers;
    private readonly HeaderFunction? _header;

    /// <param name="consumer">Must outlive this reader and not be polled by anyone else.</param>
    /// <param name="symbols">Used by the native path only; not thread-safe.</param>
    /// <param name="readHeaders">Headers carry trace contexts; skip them when nothing is traced.</param>
    public OrderLogReader(IConsumer<Ignore, OrderMessage> consumer, SymbolCache symbols, bool readHeaders)
    {
        _consumer = consumer;
        _symbols = symbols;
        _readHeaders = readHeaders;

        const BindingFlags anyInstance = BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public;
        var library = typeof(Handle).Assembly.GetType("Confluent.Kafka.Impl.Librdkafka");
        if (consumer.Handle is not { } client ||
            typeof(Handle).GetProperty("LibrdkafkaHandle", anyInstance)?.GetValue(client)
                is not SafeHandle { IsInvalid: false } handle)
            return;

        _poll = Bind<PollFunction>(library, "consumer_poll");
        _destroy = Bind<DestroyFunction>(library, "message_destroy");
        _headers = Bind<HeadersFunction>(library, "message_headers");
        _header = Bind<HeaderFunction>(library, "header_get_all");
        IsNative = _poll is not null && _destroy is not null && _headers is not null && _header is not null;
        _handle = handle.DangerousGetHandle();
    }

    public bool IsNative { get; }

    private static T? Bind<T>(Type? library, string name) where T : Delegate
    {
        var method = library?.GetMethod(name, BindingFlags.Static | BindingFlags.NonPublic | BindingFlags.Public);
        return method is null ? null : (T?)Delegate.CreateDelegate(typeof(T), method, throwOnBindFailure: false);
    }

    /// <summary>Returns false when no order arrived in time.</summary>
    /// <exception cref="KafkaException">The client reported an error.</exception>
    [SkipLocalsInit]
    public bool TryRead(int timeoutMs, out LoggedOrder order)
    {
        if (!IsNative) return TryReadManaged(timeoutMs, out order);

        var pointer = _poll!(_handle, timeoutMs);
        if (pointer == 0)
        {
            order = default;
            return false;
        }

        try
        {
            ref readonly var message = ref *(NativeMessage*)pointer;
            var payload = new ReadOnlySpan<byte>(message.Payload, checked((int)message.PayloadLength));
            if (message.Error != ErrorCode.NoError)
                throw new KafkaException(new Error(
                    message.Error, Encoding.UTF8.GetString(payload), message.Error == ErrorCode.Local_Fatal));

            order.Partition = message.Partition;
            order.Offset = message.Offset;
            order.Order = message.Payload is null
                ? new OrderMessage { Symbol = "", IsMalformed = true }
                : OrderMessage.Decode(payload, _symbols);
            order.Headers = _readHeaders ? ReadHeaders(pointer) : null;
            return true;
        }
        finally
        {
            _destroy!(pointer);
        }
    }

    private bool TryReadManaged(int timeoutMs, out LoggedOrder order)
    {
        order = default;
        if (_consumer.Consume(timeoutMs) is not { Message: { } message } result) return false;

        order.Partition = result.Partition.Value;
        order.Offset = result.Offset.Value;
        order.Order = message.Value;
        order.Headers = message.Headers;
        return true;
    }

    private Headers? ReadHeaders(nint message)
    {
        if (_headers!(message, out var native) != ErrorCode.NoError || native == 0) return null;

        Headers? headers = null;
        for (var i = 0; _header!(native, i, out var name, out var value, out var size) == ErrorCode.NoError; i++)
        {
            if (Marshal.PtrToStringUTF8(name) is not { } key) continue;
            (headers ??= []).Add(key, new ReadOnlySpan<byte>((void*)value, (int)size).ToArray());
        }

        return headers;
    }
}
