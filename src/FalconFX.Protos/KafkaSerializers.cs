using System.Buffers.Binary;
using Confluent.Kafka;
using Google.Protobuf;

namespace FalconFX.Protos;

/// <summary>
///     Serializes into arrays that are reused per thread. This is safe with Confluent.Kafka because
///     Produce and ProduceAsync copy the bytes into librdkafka's queue (MSG_F_COPY) before they return.
/// </summary>
public sealed class ReusingProtobufSerializer<T> : ISerializer<T> where T : class, IMessage<T>
{
    /// <summary>The client sends the whole array, so there is one array per message size.</summary>
    private const int MaxCachedSize = 256;

    [ThreadStatic] private static byte[]?[]? _buffersBySize;

    public static readonly ReusingProtobufSerializer<T> Instance = new();

    public byte[] Serialize(T data, SerializationContext context)
    {
        ArgumentNullException.ThrowIfNull(data);

        var size = data.CalculateSize();
        byte[] buffer;
        if (size < MaxCachedSize)
            buffer = (_buffersBySize ??= new byte[MaxCachedSize][])[size] ??= new byte[size];
        else
            buffer = GC.AllocateUninitializedArray<byte>(size);

        data.WriteTo(buffer.AsSpan());
        return buffer;
    }
}

/// <summary>Big-endian Int64 keys, byte-compatible with <c>Serializers.Int64</c>, without its array per message.</summary>
public sealed class ReusingInt64Serializer : ISerializer<long>
{
    [ThreadStatic] private static byte[]? _buffer;

    public static readonly ReusingInt64Serializer Instance = new();

    public byte[] Serialize(long data, SerializationContext context)
    {
        var buffer = _buffer ??= new byte[sizeof(long)];
        BinaryPrimitives.WriteInt64BigEndian(buffer, data);
        return buffer;
    }
}

/// <summary>Reads orders straight from the native message buffer. One instance per consumer.</summary>
public sealed class OrderMessageDeserializer(SymbolCache symbols) : IDeserializer<OrderMessage>
{
    public OrderMessage Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
        => isNull ? new OrderMessage { Symbol = "", IsMalformed = true } : OrderMessage.Decode(data, symbols);
}

/// <summary>Reads trades straight from the native message buffer. One instance per consumer.</summary>
public sealed class TradeMessageDeserializer(SymbolCache symbols) : IDeserializer<TradeMessage>
{
    public TradeMessage Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
        => isNull ? new TradeMessage { Symbol = "", IsMalformed = true } : TradeMessage.Decode(data, symbols);
}
