using Confluent.Kafka;

namespace Emporion.Protos;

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
