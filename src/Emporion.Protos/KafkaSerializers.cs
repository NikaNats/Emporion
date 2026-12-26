using Confluent.Kafka;

namespace Emporion.Protos;

/// <summary>Reads orders straight from the native message buffer. One instance per consumer.</summary>
public sealed class OrderMessageDeserializer(SymbolCache symbols) : IDeserializer<OrderMessage>
{
    public OrderMessage Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
        => isNull ? new OrderMessage { Symbol = "", IsMalformed = true } : OrderMessage.Decode(data, symbols);
}

/// <summary>
///     Reads trades straight from the native message buffer. One instance per consumer: it always returns
///     the same entry, which is valid until the next message is read.
/// </summary>
public sealed class TradeLogEntryDeserializer(SymbolCache symbols) : IDeserializer<TradeLogEntry>
{
    private readonly TradeLogEntry _entry = new();

    public TradeLogEntry Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull) _entry.Clear();
        else _entry.Decode(data, symbols);
        return _entry;
    }
}
