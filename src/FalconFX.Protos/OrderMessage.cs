namespace FalconFX.Protos;

/// <summary>Value-type form of <see cref="SubmitOrderRequest" /> as read from the order log.</summary>
public struct OrderMessage
{
    public long Id;
    public long Price;
    public long Quantity;
    public long AccountId;
    public long CorrelationId;
    public string Symbol;
    public int Side;
    public OrderAction Action;
    public OrderType OrderType;

    /// <summary>The bytes are not a valid message; every other field is meaningless.</summary>
    public bool IsMalformed;

    public static OrderMessage Decode(ReadOnlySpan<byte> data, SymbolCache symbols)
    {
        ArgumentNullException.ThrowIfNull(symbols);

        var message = new OrderMessage { Symbol = "" };
        var reader = new WireReader(data);
        while (reader.TryReadTag(out var tag))
            switch (tag)
            {
                case (1 << 3) | WireReader.Varint: message.Id = (long)reader.ReadVarint(); break;
                case (2 << 3) | WireReader.Varint: message.Side = (int)reader.ReadVarint(); break;
                case (3 << 3) | WireReader.Varint: message.Price = (long)reader.ReadVarint(); break;
                case (4 << 3) | WireReader.Varint: message.Quantity = (long)reader.ReadVarint(); break;
                case (5 << 3) | WireReader.LengthDelimited: message.Symbol = reader.ReadSymbol(symbols); break;
                case (6 << 3) | WireReader.Varint: message.AccountId = (long)reader.ReadVarint(); break;
                case (7 << 3) | WireReader.Varint: message.Action = (OrderAction)(int)reader.ReadVarint(); break;
                case (8 << 3) | WireReader.Varint: message.OrderType = (OrderType)(int)reader.ReadVarint(); break;
                case (9 << 3) | WireReader.Fixed64: message.CorrelationId = (long)reader.ReadFixed64(); break;
                default: reader.Skip(tag); break;
            }

        message.IsMalformed = reader.Malformed;
        return message;
    }
}
