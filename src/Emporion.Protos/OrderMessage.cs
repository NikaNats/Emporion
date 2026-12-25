namespace Emporion.Protos;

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

    /// <summary>Upper bound of <see cref="Encode" />'s output for a symbol of this many UTF-8 bytes.</summary>
    public static int MaxEncodedSize(int symbolLength) => 7 * (1 + 10) + (1 + 5 + symbolLength) + (1 + sizeof(long));

    /// <summary>
    ///     Writes the same bytes as the generated <see cref="SubmitOrderRequest" /> without its size
    ///     calculation and text encoding.
    /// </summary>
    /// <param name="order">Its symbol and correlation ID are not read.</param>
    /// <param name="correlationId">Correlation ID to send.</param>
    /// <param name="symbolUtf8">Symbol to send.</param>
    /// <param name="target">At least <see cref="MaxEncodedSize" /> bytes.</param>
    /// <returns>Number of bytes written.</returns>
    public static int Encode(
        SubmitOrderRequest order, long correlationId, ReadOnlySpan<byte> symbolUtf8, Span<byte> target)
    {
        ArgumentNullException.ThrowIfNull(order);

        var writer = new WireWriter(target);
        writer.WriteInt64(1, order.Id);
        writer.WriteInt64(2, order.Side);
        writer.WriteInt64(3, order.Price);
        writer.WriteInt64(4, order.Quantity);
        writer.WriteBytes(5, symbolUtf8);
        writer.WriteInt64(6, order.AccountId);
        writer.WriteInt64(7, (int)order.Action);
        writer.WriteInt64(8, (int)order.OrderType);
        writer.WriteFixed64(9, correlationId);
        return writer.Length;
    }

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
