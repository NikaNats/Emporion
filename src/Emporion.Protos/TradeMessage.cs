namespace Emporion.Protos;

/// <summary>Value-type form of <see cref="TradeExecuted" /> as read from the trade log.</summary>
public struct TradeMessage
{
    public long Id;
    public long LogId;
    public long MakerOrderId;
    public long TakerOrderId;
    public long MakerAccountId;
    public long TakerAccountId;
    public long Price;
    public long Quantity;
    public long Timestamp;
    public string Symbol;

    /// <summary>The bytes are not a valid message; every other field is meaningless.</summary>
    public bool IsMalformed;

    /// <summary>Upper bound of <see cref="Encode" />'s output for a symbol of this many UTF-8 bytes.</summary>
    public static int MaxEncodedSize(int symbolLength) => 8 * (1 + 10) + (1 + 5 + symbolLength) + (1 + sizeof(long));

    /// <summary>
    ///     Writes the same bytes as the generated <see cref="TradeExecuted" /> without its size
    ///     calculation, text encoding and message object.
    /// </summary>
    /// <param name="target">At least <see cref="MaxEncodedSize" /> bytes.</param>
    /// <param name="symbolUtf8"><see cref="Symbol" /> in UTF-8; the field itself is not read.</param>
    /// <returns>Number of bytes written.</returns>
    public readonly int Encode(Span<byte> target, ReadOnlySpan<byte> symbolUtf8)
    {
        var writer = new WireWriter(target);
        writer.WriteInt64(1, Id);
        writer.WriteInt64(2, MakerOrderId);
        writer.WriteInt64(3, TakerOrderId);
        writer.WriteInt64(4, Price);
        writer.WriteInt64(5, Quantity);
        writer.WriteInt64(6, Timestamp);
        writer.WriteBytes(7, symbolUtf8);
        writer.WriteFixed64(8, LogId);
        writer.WriteInt64(9, MakerAccountId);
        writer.WriteInt64(10, TakerAccountId);
        return writer.Length;
    }

    public static TradeMessage Decode(ReadOnlySpan<byte> data, SymbolCache symbols)
    {
        ArgumentNullException.ThrowIfNull(symbols);

        var message = new TradeMessage { Symbol = "" };
        var reader = new WireReader(data);
        while (reader.TryReadTag(out var tag))
            switch (tag)
            {
                case (1 << 3) | WireReader.Varint: message.Id = (long)reader.ReadVarint(); break;
                case (2 << 3) | WireReader.Varint: message.MakerOrderId = (long)reader.ReadVarint(); break;
                case (3 << 3) | WireReader.Varint: message.TakerOrderId = (long)reader.ReadVarint(); break;
                case (4 << 3) | WireReader.Varint: message.Price = (long)reader.ReadVarint(); break;
                case (5 << 3) | WireReader.Varint: message.Quantity = (long)reader.ReadVarint(); break;
                case (6 << 3) | WireReader.Varint: message.Timestamp = (long)reader.ReadVarint(); break;
                case (7 << 3) | WireReader.LengthDelimited: message.Symbol = reader.ReadSymbol(symbols); break;
                case (8 << 3) | WireReader.Fixed64: message.LogId = (long)reader.ReadFixed64(); break;
                case (9 << 3) | WireReader.Varint: message.MakerAccountId = (long)reader.ReadVarint(); break;
                case (10 << 3) | WireReader.Varint: message.TakerAccountId = (long)reader.ReadVarint(); break;
                default: reader.Skip(tag); break;
            }

        message.IsMalformed = reader.Malformed;
        return message;
    }
}
