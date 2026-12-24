namespace FalconFX.Protos;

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
