namespace Emporion.Protos;

/// <summary>
///     The trades of one message of the trade log. The engine writes a <see cref="TradeBatch" /> into
///     every message; messages of earlier versions hold a single <see cref="TradeExecuted" />, and both
///     can be read. An instance is reused for every message that its consumer reads.
/// </summary>
public sealed class TradeLogEntry
{
    // Not a field of TradeExecuted, so the first byte tells the two kinds of messages apart.
    private const uint TradesTag = (15 << 3) | WireReader.LengthDelimited;
    private const int OneByteLength = 0x80; // shorter trades have their length in one byte

    private TradeMessage[] _trades = new TradeMessage[64];
    private int _count;

    /// <summary>Oldest first. Empty if the message is malformed, otherwise never.</summary>
    public ReadOnlySpan<TradeMessage> Trades => _trades.AsSpan(0, _count);

    /// <summary>Upper bound of <see cref="Append" />'s output for a symbol of this many UTF-8 bytes.</summary>
    public static int MaxAppendedSize(int symbolLength) => 3 + TradeMessage.MaxEncodedSize(symbolLength);

    /// <summary>Writes a trade the way a <see cref="TradeBatch" /> holds it, so trades can simply follow each other.</summary>
    /// <param name="target">At least <see cref="MaxAppendedSize" /> bytes.</param>
    /// <returns>Number of bytes written.</returns>
    public static int Append(Span<byte> target, in TradeMessage trade, ReadOnlySpan<byte> symbolUtf8)
    {
        target[0] = (byte)TradesTag;
        var size = trade.Encode(target[2..], symbolUtf8);
        if (size < OneByteLength)
        {
            target[1] = (byte)size;
            return size + 2;
        }

        // Rare: only with a long symbol or huge numbers.
        target.Slice(2, size).CopyTo(target[3..]);
        target[1] = (byte)(size | OneByteLength);
        target[2] = (byte)(size >> 7);
        return size + 3;
    }

    /// <summary>Replaces the content. Of a message that is damaged anywhere nothing is kept.</summary>
    public void Decode(ReadOnlySpan<byte> data, SymbolCache symbols)
    {
        _count = 0;
        if (data.IsEmpty) return;

        if (data[0] != TradesTag)
        {
            _trades[0] = TradeMessage.Decode(data, symbols);
            if (!_trades[0].IsMalformed) _count = 1;
            return;
        }

        var reader = new WireReader(data);
        while (reader.TryReadTag(out var tag))
        {
            if (tag != TradesTag)
            {
                reader.Skip(tag);
                continue;
            }

            if (_count == _trades.Length) Array.Resize(ref _trades, _count * 2);
            ref var trade = ref _trades[_count];
            trade = TradeMessage.Decode(reader.ReadBytes(), symbols);
            if (trade.IsMalformed)
            {
                _count = 0;
                return;
            }

            _count++;
        }

        if (reader.Malformed) _count = 0;
    }

    public void Clear() => _count = 0;
}
