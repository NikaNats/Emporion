namespace Emporion.Protos;

/// <summary>
///     The items of one Kafka message, oldest first. A message holds them as a protobuf message with a
///     single repeated field; messages of earlier versions hold one item directly, and both can be read.
///     An instance is reused for every message that its consumer reads.
/// </summary>
public abstract class LogEntry<T>
{
    // Not a field of the items themselves, so the first byte tells the two kinds of messages apart.
    private const uint ItemsTag = (15 << 3) | WireReader.LengthDelimited;
    private const int OneByteLength = 0x80; // shorter items have their length in one byte

    private readonly int _maxItems;
    private T[] _items = new T[64];
    private int _count;

    private protected LogEntry(int maxItems) => _maxItems = maxItems;

    /// <summary>What an item needs in a message besides its own bytes, at most.</summary>
    private protected const int MaxFrameSize = 3;

    /// <summary>Empty if the message is malformed, otherwise never.</summary>
    private protected ReadOnlySpan<T> Items => _items.AsSpan(0, _count);

    private protected abstract bool TryDecode(ReadOnlySpan<byte> data, SymbolCache symbols, out T item);

    /// <summary>
    ///     Completes an item so that items can simply follow each other. Its bytes must start at
    ///     <c>target[2]</c>, with room for one more after them.
    /// </summary>
    /// <returns>Number of bytes used.</returns>
    private protected static int Frame(Span<byte> target, int size)
    {
        target[0] = (byte)ItemsTag;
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

        if (data[0] != ItemsTag)
        {
            if (TryDecode(data, symbols, out _items[0])) _count = 1;
            return;
        }

        var count = 0;
        var reader = new WireReader(data);
        while (reader.TryReadTag(out var tag))
        {
            if (tag != ItemsTag)
            {
                reader.Skip(tag);
                continue;
            }

            if (count == _maxItems) return;
            if (count == _items.Length) Array.Resize(ref _items, count * 2);
            if (!TryDecode(reader.ReadBytes(), symbols, out _items[count])) return;
            count++;
        }

        if (!reader.Malformed) _count = count;
    }

    public void Clear() => _count = 0;
}

/// <summary>The trades of one message of the trade log, see <see cref="TradeBatch" />.</summary>
public sealed class TradeLogEntry() : LogEntry<TradeMessage>(int.MaxValue)
{
    /// <inheritdoc cref="LogEntry{T}.Items" />
    public ReadOnlySpan<TradeMessage> Trades => Items;

    /// <summary>Upper bound of <see cref="Append" />'s output for a symbol of this many UTF-8 bytes.</summary>
    public static int MaxAppendedSize(int symbolLength) => MaxFrameSize + TradeMessage.MaxEncodedSize(symbolLength);

    /// <summary>Writes a trade the way a <see cref="TradeBatch" /> holds it.</summary>
    /// <param name="target">At least <see cref="MaxAppendedSize" /> bytes.</param>
    /// <returns>Number of bytes written.</returns>
    public static int Append(Span<byte> target, in TradeMessage trade, ReadOnlySpan<byte> symbolUtf8)
        => Frame(target, trade.Encode(target[2..], symbolUtf8));

    private protected override bool TryDecode(ReadOnlySpan<byte> data, SymbolCache symbols, out TradeMessage item)
    {
        item = TradeMessage.Decode(data, symbols);
        return !item.IsMalformed;
    }
}

/// <summary>The orders of one message of the order log, see <see cref="OrderBatch" />.</summary>
public sealed class OrderLogEntry() : LogEntry<OrderMessage>(MaxOrders)
{
    /// <summary>A message with more is treated as malformed: its trades might not get IDs of their own.</summary>
    public const int MaxOrders = 128;

    /// <inheritdoc cref="LogEntry{T}.Items" />
    public ReadOnlySpan<OrderMessage> Orders => Items;

    /// <summary>Upper bound of <see cref="Append" />'s output for a symbol of this many UTF-8 bytes.</summary>
    public static int MaxAppendedSize(int symbolLength) => MaxFrameSize + OrderMessage.MaxEncodedSize(symbolLength);

    /// <summary>Writes an order the way an <see cref="OrderBatch" /> holds it.</summary>
    /// <param name="target">At least <see cref="MaxAppendedSize" /> bytes.</param>
    /// <param name="order">Its symbol and correlation ID are not read.</param>
    /// <param name="correlationId">Correlation ID to send.</param>
    /// <param name="symbolUtf8">Symbol to send.</param>
    /// <returns>Number of bytes written.</returns>
    public static int Append(
        Span<byte> target, SubmitOrderRequest order, long correlationId, ReadOnlySpan<byte> symbolUtf8)
        => Frame(target, OrderMessage.Encode(order, correlationId, symbolUtf8, target[2..]));

    private protected override bool TryDecode(ReadOnlySpan<byte> data, SymbolCache symbols, out OrderMessage item)
    {
        item = OrderMessage.Decode(data, symbols);
        return !item.IsMalformed;
    }
}
