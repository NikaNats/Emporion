using System.Buffers.Binary;
using System.Diagnostics;
using System.Text;
using Emporion.Protos;

namespace Emporion.TradeProcessor.Data;

/// <summary>
///     Trades in PostgreSQL's binary COPY format, ready to be sent as they are. Encoding all rows in one
///     go is much cheaper than handing every value to the driver. Reused between batches.
/// </summary>
internal sealed class TradeCopyBuffer
{
    /// <summary>Columns to name in the COPY command, in the order in which they are written here.</summary>
    public const string Columns =
        """
        "LogId", "TradeId", "MakerOrderId", "TakerOrderId", "MakerAccountId", "TakerAccountId", "Price", "Quantity", "Symbol", "Timestamp"
        """;

    private const short ColumnCount = 10;
    private const int BigintSize = sizeof(int) + sizeof(long); // length, value
    private const int RowSizeWithoutSymbol = sizeof(short) + (ColumnCount - 1) * BigintSize + sizeof(int);

    private byte[] _data;
    private int _length;

    // Neighbouring trades mostly have the same symbol, as the same string instance.
    private string _symbol = "";
    private byte[] _symbolUtf8 = [];

    public TradeCopyBuffer(int expectedRows)
    {
        _data = new byte[Header.Length + expectedRows * (RowSizeWithoutSymbol + 8) + sizeof(short)];
        Clear();
    }

    /// <summary>Signature, flags and the length of the empty header extension.</summary>
    private static ReadOnlySpan<byte> Header =>
    [
        (byte)'P', (byte)'G', (byte)'C', (byte)'O', (byte)'P', (byte)'Y', (byte)'\n', 0xFF, (byte)'\r', (byte)'\n', 0,
        0, 0, 0, 0,
        0, 0, 0, 0
    ];

    public int Rows { get; private set; }

    /// <summary>Where the next row will start.</summary>
    public int Length => _length;

    public void Clear()
    {
        Header.CopyTo(_data);
        _length = Header.Length;
        Rows = 0;
    }

    public void Add(in TradeMessage row)
    {
        if (!ReferenceEquals(row.Symbol, _symbol))
        {
            _symbolUtf8 = Encoding.UTF8.GetBytes(row.Symbol);
            _symbol = row.Symbol;
        }

        var size = RowSizeWithoutSymbol + _symbolUtf8.Length;
        if (_data.Length - _length < size + sizeof(short)) // the end marker must fit as well
            Array.Resize(ref _data, Math.Max(_data.Length * 2, _length + size + sizeof(short)));

        var target = _data.AsSpan(_length, size);
        BinaryPrimitives.WriteInt16BigEndian(target, ColumnCount);
        target = target[sizeof(short)..];
        WriteBigint(ref target, row.LogId);
        WriteBigint(ref target, row.Id);
        WriteBigint(ref target, row.MakerOrderId);
        WriteBigint(ref target, row.TakerOrderId);
        WriteBigint(ref target, row.MakerAccountId);
        WriteBigint(ref target, row.TakerAccountId);
        WriteBigint(ref target, row.Price);
        WriteBigint(ref target, row.Quantity);
        BinaryPrimitives.WriteInt32BigEndian(target, _symbolUtf8.Length);
        _symbolUtf8.CopyTo(target[sizeof(int)..]);
        target = target[(sizeof(int) + _symbolUtf8.Length)..];
        WriteBigint(ref target, row.Timestamp);
        Debug.Assert(target.IsEmpty);

        _length += size;
        Rows++;
    }

    /// <summary>Adds all rows of another buffer.</summary>
    public void Append(TradeCopyBuffer other)
        => Append(other, Header.Length, other._length - Header.Length, other.Rows);

    /// <summary>Adds some rows of another buffer, which start at <paramref name="start" />.</summary>
    public void Append(TradeCopyBuffer other, int start, int length, int rows)
    {
        if (_data.Length - _length < length + sizeof(short))
            Array.Resize(ref _data, Math.Max(_data.Length * 2, _length + length + sizeof(short)));

        other._data.AsSpan(start, length).CopyTo(_data.AsSpan(_length));
        _length += length;
        Rows += rows;
    }

    /// <summary>The whole import, end marker included. Valid until the buffer changes.</summary>
    public ReadOnlyMemory<byte> Complete()
    {
        BinaryPrimitives.WriteInt16BigEndian(_data.AsSpan(_length), -1);
        return _data.AsMemory(0, _length + sizeof(short));
    }

    private static void WriteBigint(ref Span<byte> target, long value)
    {
        BinaryPrimitives.WriteInt64BigEndian(target[sizeof(int)..], value);
        BinaryPrimitives.WriteInt32BigEndian(target, sizeof(long));
        target = target[BigintSize..];
    }
}
