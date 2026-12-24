using System.Buffers.Binary;

namespace FalconFX.Protos;

/// <summary>
///     Minimal protobuf reader for flat messages. The generated parser allocates a message object
///     and a string per call; this one works on the consumer's native buffer and allocates nothing.
/// </summary>
internal ref struct WireReader(ReadOnlySpan<byte> data)
{
    public const int Varint = 0;
    public const int Fixed64 = 1;
    public const int LengthDelimited = 2;
    private const int Fixed32 = 5;

    private ReadOnlySpan<byte> _rest = data;

    /// <summary>True when a field could not be read; the message must then be discarded.</summary>
    public bool Malformed { get; private set; }

    /// <summary>Returns false at the end of the message or when it is malformed.</summary>
    public bool TryReadTag(out uint tag)
    {
        tag = 0;
        if (_rest.IsEmpty || Malformed) return false;

        var value = ReadVarint();
        if (value > uint.MaxValue || value >> 3 == 0) Malformed = true;
        tag = (uint)value;
        return !Malformed;
    }

    public ulong ReadVarint()
    {
        ulong result = 0;
        for (var i = 0; i < 10 && i < _rest.Length; i++)
        {
            var b = _rest[i];
            result |= (ulong)(b & 0x7F) << (i * 7);
            if (b >= 0x80) continue;

            _rest = _rest[(i + 1)..];
            return result;
        }

        Malformed = true;
        return 0;
    }

    public ulong ReadFixed64()
        => BinaryPrimitives.TryReadUInt64LittleEndian(Take(sizeof(ulong)), out var value) ? value : 0;

    public ReadOnlySpan<byte> ReadBytes() => Take(ReadVarint());

    public string ReadSymbol(SymbolCache symbols)
    {
        if (symbols.Get(ReadBytes()) is { } symbol) return symbol;

        Malformed = true;
        return "";
    }

    /// <summary>Skips an unknown field, so messages from newer producers stay readable.</summary>
    public void Skip(uint tag)
    {
        switch (tag & 7)
        {
            case Varint: ReadVarint(); break;
            case Fixed64: Take(sizeof(ulong)); break;
            case LengthDelimited: ReadBytes(); break;
            case Fixed32: Take(sizeof(uint)); break;
            default: Malformed = true; break; // groups are not used by proto3
        }
    }

    private ReadOnlySpan<byte> Take(ulong length)
    {
        if (Malformed || length > (ulong)_rest.Length)
        {
            Malformed = true;
            return default;
        }

        var taken = _rest[..(int)length];
        _rest = _rest[(int)length..];
        return taken;
    }
}
