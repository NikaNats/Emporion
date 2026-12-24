using System.Text;
using System.Text.Unicode;

namespace FalconFX.Protos;

/// <summary>
///     Turns UTF-8 symbol bytes into a shared string, so decoding a message does not allocate for a
///     symbol that was seen before. Not thread-safe: every consumer thread owns one.
/// </summary>
public sealed class SymbolCache
{
    /// <summary>Bounds the linear search and stops hostile input from growing the cache.</summary>
    private const int MaxEntries = 64;

    private readonly List<(byte[] Utf8, string Symbol)> _entries = [];

    public SymbolCache(params ReadOnlySpan<string> knownSymbols)
    {
        foreach (var symbol in knownSymbols) _entries.Add((Encoding.UTF8.GetBytes(symbol), symbol));
    }

    /// <summary>Returns null when the bytes are not valid UTF-8.</summary>
    public string? Get(ReadOnlySpan<byte> utf8)
    {
        if (utf8.IsEmpty) return "";

        foreach (var (known, symbol) in _entries)
            if (utf8.SequenceEqual(known))
                return symbol;

        if (!Utf8.IsValid(utf8)) return null;

        var added = Encoding.UTF8.GetString(utf8);
        if (_entries.Count < MaxEntries) _entries.Add((utf8.ToArray(), added));
        return added;
    }
}
