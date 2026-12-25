using System.Numerics;
using System.Runtime.CompilerServices;

namespace Emporion.MatchingEngine;

/// <summary>
///     Three-level 64-bit hierarchical bitset supporting up to 262,144 (64³) price levels.
///     Set/Clear/FindMin/FindMax are all strict O(1), using hardware TZCNT/LZCNT.
/// </summary>
public sealed class PriceLevelBitset
{
    public const int MaxPriceLevels = 262_144;

    private readonly ulong[] _l0;
    private readonly ulong[] _l1;
    private ulong _l2;

    public PriceLevelBitset(int priceLevels)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(priceLevels, 0);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(priceLevels, MaxPriceLevels);

        var l0Len = (priceLevels + 63) >> 6;
        var l1Len = (l0Len + 63) >> 6;
        _l0 = new ulong[l0Len];
        _l1 = new ulong[l1Len];
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Set(int index)
    {
        var l0Idx = index >> 6;
        _l0[l0Idx] |= 1UL << (index & 63);

        var l1Idx = l0Idx >> 6;
        _l1[l1Idx] |= 1UL << (l0Idx & 63);

        _l2 |= 1UL << l1Idx;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Clear(int index)
    {
        var l0Idx = index >> 6;
        if ((_l0[l0Idx] &= ~(1UL << (index & 63))) != 0)
            return;

        var l1Idx = l0Idx >> 6;
        if ((_l1[l1Idx] &= ~(1UL << (l0Idx & 63))) != 0)
            return;

        _l2 &= ~(1UL << l1Idx);
    }

    /// <summary>O(1) lowest set price index (Best Ask).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int FindMin()
    {
        if (_l2 == 0) return -1;
        var l1Idx = BitOperations.TrailingZeroCount(_l2);
        var l0Idx = (l1Idx << 6) + BitOperations.TrailingZeroCount(_l1[l1Idx]);
        return (l0Idx << 6) + BitOperations.TrailingZeroCount(_l0[l0Idx]);
    }

    /// <summary>O(1) highest set price index (Best Bid).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int FindMax()
    {
        if (_l2 == 0) return -1;
        var l1Idx = 63 - BitOperations.LeadingZeroCount(_l2);
        var l0Idx = (l1Idx << 6) + (63 - BitOperations.LeadingZeroCount(_l1[l1Idx]));
        return (l0Idx << 6) + (63 - BitOperations.LeadingZeroCount(_l0[l0Idx]));
    }

    /// <summary>Lowest set index that is at or above <paramref name="from" />, or -1.</summary>
    public int FindNext(int from)
    {
        var w = from >> 6;
        if (w >= _l0.Length) return -1;

        var word = _l0[w] & (ulong.MaxValue << (from & 63));
        while (word == 0)
        {
            if (++w == _l0.Length) return -1;
            word = _l0[w];
        }

        return (w << 6) + BitOperations.TrailingZeroCount(word);
    }

    /// <summary>Highest set index that is at or below <paramref name="from" />, or -1.</summary>
    public int FindPrevious(int from)
    {
        if (from < 0) return -1;

        var w = from >> 6;
        var word = _l0[w] & (ulong.MaxValue >> (63 - (from & 63)));
        while (word == 0)
        {
            if (--w < 0) return -1;
            word = _l0[w];
        }

        return (w << 6) + 63 - BitOperations.LeadingZeroCount(word);
    }

    public void Reset()
    {
        Array.Clear(_l0);
        Array.Clear(_l1);
        _l2 = 0;
    }
}
