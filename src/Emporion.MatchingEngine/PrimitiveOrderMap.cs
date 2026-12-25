using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Emporion.MatchingEngine;

/// <summary>
///     Zero-allocation, cache-friendly open-addressed map from (order ID, account ID) to an
///     int &gt;= 0. Slots hold value + 1 so that 0 means empty: a new map needs no initialisation
///     pass and untouched pages cost no physical memory. Backward-shift deletion keeps probe
///     chains tight with zero tombstones.
/// </summary>
public sealed class PrimitiveOrderMap
{
    private struct Slot
    {
        public long Key;
        public long Account;
        public int Value;
    }

    private readonly Slot[] _slots;
    private readonly int _mask;
    private int _count;

    public PrimitiveOrderMap(int maxActiveOrders)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxActiveOrders, 0);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxActiveOrders, 1 << 29);

        // Keep the load factor at or below 62.5% for short probe chains.
        var capacity = (int)BitOperations.RoundUpToPowerOf2((uint)(maxActiveOrders * 8L / 5 + 1));
        _slots = new Slot[capacity];
        _mask = capacity - 1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int Hash(long key, long account)
    {
        // SplitMix64 finalizer: uniform distribution for sequential Snowflake IDs. The account is
        // spread first so that equal order IDs of neighbouring accounts do not cluster.
        var x = (ulong)key ^ ((ulong)account * 0x9e3779b97f4a7c15UL);
        x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9UL;
        x = (x ^ (x >> 27)) * 0x94d049bb133111ebUL;
        return (int)(x ^ (x >> 31));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ref Slot SlotAt(int index) => ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_slots), index);

    /// <summary>Returns the slot of the key, or the empty slot where it would be stored.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ref Slot Find(long key, long account, out int index)
    {
        index = Hash(key, account) & _mask;
        while (true)
        {
            ref var slot = ref SlotAt(index);
            if (slot.Value == 0 || (slot.Key == key && slot.Account == account)) return ref slot;

            index = (index + 1) & _mask;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool ContainsKey(long key, long account = 0) => Find(key, account, out _).Value != 0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryGetValue(long key, long account, out int value)
    {
        value = Find(key, account, out _).Value - 1;
        return value >= 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Set(long key, int value, long account = 0)
    {
        ref var slot = ref Find(key, account, out _);
        if (slot.Value == 0)
        {
            slot.Key = key;
            slot.Account = account;
            _count++;
        }

        slot.Value = value + 1;
    }

    public bool Remove(long key, out int value) => Remove(key, 0, out value);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Remove(long key, long account, out int value)
    {
        value = Find(key, account, out var index).Value - 1;
        if (value < 0) return false;

        _count--;
        ShiftBackward(index);
        return true;
    }

    private void ShiftBackward(int hole)
    {
        var current = (hole + 1) & _mask;
        while (SlotAt(current) is { Value: not 0 } slot)
        {
            var natural = Hash(slot.Key, slot.Account) & _mask;
            if (((hole - natural) & _mask) < ((current - natural) & _mask))
            {
                SlotAt(hole) = slot;
                hole = current;
            }

            current = (current + 1) & _mask;
        }

        SlotAt(hole).Value = 0;
    }

    public void Clear()
    {
        if (_count == 0) return;
        Array.Clear(_slots);
        _count = 0;
    }
}
