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
/// <remarks>
///     The table starts small and doubles when it fills up. Entries are spread at random over the
///     whole table, so with one for the largest possible book nearly every look-up in a normal book
///     would wait for main memory. All sizes are allocated up front, and growing moves a few entries
///     with every new one, so it never causes a pause.
/// </remarks>
public sealed class PrimitiveOrderMap
{
    private struct Slot
    {
        public long Key;
        public long Account;
        public int Value;
    }

    private const int InitialCapacity = 1024;

    /// <summary>Marks an entry of the previous table that was moved or removed. Its probe chain stays intact.</summary>
    private const int Gone = -1;

    /// <summary>
    ///     More than two are needed to finish moving before the new table is full as well. Eight are
    ///     three cache lines in sequence.
    /// </summary>
    private const int SlotsMovedPerInsert = 8;

    /// <summary>A table of n slots, a power of two, occupies the slots n to 2n - 1.</summary>
    private readonly Slot[] _slots;

    private readonly int _maxCapacity;
    private int _capacity;
    private int _growAt;
    private int _count;

    /// <summary>While growing, the slots of the previous table that are still to be moved.</summary>
    private int _moveNext;

    private int _moveEnd;

    public PrimitiveOrderMap(int maxActiveOrders)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxActiveOrders, 0);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxActiveOrders, 1 << 28);

        // Keep the load factor at or below 62.5% for short probe chains.
        _maxCapacity = (int)BitOperations.RoundUpToPowerOf2((uint)(maxActiveOrders * 8L / 5 + 1));
        _slots = new Slot[2 * _maxCapacity];
        UseCapacity(Math.Min(InitialCapacity, _maxCapacity));
    }

    private bool IsGrowing => _moveNext != _moveEnd;

    private void UseCapacity(int capacity)
    {
        _capacity = capacity;
        _growAt = capacity == _maxCapacity ? int.MaxValue : (int)(capacity * 5L / 8);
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

    /// <param name="index">The capacity of the table plus the position in it.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ref Slot SlotAt(int index) => ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_slots), index);

    /// <summary>Returns the slot of the key, or the empty slot where it would be stored.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ref Slot Find(int capacity, int hash, long key, long account, out int index)
    {
        var mask = capacity - 1;
        index = hash & mask;
        while (true)
        {
            ref var slot = ref SlotAt(capacity + index);
            if (slot.Value == 0 || (slot.Key == key && slot.Account == account && slot.Value != Gone)) return ref slot;

            index = (index + 1) & mask;
        }
    }

    /// <summary>The slot of a key that was not moved to the current table yet, or an empty one.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private ref Slot FindUnmoved(int hash, long key, long account)
        => ref Find(_capacity / 2, hash, key, account, out _);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool ContainsKey(long key, long account = 0) => ContainsKey(Hash(key, account), key, account);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool ContainsKey(int hash, long key, long account)
        => Find(_capacity, hash, key, account, out _).Value != 0 ||
           (IsGrowing && FindUnmoved(hash, key, account).Value != 0);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryGetValue(long key, long account, out int value)
    {
        var hash = Hash(key, account);
        value = Find(_capacity, hash, key, account, out _).Value - 1;
        if (value < 0 && IsGrowing) value = FindUnmoved(hash, key, account).Value - 1;
        return value >= 0;
    }

    public void Set(long key, int value, long account = 0)
    {
        var hash = Hash(key, account);
        if (IsGrowing) RemoveUnmoved(hash, key, account, out _); // it is added again to the current table

        ref var slot = ref Find(_capacity, hash, key, account, out _);
        if (slot.Value == 0) Add(hash, key, account, value);
        else slot.Value = value + 1;
    }

    /// <summary>The key must not be in the map.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Add(int hash, long key, long account, int value)
    {
        if (IsGrowing) MoveSome();
        else if (_count >= _growAt) BeginGrowth();

        Insert(hash, key, account, value + 1);
        _count++;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Insert(int hash, long key, long account, int slotValue)
    {
        var capacity = _capacity;
        var mask = capacity - 1;
        var index = hash & mask;
        while (SlotAt(capacity + index).Value != 0) index = (index + 1) & mask;

        ref var slot = ref SlotAt(capacity + index);
        slot.Key = key;
        slot.Account = account;
        slot.Value = slotValue;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void BeginGrowth()
    {
        _moveNext = _capacity;
        _moveEnd = 2 * _capacity;
        UseCapacity(2 * _capacity);
        MoveSome();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void MoveSome()
    {
        var end = Math.Min(_moveNext + SlotsMovedPerInsert, _moveEnd);
        for (; _moveNext < end; _moveNext++)
        {
            ref var slot = ref SlotAt(_moveNext);
            if (slot.Value <= 0) continue;

            Insert(Hash(slot.Key, slot.Account), slot.Key, slot.Account, slot.Value);
            slot.Value = Gone;
        }
    }

    public bool Remove(long key, out int value) => Remove(key, 0, out value);

    public bool Remove(long key, long account, out int value) => Remove(Hash(key, account), key, account, out value);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool Remove(int hash, long key, long account, out int value)
    {
        value = Find(_capacity, hash, key, account, out var index).Value - 1;
        if (value < 0) return IsGrowing && RemoveUnmoved(hash, key, account, out value);

        _count--;
        ShiftBackward(index);
        return true;
    }

    private bool RemoveUnmoved(int hash, long key, long account, out int value)
    {
        ref var slot = ref FindUnmoved(hash, key, account);
        value = slot.Value - 1;
        if (value < 0) return false;

        slot.Value = Gone;
        _count--;
        return true;
    }

    private void ShiftBackward(int hole)
    {
        var capacity = _capacity;
        var mask = capacity - 1;
        var current = (hole + 1) & mask;
        while (true)
        {
            ref var slot = ref SlotAt(capacity + current);
            if (slot.Value == 0) break;

            var natural = Hash(slot.Key, slot.Account) & mask;
            if (((hole - natural) & mask) < ((current - natural) & mask))
            {
                SlotAt(capacity + hole) = slot;
                hole = current;
            }

            current = (current + 1) & mask;
        }

        SlotAt(capacity + hole).Value = 0;
    }

    public void Clear()
    {
        // Larger tables were never written.
        Array.Clear(_slots, 0, 2 * _capacity);
        _moveNext = _moveEnd = 0;
        _count = 0;
        UseCapacity(Math.Min(InitialCapacity, _maxCapacity));
    }
}
