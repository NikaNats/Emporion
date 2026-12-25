using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FalconFX.MatchingEngine;

/// <summary>
///     Remembers orders that have left the book. Orders are collected in generations of a fixed
///     size and the previous generation is kept as well, so at least one and at most two windows of
///     orders are known. Nothing is removed one by one, which would cost several cache misses per
///     trade.
/// </summary>
/// <remarks>
///     What is known depends only on the sequence of <see cref="Add" /> calls, also across a
///     snapshot. Replaying the order log relies on that.
/// </remarks>
internal sealed class CompletedOrders
{
    private readonly record struct OrderKey(long OrderId, long AccountId);

    private sealed class Generation(int window, int capacity)
    {
        /// <summary>The orders in the sequence they finished.</summary>
        public readonly OrderKey[] Orders = new OrderKey[window];

        /// <summary>
        ///     Open-addressed index of <see cref="Orders" />. The low bits of an entry are the
        ///     position + 1 (0 = empty) and the rest are hash bits, so most look-ups end here. Four
        ///     bytes per entry keep the whole index in the CPU's own cache.
        /// </summary>
        public readonly uint[] Index = new uint[capacity];

        public int Count;

        public void Clear()
        {
            Array.Clear(Index);
            Count = 0;
        }
    }

    private readonly int _window;
    private readonly int _indexMask;
    private readonly uint _positionMask;
    private Generation _current;
    private Generation _previous;
    private OrderKey[] _captured = [];
    private int _capturedCount;

    public CompletedOrders(int window)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(window);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(window, 1 << 24);

        _window = window;
        var capacity = (int)BitOperations.RoundUpToPowerOf2((uint)(window * 8L / 5 + 1));
        _indexMask = capacity - 1;
        _positionMask = BitOperations.RoundUpToPowerOf2((uint)window + 1) - 1;
        _current = new Generation(window, capacity);
        _previous = new Generation(window, capacity);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Contains(long orderId, long accountId)
    {
        var hash = PrimitiveOrderMap.Hash(orderId, accountId);
        var key = new OrderKey(orderId, accountId);
        return Contains(_current, hash, in key) || Contains(_previous, hash, in key);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool Contains(Generation generation, int hash, in OrderKey key)
    {
        ref var entries = ref MemoryMarshal.GetArrayDataReference(generation.Index);
        for (var i = hash & _indexMask;; i = (i + 1) & _indexMask)
        {
            var entry = Unsafe.Add(ref entries, i);
            if (entry == 0) return false;
            if (((entry ^ (uint)hash) & ~_positionMask) == 0 &&
                generation.Orders[(int)(entry & _positionMask) - 1] == key)
                return true;
        }
    }

    /// <summary>The order must not be known yet.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(long orderId, long accountId)
    {
        if (_window == 0) return;

        var current = _current;
        if (current.Count == _window) current = StartGeneration();

        var hash = PrimitiveOrderMap.Hash(orderId, accountId);
        ref var entries = ref MemoryMarshal.GetArrayDataReference(current.Index);
        var i = hash & _indexMask;
        while (Unsafe.Add(ref entries, i) != 0) i = (i + 1) & _indexMask;

        current.Orders[current.Count] = new OrderKey(orderId, accountId);
        Unsafe.Add(ref entries, i) = ((uint)hash & ~_positionMask) | (uint)++current.Count;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private Generation StartGeneration()
    {
        (_previous, _current) = (_current, _previous);
        _current.Clear();
        return _current;
    }

    /// <summary>Copies the known orders, oldest first, for <see cref="WriteCaptured" />.</summary>
    public void Capture()
    {
        _capturedCount = _previous.Count + _current.Count;
        if (_captured.Length < _capturedCount) _captured = new OrderKey[2 * _window];
        _previous.Orders.AsSpan(0, _previous.Count).CopyTo(_captured);
        _current.Orders.AsSpan(0, _current.Count).CopyTo(_captured.AsSpan(_previous.Count));
    }

    /// <summary>Writes the last capture. Safe on another thread until the next one.</summary>
    public void WriteCaptured(BinaryWriter writer)
    {
        writer.Write(_capturedCount);
        writer.Write(MemoryMarshal.AsBytes(_captured.AsSpan(0, _capturedCount)));
    }

    public void Clear()
    {
        _current.Clear();
        _previous.Clear();
    }
}
