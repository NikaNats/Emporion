using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Emporion.MatchingEngine;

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
        ///     Open-addressed index of <see cref="Orders" />: a byte of the hash per entry (0 = empty).
        ///     Nearly every look-up is for an unknown order and ends here, and a single byte per entry
        ///     keeps the indexes of all instruments in the CPU's own cache.
        /// </summary>
        public readonly byte[] Tags = new byte[capacity];

        /// <summary>Where the order of a tag is in <see cref="Orders" />.</summary>
        public readonly int[] Positions = new int[capacity];

        public int Count;

        public void Clear()
        {
            Array.Clear(Tags);
            Count = 0;
        }
    }

    private readonly int _window;
    private readonly int _indexMask;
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
        _current = new Generation(window, capacity);
        _previous = new Generation(window, capacity);
    }

    /// <summary>The upper bits, because the lower ones choose the position in the index.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte TagOf(int hash) => (byte)(((uint)hash >> 24) | 1);

    /// <param name="hash"><see cref="PrimitiveOrderMap.Hash" /> of the other two.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool Contains(int hash, long orderId, long accountId)
        => Contains(_current, hash, orderId, accountId) || Contains(_previous, hash, orderId, accountId);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool Contains(Generation generation, int hash, long orderId, long accountId)
    {
        ref var tags = ref MemoryMarshal.GetArrayDataReference(generation.Tags);
        var wanted = TagOf(hash);
        for (var i = hash & _indexMask;; i = (i + 1) & _indexMask)
        {
            var tag = Unsafe.Add(ref tags, i);
            if (tag == 0) return false;
            if (tag == wanted && generation.Orders[generation.Positions[i]] == new OrderKey(orderId, accountId))
                return true;
        }
    }

    /// <summary>The order must not be known yet.</summary>
    /// <param name="hash"><see cref="PrimitiveOrderMap.Hash" /> of the other two.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(int hash, long orderId, long accountId)
    {
        if (_window == 0) return;

        var current = _current;
        if (current.Count == _window) current = StartGeneration();

        ref var tags = ref MemoryMarshal.GetArrayDataReference(current.Tags);
        var i = hash & _indexMask;
        while (Unsafe.Add(ref tags, i) != 0) i = (i + 1) & _indexMask;

        Unsafe.Add(ref tags, i) = TagOf(hash);
        current.Positions[i] = current.Count;
        current.Orders[current.Count++] = new OrderKey(orderId, accountId);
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
