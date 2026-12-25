using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Emporion.MatchingEngine.Models;

namespace Emporion.MatchingEngine;

/// <summary>
///     Fixed-capacity node pool. Never-used slots are handed out by a bump index and returned
///     slots through an intrusive free list, so construction and <see cref="Reset" /> are O(1) and
///     pages of unused capacity are never touched (they cost address space, not physical memory).
/// </summary>
public sealed class OrderPool
{
    private const int ReturnedSentinel = int.MinValue;
    private readonly OrderNode[] _memory;
    private int _freeHead;
    private int _nextUnused;

    // Point-in-time copy for a snapshot, taken in chunks while orders keep being matched. Nodes
    // below _guardedNodes belong to it: whoever changes one calls Guard first. 0 = no copy running.
    private const int ChunkShift = 6;
    private int _guardedNodes;
    private int _nextChunk;
    private OrderNode[] _copy = [];
    private bool[] _chunkCopied = [];

    public OrderPool(int size)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(size, 0);
        _memory = new OrderNode[size];
        Reset();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int Rent()
    {
        var index = _freeHead;
        if (index == -1)
        {
            if (_nextUnused == _memory.Length) return -1;
            index = _nextUnused++;
        }
        else
        {
            _freeHead = Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_memory), index).Next;
        }

        ref var node = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_memory), index);
        node.Next = -1;
        node.Prev = -1;
        return index;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Return(int index)
    {
        Debug.Assert((uint)index < (uint)_nextUnused, "OrderPool.Return index out of bounds.");
        ref var node = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_memory), index);
        Debug.Assert(node.Prev != ReturnedSentinel, "Double-free detected in OrderPool.Return.");

        Guard(index);
        node.Prev = ReturnedSentinel;
        node.Next = _freeHead;
        _freeHead = index;
    }

    public void Reset()
    {
        _freeHead = -1;
        _nextUnused = 0;
        _guardedNodes = 0;
    }

    /// <summary>Starts a copy of the current state. The previous copy must no longer be in use.</summary>
    public void BeginCopy()
    {
        var chunks = (_nextUnused + (1 << ChunkShift) - 1) >> ChunkShift;
        if (_chunkCopied.Length < chunks)
        {
            // Sized for the whole pool once: untouched pages cost no physical memory.
            _copy = new OrderNode[_memory.Length];
            _chunkCopied = new bool[(_memory.Length + (1 << ChunkShift) - 1) >> ChunkShift];
        }

        Array.Clear(_chunkCopied, 0, chunks);
        _nextChunk = 0;
        _guardedNodes = _nextUnused;
    }

    /// <summary>Copies up to <paramref name="maxChunks" /> chunks of 64 nodes; true when all are copied.</summary>
    public bool ContinueCopy(int maxChunks)
    {
        while (_nextChunk << ChunkShift < _guardedNodes)
        {
            if (maxChunks-- == 0) return false;
            CopyChunk(_nextChunk++);
        }

        _guardedNodes = 0;
        return true;
    }

    /// <summary>
    ///     Call before changing the quantity or the successor of a resting order, so that a running
    ///     copy still gets the old state. Nodes that were free when the copy began do not matter.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Guard(int index)
    {
        if (index < _guardedNodes) CopyChunk(index >> ChunkShift);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private void CopyChunk(int chunk)
    {
        if (_chunkCopied[chunk]) return;

        _chunkCopied[chunk] = true;
        var start = chunk << ChunkShift;
        var length = Math.Min(1 << ChunkShift, _guardedNodes - start);
        _memory.AsSpan(start, length).CopyTo(_copy.AsSpan(start));
    }

    /// <summary>A node of the finished copy.</summary>
    public ref readonly OrderNode GetCopied(int index) => ref _copy[index];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ref OrderNode Get(int index)
    {
        Debug.Assert((uint)index < (uint)_memory.Length, "OrderPool.Get index out of bounds.");
        return ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_memory), index);
    }
}
