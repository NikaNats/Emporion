using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using FalconFX.MatchingEngine.Models;

namespace FalconFX.MatchingEngine;

/// <summary>
///     Bounded, lock-free queue from any number of producers to one matching thread. Envelopes are
///     written into and processed from a pre-allocated ring, so passing an order between threads
///     neither allocates nor takes a lock. A slot belongs to the producers while its sequence equals
///     the write position, and to the consumer while it is one higher.
/// </summary>
internal sealed class OrderQueue : IDisposable
{
    private struct Slot
    {
        public long Sequence;
        public OrderEnvelope Envelope;
    }

    /// <summary>Keeps the producer and consumer positions on different cache lines.</summary>
    [StructLayout(LayoutKind.Explicit, Size = 256)]
    private struct Positions
    {
        [FieldOffset(64)] public long Write;
        [FieldOffset(192)] public long Read;
    }

    /// <summary>Set in the write position by <see cref="Complete" />, which makes every later reservation fail.</summary>
    private const long CompletedFlag = 1L << 62;

    private readonly Slot[] _slots;
    private readonly int _mask;
    private readonly ManualResetEventSlim _wake = new(false);
    private Positions _positions;
    private int _parked;

    /// <param name="capacity">Rounded up to a power of two.</param>
    public OrderQueue(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(capacity, 1 << 24);

        _slots = new Slot[BitOperations.RoundUpToPowerOf2((uint)Math.Max(capacity, 2))];
        _mask = _slots.Length - 1;
        for (var i = 0; i < _slots.Length; i++) _slots[i].Sequence = i;
    }

    public bool IsCompleted => (Volatile.Read(ref _positions.Write) & CompletedFlag) != 0;

    /// <summary>Consumer only: completed, and everything that was accepted has been processed.</summary>
    public bool IsDrained
    {
        get
        {
            var write = Volatile.Read(ref _positions.Write);
            return (write & CompletedFlag) != 0 && (write & ~CompletedFlag) == _positions.Read;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private ref Slot SlotAt(long position)
        => ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_slots), (int)position & _mask);

    /// <summary>Returns false when the queue is full or completed.</summary>
    public bool TryEnqueue(in OrderEnvelope envelope)
    {
        while (true)
        {
            var position = Volatile.Read(ref _positions.Write);
            if ((position & CompletedFlag) != 0) return false;

            ref var slot = ref SlotAt(position);
            var lead = Volatile.Read(ref slot.Sequence) - position;
            if (lead < 0) return false;
            if (lead > 0 ||
                Interlocked.CompareExchange(ref _positions.Write, position + 1, position) != position)
                continue; // another producer took this position

            slot.Envelope = envelope;
            Volatile.Write(ref slot.Sequence, position + 1);

            // The fence orders "published" before "is the consumer parked?", matching TryPark.
            Interlocked.MemoryBarrier();
            if (Volatile.Read(ref _parked) != 0) _wake.Set();
            return true;
        }
    }

    /// <summary>Waits for space; throws when the queue has been completed.</summary>
    public async ValueTask EnqueueAsync(OrderEnvelope envelope, CancellationToken token)
    {
        while (!TryEnqueue(in envelope))
        {
            if (IsCompleted) throw new InvalidOperationException("The matching engine no longer accepts orders.");

            // Full means tens of thousands of queued orders, so a coarse wait cannot starve the engine.
            await Task.Delay(1, token).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Consumer only: the next envelope in place, or a null reference. It stays valid until
    ///     <see cref="Release" />.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ref readonly OrderEnvelope Peek()
    {
        var position = _positions.Read;
        ref var slot = ref SlotAt(position);
        return ref Volatile.Read(ref slot.Sequence) == position + 1
            ? ref slot.Envelope
            : ref Unsafe.NullRef<OrderEnvelope>();
    }

    /// <summary>Consumer only: gives the slot returned by <see cref="Peek" /> back to the producers.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Release()
    {
        var position = _positions.Read;
        ref var slot = ref SlotAt(position);
        slot.Envelope = default; // do not keep callbacks and traces alive
        _positions.Read = position + 1;
        Volatile.Write(ref slot.Sequence, position + _slots.Length);
    }

    /// <summary>Consumer only: sleeps until an envelope arrives, the queue completes or time is up.</summary>
    public void Park(int milliseconds)
    {
        _wake.Reset();
        Interlocked.Exchange(ref _parked, 1);
        if (Unsafe.IsNullRef(in Peek()) && !IsCompleted) _wake.Wait(milliseconds);
        Volatile.Write(ref _parked, 0);
    }

    /// <summary>Stops accepting envelopes. Safe to call repeatedly and from any thread.</summary>
    public void Complete()
    {
        Interlocked.Or(ref _positions.Write, CompletedFlag);
        _wake.Set();
    }

    public void Dispose() => _wake.Dispose();
}
