using System.Security.Cryptography;

namespace FalconFX.MatchingEngine.Services;

/// <summary>
///     Orders that were appended to the log and wait for their outcome. Correlation IDs start at a
///     random value, so replaying orders of an earlier process cannot acknowledge a new one.
/// </summary>
internal sealed class PendingAcks
{
    private const int IndexBits = 17;

    public const int Capacity = 1 << IndexBits;

    private struct Slot
    {
        public long CorrelationId; // 0 = free
        public long OrderId;
        public IOrderAckReceiver? Receiver;
    }

    private readonly Slot[] _slots = new Slot[Capacity];
    private readonly int[] _free = new int[Capacity];
    private readonly Lock _lock = new();
    private int _freeCount = Capacity;
    private long _next;

    public PendingAcks()
    {
        for (var i = 0; i < Capacity; i++) _free[i] = Capacity - 1 - i;

        Span<byte> random = stackalloc byte[sizeof(long)];
        RandomNumberGenerator.Fill(random);
        _next = BitConverter.ToInt64(random);
    }

    /// <summary>The caller must have made sure that at most <see cref="Capacity" /> entries exist.</summary>
    public long Add(long orderId, IOrderAckReceiver receiver)
    {
        lock (_lock)
        {
            var index = _free[--_freeCount];
            long correlationId;
            do correlationId = (++_next << IndexBits) | (uint)index;
            while (correlationId == 0);

            ref var slot = ref _slots[index];
            slot.CorrelationId = correlationId;
            slot.OrderId = orderId;
            slot.Receiver = receiver;
            return correlationId;
        }
    }

    /// <summary>Removes the entry. Only one caller succeeds, so an order cannot be acknowledged twice.</summary>
    public bool TryTake(long correlationId, out long orderId, out IOrderAckReceiver receiver)
    {
        var index = (int)(correlationId & (Capacity - 1));
        ref var slot = ref _slots[index];
        lock (_lock)
        {
            if (correlationId == 0 || slot.CorrelationId != correlationId)
            {
                orderId = 0;
                receiver = null!;
                return false;
            }

            orderId = slot.OrderId;
            receiver = slot.Receiver!;
            slot = default;
            _free[_freeCount++] = index;
            return true;
        }
    }

    public List<long> Snapshot()
    {
        lock (_lock)
        {
            var pending = new List<long>(Capacity - _freeCount);
            foreach (ref readonly var slot in _slots.AsSpan())
                if (slot.CorrelationId != 0)
                    pending.Add(slot.CorrelationId);
            return pending;
        }
    }
}
