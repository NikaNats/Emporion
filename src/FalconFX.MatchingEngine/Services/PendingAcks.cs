using System.Security.Cryptography;

namespace FalconFX.MatchingEngine.Services;

/// <summary>
///     Orders that were appended to the log and wait for their outcome. Correlation IDs start at a
///     random value, so replaying orders of an earlier process cannot acknowledge a new one.
/// </summary>
internal sealed class PendingAcks
{
    private const int IndexBits = 17;
    private const int PartIndexBits = 14;
    private const int PartCount = 1 << (IndexBits - PartIndexBits);

    public const int Capacity = 1 << IndexBits;

    private struct Slot
    {
        public long CorrelationId; // 0 = free
        public long OrderId;
        public IOrderAckReceiver? Receiver;
    }

    // Each part has a lock of its own, so that streams on different cores rarely wait for each other.
    private readonly Part[] _parts = new Part[PartCount];
    private uint _nextPart;

    public PendingAcks()
    {
        for (var i = 0; i < _parts.Length; i++) _parts[i] = new Part(i << PartIndexBits);
    }

    /// <summary>Assigns a part to a sender of orders, evenly.</summary>
    public int ChoosePart() => (int)(Interlocked.Increment(ref _nextPart) % PartCount);

    /// <summary>Returns false while <see cref="Capacity" /> orders are waiting.</summary>
    /// <param name="orderId">Client's ID, returned by <see cref="TryTake" />.</param>
    /// <param name="receiver">Returned by <see cref="TryTake" />.</param>
    /// <param name="preferredPart">From <see cref="ChoosePart" />; others are used once it is full.</param>
    /// <param name="correlationId">Identifies the entry.</param>
    public bool TryAdd(long orderId, IOrderAckReceiver receiver, int preferredPart, out long correlationId)
    {
        for (var i = 0; i < PartCount; i++)
            if (_parts[(preferredPart + i) % PartCount].TryAdd(orderId, receiver, out correlationId))
                return true;

        correlationId = 0;
        return false;
    }

    /// <summary>Removes the entry. Only one caller succeeds, so an order cannot be acknowledged twice.</summary>
    public bool TryTake(long correlationId, out long orderId, out IOrderAckReceiver receiver)
        => _parts[(int)(correlationId >> PartIndexBits) & (PartCount - 1)]
            .TryTake(correlationId, out orderId, out receiver);

    public List<long> Snapshot()
    {
        var pending = new List<long>();
        foreach (var part in _parts) part.CopyTo(pending);
        return pending;
    }

    private sealed class Part
    {
        private const int Size = 1 << PartIndexBits;

        private readonly int _firstIndex;
        private readonly Slot[] _slots = new Slot[Size];
        private readonly int[] _free = new int[Size];
        private readonly Lock _lock = new();
        private int _freeCount = Size;
        private long _next;

        public Part(int firstIndex)
        {
            _firstIndex = firstIndex;
            for (var i = 0; i < Size; i++) _free[i] = Size - 1 - i;

            Span<byte> random = stackalloc byte[sizeof(long)];
            RandomNumberGenerator.Fill(random);
            _next = BitConverter.ToInt64(random);
        }

        public bool TryAdd(long orderId, IOrderAckReceiver receiver, out long correlationId)
        {
            lock (_lock)
            {
                if (_freeCount == 0)
                {
                    correlationId = 0;
                    return false;
                }

                var index = _free[--_freeCount];
                do correlationId = (++_next << IndexBits) | (uint)(_firstIndex + index);
                while (correlationId == 0);

                ref var slot = ref _slots[index];
                slot.CorrelationId = correlationId;
                slot.OrderId = orderId;
                slot.Receiver = receiver;
                return true;
            }
        }

        public bool TryTake(long correlationId, out long orderId, out IOrderAckReceiver receiver)
        {
            var index = (int)(correlationId & (Size - 1));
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

        public void CopyTo(List<long> pending)
        {
            lock (_lock)
                foreach (ref readonly var slot in _slots.AsSpan())
                    if (slot.CorrelationId != 0)
                        pending.Add(slot.CorrelationId);
        }
    }
}
