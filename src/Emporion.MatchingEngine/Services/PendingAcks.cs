using System.Security.Cryptography;

namespace Emporion.MatchingEngine.Services;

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

    /// <summary>Every sender of orders uses one of its own.</summary>
    public Sender CreateSender() => new(this, (int)(Interlocked.Increment(ref _nextPart) % PartCount));

    /// <summary>
    ///     Registers orders of one sender. It reserves several slots at once, more of them the longer a
    ///     burst lasts, so that most orders need no lock. Not thread-safe.
    /// </summary>
    internal sealed class Sender(PendingAcks pending, int preferredPart)
    {
        private const int MaxReserved = 64;

        private readonly int[] _indices = new int[MaxReserved];
        private Part _part = pending._parts[preferredPart];
        private long _next;
        private int _reserved;
        private int _reserveNext = 1;

        /// <summary>Returns false while <see cref="Capacity" /> orders are waiting.</summary>
        /// <param name="orderId">Client's ID, returned by <see cref="TryTake" />.</param>
        /// <param name="receiver">Returned by <see cref="TryTake" />.</param>
        /// <param name="correlationId">Identifies the entry.</param>
        public bool TryAdd(long orderId, IOrderAckReceiver receiver, out long correlationId)
        {
            if (_reserved == 0 && !TryReserve())
            {
                correlationId = 0;
                return false;
            }

            var index = _indices[--_reserved];
            do correlationId = (++_next << IndexBits) | (uint)index;
            while (correlationId == 0);

            _part.Set(index, correlationId, orderId, receiver);
            return true;
        }

        private bool TryReserve()
        {
            for (var i = 0; i < PartCount; i++)
            {
                _part = pending._parts[(preferredPart + i) % PartCount];
                _reserved = _part.Reserve(_indices.AsSpan(0, _reserveNext), out _next);
                if (_reserved == 0) continue;

                _reserveNext = Math.Min(_reserveNext * 2, MaxReserved);
                return true;
            }

            return false;
        }

        /// <summary>Returns unused slots. To be called before a pause, because other senders may need them.</summary>
        public void Release()
        {
            _reserveNext = 1;
            if (_reserved == 0) return;

            _part.Return(_indices.AsSpan(0, _reserved));
            _reserved = 0;
        }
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

        /// <summary>Takes up to as many free slots as fit.</summary>
        /// <param name="indices">Receives their indices.</param>
        /// <param name="next">The numbers after this one belong to the caller, one per slot and one to spare.</param>
        /// <returns>Number of slots.</returns>
        public int Reserve(Span<int> indices, out long next)
        {
            lock (_lock)
            {
                var count = Math.Min(indices.Length, _freeCount);
                _freeCount -= count;
                for (var i = 0; i < count; i++) indices[i] = _firstIndex + _free[_freeCount + i];

                next = _next;
                _next += count + 1;
                return count;
            }
        }

        public void Return(ReadOnlySpan<int> indices)
        {
            lock (_lock)
                foreach (var index in indices)
                    _free[_freeCount++] = index - _firstIndex;
        }

        /// <summary>Fills a reserved slot. Nobody else writes to it, so this needs no lock.</summary>
        public void Set(int index, long correlationId, long orderId, IOrderAckReceiver receiver)
        {
            ref var slot = ref _slots[index - _firstIndex];
            slot.OrderId = orderId;
            slot.Receiver = receiver;

            // Last, because it makes the entry visible. The full fence keeps the caller's next read (whether
            // the engine has stopped) behind it.
            Interlocked.Exchange(ref slot.CorrelationId, correlationId);
        }

        public bool TryTake(long correlationId, out long orderId, out IOrderAckReceiver receiver)
        {
            var index = (int)(correlationId & (Size - 1));
            ref var slot = ref _slots[index];
            lock (_lock)
            {
                if (correlationId == 0 || Volatile.Read(ref slot.CorrelationId) != correlationId)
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
