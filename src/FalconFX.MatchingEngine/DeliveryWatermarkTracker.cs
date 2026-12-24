using System.Collections.Concurrent;
using Confluent.Kafka;

namespace FalconFX.MatchingEngine;

/// <summary>
///     Tracks every consumed Kafka offset per partition in strict FIFO arrival order using a
///     value-type ring buffer (no per-order heap allocation). The high-water mark advances
///     only across contiguous completed, non-faulted orders and is capped by the last durable
///     snapshot when snapshotting is enabled. Orders that did not come from Kafka are tracked in
///     a separate window so snapshots can also wait for their trades.
/// </summary>
public sealed class DeliveryWatermarkTracker
{
    internal struct TicketEntry
    {
        public long Offset;
        public uint Generation;
        public int PendingTrades;
        public byte Sealed;
        public byte Faulted;
        public byte Completed;
    }

    /// <summary>
    ///     Value-type handle to a ring slot. Stores the monotonic sequence (not a masked index)
    ///     so a callback remains valid after the ring grows or wraps.
    /// </summary>
    public readonly struct OrderAckTicket
    {
        internal readonly PartitionWindow? Window;
        internal readonly long Seq;
        internal readonly uint Generation;

        /// <summary>Kafka offset of the order, or -1 for an order that did not come from Kafka.</summary>
        internal readonly long Offset;

        internal OrderAckTicket(PartitionWindow? window, long seq, uint generation, long offset)
        {
            Offset = offset;
            Window = window;
            Seq = seq;
            Generation = generation;
        }

        public void AddPendingTrade() => Window?.AddPending(Seq, Generation);
        public void Seal() => Window?.Seal(Seq, Generation);
        public void MarkTradeDelivered(bool isError)
            => Window?.MarkTradeDelivered(Seq, Generation, isError);
    }

    /// <summary>
    ///     "Everything this window had processed when the book was captured": a snapshot may only
    ///     become durable once all entries up to <paramref name="Seq" /> are delivery-confirmed.
    /// </summary>
    /// <param name="Window">Window the barrier applies to.</param>
    /// <param name="Partition">Null for the window of orders that did not come from Kafka.</param>
    /// <param name="Seq">Last processed ring sequence (-1 when nothing was processed yet).</param>
    /// <param name="Offset">Last offset reflected in the captured book (-1 for direct orders).</param>
    internal readonly record struct SnapshotBarrier(
        PartitionWindow Window,
        TopicPartition? Partition,
        long Seq,
        long Offset);

    internal sealed class PartitionWindow(DeliveryWatermarkTracker owner, int partition)
    {
        /// <summary>Partition of the orders topic, or -1 for orders that did not come from Kafka.</summary>
        public int Partition => partition;

        private readonly Lock _lock = new();
        private TicketEntry[] _ring = new TicketEntry[4096];
        private long _head;
        private long _tail;
        private uint _nextGeneration = 1;
        private long _contiguousOffset = -1;
        private long _snapshotCap = -1;
        private long _lastStoredNextOffset = -1;
        private long _lastSealedSeq = -1;
        private long _lastSealedOffset = -1;

        public bool HasContiguousOffset => Volatile.Read(ref _contiguousOffset) >= 0;
        public long ContiguousOffset => Volatile.Read(ref _contiguousOffset);

        public bool HasInFlight
        {
            get
            {
                lock (_lock)
                    return _tail != _head;
            }
        }

        public OrderAckTicket Enqueue(long offset)
        {
            lock (_lock)
            {
                if (_tail - _head >= _ring.Length)
                {
                    // Amortized growth: re-place live entries at their NEW absolute ring
                    // positions. Tickets carry seq, so callbacks keep working after this.
                    var old = _ring;
                    var grown = new TicketEntry[old.Length * 2];
                    for (long i = _head; i < _tail; i++)
                        grown[(int)(i & (grown.Length - 1))] = old[(int)(i & (old.Length - 1))];
                    _ring = grown;
                }

                var seq = _tail;
                var generation = _nextGeneration++;
                if (_nextGeneration == 0) _nextGeneration = 1;

                ref var entry = ref _ring[(int)(seq & (_ring.Length - 1))];
                entry.Offset = offset;
                entry.Generation = generation;
                entry.PendingTrades = 0;
                entry.Sealed = 0;
                entry.Faulted = 0;
                entry.Completed = 0;

                _tail++;
                return new OrderAckTicket(this, seq, generation, offset);
            }
        }

        // The index is ALWAYS derived from the current ring size, so growth and wrap-around
        // cannot leave a delivery report pointing at the wrong slot.
        private bool Matches(long seq, uint generation)
            => _ring[(int)(seq & (_ring.Length - 1))].Generation == generation;

        private ref TicketEntry Entry(long seq) => ref _ring[(int)(seq & (_ring.Length - 1))];

        public void AddPending(long seq, uint generation)
        {
            lock (_lock)
                if (Matches(seq, generation))
                    unchecked { Entry(seq).PendingTrades++; }
        }

        public void MarkTradeDelivered(long seq, uint generation, bool isError)
        {
            lock (_lock)
            {
                if (!Matches(seq, generation)) return;
                ref var entry = ref Entry(seq);
                if (isError) entry.Faulted = 1;
                entry.PendingTrades--;
                if (entry.PendingTrades == 0 && entry.Sealed == 1)
                {
                    entry.Completed = 1;
                    Complete();
                }
            }
        }

        public void Seal(long seq, uint generation)
        {
            lock (_lock)
            {
                if (!Matches(seq, generation)) return;
                ref var entry = ref Entry(seq);
                entry.Sealed = 1;
                if (seq > _lastSealedSeq)
                {
                    _lastSealedSeq = seq;
                    _lastSealedOffset = entry.Offset;
                }

                if (entry.PendingTrades == 0)
                {
                    entry.Completed = 1;
                    Complete();
                }
            }
        }

        private void Complete()
        {
            var mask = _ring.Length - 1;
            while (_head != _tail)
            {
                ref var head = ref _ring[(int)(_head & mask)];
                if (head.Completed == 0) break;

                if (head.Faulted != 0)
                {
                    // Keep the faulted slot as head: it blocks its partition permanently
                    // (crash/alert instead of committing past a failed delivery).
                    owner.ReportPermanentFailure();
                    break;
                }

                _head++;
                Volatile.Write(ref _contiguousOffset, head.Offset);
            }
        }

        public bool TryCaptureBarrier(out long seq, out long offset)
        {
            lock (_lock)
            {
                // A restored partition with no new messages keeps its restored offset.
                seq = _lastSealedSeq;
                offset = seq >= 0 ? _lastSealedOffset : _snapshotCap;
                return seq >= 0 || offset >= 0;
            }
        }

        public bool IsDeliveredThrough(long seq)
        {
            lock (_lock)
                return _head > seq;
        }

        public void SetSnapshotCap(long offset)
        {
            lock (_lock)
                _snapshotCap = offset;
        }

        public long? GetNextOffsetToStore(bool enforceSnapshotCap)
        {
            lock (_lock)
            {
                if (_contiguousOffset < 0) return null;

                var safeOffset = enforceSnapshotCap
                    ? Math.Min(_contiguousOffset, _snapshotCap)
                    : _contiguousOffset;
                if (safeOffset < 0) return null;

                var nextOffset = safeOffset + 1;
                if (nextOffset <= _lastStoredNextOffset) return null;

                return nextOffset;
            }
        }

        public void MarkStored(long nextOffset)
        {
            lock (_lock)
                _lastStoredNextOffset = nextOffset;
        }
    }

    private readonly ConcurrentDictionary<TopicPartition, PartitionWindow> _windows = new();
    private readonly PartitionWindow _directWindow;
    private int _hasPermanentFailure;

    public DeliveryWatermarkTracker() => _directWindow = new PartitionWindow(this, -1);

    /// <summary>
    ///     Enqueues a ticket. Kafka envelopes must be ticketed in strict consumption order (the
    ///     consumer thread does this); envelopes without an offset are ticketed by the matching
    ///     thread.
    /// </summary>
    public OrderAckTicket CreateTicket(TopicPartitionOffset? offset)
        => offset is null
            ? _directWindow.Enqueue(-1)
            : WindowFor(offset.TopicPartition).Enqueue(offset.Offset.Value);

    /// <summary>The consumer keeps this per partition instead of looking it up for every order.</summary>
    internal PartitionWindow WindowFor(TopicPartition partition)
        => _windows.GetOrAdd(partition,
            static (key, tracker) => new PartitionWindow(tracker, key.Partition.Value), this);

    private void ReportPermanentFailure() => Volatile.Write(ref _hasPermanentFailure, 1);

    public void RecordSnapshotOffsets(IReadOnlyDictionary<TopicPartition, long> snapshotOffsets)
    {
        foreach (var (partition, offset) in snapshotOffsets)
            WindowFor(partition).SetSnapshotCap(offset);
    }

    /// <summary>Forgets restored offsets after a snapshot has been rejected as stale.</summary>
    internal void Reset() => _windows.Clear();

    internal List<SnapshotBarrier> CaptureSnapshotBarriers()
    {
        var barriers = new List<SnapshotBarrier>(8);
        foreach (var (partition, window) in _windows)
            if (window.TryCaptureBarrier(out var seq, out var offset))
                barriers.Add(new SnapshotBarrier(window, partition, seq, offset));

        if (_directWindow.TryCaptureBarrier(out var directSeq, out _))
            barriers.Add(new SnapshotBarrier(_directWindow, null, directSeq, -1));

        return barriers;
    }

    public bool HasUnconfirmedDeliveries
    {
        get
        {
            foreach (var (_, window) in _windows)
                if (window.HasInFlight)
                    return true;
            return _directWindow.HasInFlight;
        }
    }

    /// <summary>Read on the matching thread for every order, so it is a single flag read.</summary>
    public bool HasPermanentDeliveryFailure => Volatile.Read(ref _hasPermanentFailure) == 1;

    public IReadOnlyDictionary<TopicPartition, long> ReadyOffsets
    {
        get
        {
            var result = new Dictionary<TopicPartition, long>();
            foreach (var (partition, window) in _windows)
                if (window.HasContiguousOffset)
                    result[partition] = window.ContiguousOffset;
            return result;
        }
    }

    public void DrainTo<TKey, TValue>(IConsumer<TKey, TValue> consumer, ILogger logger, bool enforceSnapshotCap)
    {
        foreach (var (partition, window) in _windows)
        {
            var nextOffset = window.GetNextOffsetToStore(enforceSnapshotCap);
            if (nextOffset is null) continue;

            try
            {
                consumer.StoreOffset(new TopicPartitionOffset(partition, nextOffset.Value));
                window.MarkStored(nextOffset.Value); // only now: a failed store is tried again
            }
            catch (KafkaException ex)
            {
                logger.LogWarning("StoreOffset failed for {Partition}: {Reason}", partition, ex.Error.Reason);
            }
        }
    }
}
