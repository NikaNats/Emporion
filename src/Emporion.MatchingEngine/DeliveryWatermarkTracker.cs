using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Confluent.Kafka;

namespace Emporion.MatchingEngine;

/// <summary>
///     Tracks every consumed Kafka offset per partition in strict FIFO arrival order without
///     allocating per order. The high-water mark advances only across contiguous completed,
///     non-faulted orders and is capped by the last durable snapshot when snapshotting is enabled.
///     Orders that did not come from Kafka are tracked in a separate window so snapshots can also
///     wait for their trades.
/// </summary>
public sealed class DeliveryWatermarkTracker
{
    internal struct TicketEntry
    {
        public long Offset;

        /// <summary>
        ///     Unconfirmed trades, plus <see cref="Unsealed" /> while the order is being processed. The
        ///     order is complete at 0.
        /// </summary>
        public int Pending;

        public const int Unsealed = 1 << 30;
    }

    /// <summary>Value-type handle to the entry of one order.</summary>
    public struct OrderAckTicket
    {
        internal PartitionWindow? Window;
        internal long Seq;

        /// <summary>Kafka offset of the order, or -1 for an order that did not come from Kafka.</summary>
        internal long Offset;

        /// <summary>False if the same Kafka message holds further orders.</summary>
        internal bool EndsMessage;

        internal OrderAckTicket(PartitionWindow? window, long seq, long offset, bool endsMessage)
        {
            EndsMessage = endsMessage;
            Window = window;
            Seq = seq;
            Offset = offset;
        }

        /// <summary>
        ///     Copies field by field. The window is mostly the same, and a processor waits when it reads
        ///     in one piece what was just written in several.
        /// </summary>
        internal void Assign(in OrderAckTicket ticket)
        {
            Seq = ticket.Seq;
            Offset = ticket.Offset;
            EndsMessage = ticket.EndsMessage;
            if (!ReferenceEquals(Window, ticket.Window)) Window = ticket.Window;
        }

        /// <summary>The order is processed and caused this many trades, some of which may be confirmed already.</summary>
        public readonly void Seal(int trades = 0) => Window?.Seal(Seq, EndsMessage ? Offset : Offset - 1, trades);

        public readonly void MarkTradeDelivered(bool isError) => Window?.MarkTradeDelivered(Seq, isError);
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

    /// <summary>
    ///     The orders of one partition between "consumed" and "all trades confirmed". The consumer adds
    ///     entries, the matching thread seals them and the Kafka client's thread confirms their trades.
    ///     These three only touch the entry itself with atomic operations. The lock is for advancing the
    ///     watermark, which happens when somebody asks for it, and once per <see cref="ChunkSize" /> orders.
    /// </summary>
    internal sealed class PartitionWindow(DeliveryWatermarkTracker owner, int partition)
    {
        private const int ChunkBits = 12;
        private const int ChunkSize = 1 << ChunkBits;

        /// <summary>Partition of the orders topic, or -1 for orders that did not come from Kafka.</summary>
        public int Partition => partition;

        private readonly Lock _lock = new();

        /// <summary>
        ///     Ring of chunks, indexed by the upper bits of the sequence. It is replaced when it grows, but
        ///     both versions refer to the same chunks, so other threads may still use the old one.
        /// </summary>
        private TicketEntry[]?[] _chunks = new TicketEntry[4][];

        private readonly Stack<TicketEntry[]> _freeChunks = new();

        /// <summary>
        ///     What the consumer and the matching thread each write for every order. On the cache line of
        ///     the fields around them, every write would take that line from all other threads.
        /// </summary>
        [StructLayout(LayoutKind.Explicit, Size = 384)]
        private struct Positions
        {
            [FieldOffset(128)] public long Tail;
            [FieldOffset(256)] public long LastSealedSeq;
            [FieldOffset(264)] public long LastSealedOffset;
        }

        private Positions _positions = new() { LastSealedSeq = -1, LastSealedOffset = -1 };
        private long _head;
        private long _contiguousOffset = -1;
        private long _snapshotCap = -1;
        private long _lastStoredNextOffset = -1;

        public long ContiguousOffset
        {
            get
            {
                lock (_lock)
                {
                    Advance();
                    return _contiguousOffset;
                }
            }
        }

        public bool HasInFlight
        {
            get
            {
                lock (_lock)
                {
                    Advance();
                    return _positions.Tail != _head;
                }
            }
        }

        /// <summary>
        ///     Only one thread at a time may add entries. Kafka's offsets count messages, so a message is
        ///     only done with its last order: the ones before it stand for the previous offset.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public OrderAckTicket Enqueue(long offset, bool endsMessage = true)
        {
            var seq = _positions.Tail;
            if ((seq & (ChunkSize - 1)) == 0) AddChunk(seq);

            ref var entry = ref Entry(seq);
            entry.Offset = endsMessage ? offset : offset - 1;
            entry.Pending = TicketEntry.Unsealed;
            Volatile.Write(ref _positions.Tail, seq + 1);
            return new OrderAckTicket(this, seq, offset, endsMessage);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void AddChunk(long seq)
        {
            lock (_lock)
            {
                Advance();
                var first = _head >> ChunkBits;
                var added = seq >> ChunkBits;
                if (added - first >= _chunks.Length)
                {
                    var grown = new TicketEntry[_chunks.Length * 2][];
                    for (var i = first; i < added; i++)
                        grown[(int)i & (grown.Length - 1)] = _chunks[(int)i & (_chunks.Length - 1)]!;
                    Volatile.Write(ref _chunks, grown);
                }

                _chunks[(int)added & (_chunks.Length - 1)] =
                    _freeChunks.TryPop(out var chunk) ? chunk : new TicketEntry[ChunkSize];
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ref TicketEntry Entry(long seq)
        {
            var chunks = Volatile.Read(ref _chunks);
            return ref chunks[(int)(seq >> ChunkBits) & (chunks.Length - 1)]![(int)seq & (ChunkSize - 1)];
        }

        public void MarkTradeDelivered(long seq, bool isError) => MarkTradesDelivered([seq], isError);

        /// <summary>Reports several trades of this window that had the same outcome.</summary>
        public void MarkTradesDelivered(ReadOnlySpan<long> seqs, bool isError)
        {
            // The entry of a failed trade stays incomplete. It blocks its partition for good, so no
            // offset is ever committed past a trade that was lost.
            if (isError)
                owner.ReportPermanentFailure();
            else
                foreach (var seq in seqs)
                    Interlocked.Decrement(ref Entry(seq).Pending);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Seal(long seq, long offset, int trades)
        {
            // Only the matching thread uses these two, and only with a single shard.
            if (seq > _positions.LastSealedSeq)
            {
                _positions.LastSealedSeq = seq;
                _positions.LastSealedOffset = offset;
            }

            // Last, because the entry can be reused as soon as it is complete.
            ref var pending = ref Entry(seq).Pending;
            if (trades == 0) Volatile.Write(ref pending, 0); // nobody else changes it without a trade
            else Interlocked.Add(ref pending, trades - TicketEntry.Unsealed);
        }

        /// <summary>Moves the watermark over all completed orders. Needs the lock.</summary>
        private void Advance()
        {
            var tail = Volatile.Read(ref _positions.Tail);
            while (_head < tail)
            {
                ref var entry = ref Entry(_head);
                if (Volatile.Read(ref entry.Pending) != 0) break;

                _contiguousOffset = entry.Offset;
                if ((++_head & (ChunkSize - 1)) != 0) continue;

                ref var finished = ref _chunks[(int)((_head - 1) >> ChunkBits) & (_chunks.Length - 1)];
                _freeChunks.Push(finished!);
                finished = null;
            }
        }

        /// <summary>Called by the matching thread.</summary>
        public bool TryCaptureBarrier(out long seq, out long offset)
        {
            // A restored partition with no new messages keeps its restored offset.
            seq = _positions.LastSealedSeq;
            offset = seq >= 0 ? _positions.LastSealedOffset : Volatile.Read(ref _snapshotCap);
            return seq >= 0 || offset >= 0;
        }

        public bool IsDeliveredThrough(long seq)
        {
            lock (_lock)
            {
                Advance();
                return _head > seq;
            }
        }

        public void SetSnapshotCap(long offset)
        {
            Volatile.Write(ref _snapshotCap, offset);
        }

        public long? GetNextOffsetToStore(bool enforceSnapshotCap)
        {
            lock (_lock)
            {
                Advance();
                if (_contiguousOffset < 0) return null;

                var safeOffset = enforceSnapshotCap
                    ? Math.Min(_contiguousOffset, Volatile.Read(ref _snapshotCap))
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
    private readonly Lock _createLock = new();
    private int _hasPermanentFailure;

    public DeliveryWatermarkTracker() => _directWindow = new PartitionWindow(this, -1);

    /// <summary>
    ///     Enqueues a ticket. Kafka envelopes must be ticketed in strict consumption order (the
    ///     consumer thread does this); envelopes without an offset are ticketed by the matching
    ///     thread.
    /// </summary>
    public OrderAckTicket CreateTicket(TopicPartitionOffset? offset)
    {
        var window = offset is null ? _directWindow : WindowFor(offset.TopicPartition);

        // With several shards more than one matching thread gets here.
        lock (_createLock)
            return window.Enqueue(offset?.Offset.Value ?? -1);
    }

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
                if (window.ContiguousOffset is >= 0 and var offset)
                    result[partition] = offset;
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
