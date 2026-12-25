using Confluent.Kafka;
using Emporion.Protos;

namespace Emporion.MatchingEngine;

/// <summary>
///     Pre-allocated pool of Kafka delivery report handlers. Eliminates per-trade closure and
///     Action allocations on the matching core thread.
/// </summary>
public sealed class DeliveryCallbackPool
{
    public sealed class Slot
    {
        private readonly DeliveryCallbackPool _pool;
        private readonly int _index;
        private DeliveryWatermarkTracker.PartitionWindow? _window;
        private long _ticketSeq;

        internal Slot(DeliveryCallbackPool pool, int index)
        {
            _pool = pool;
            _index = index;
            Handler = OnReport;
        }

        public Action<DeliveryReport<long, TradeExecuted>> Handler { get; }

        internal int Index => _index;

        internal void Bind(
            DeliveryWatermarkTracker.PartitionWindow? window,
            long ticketSeq)
        {
            _window = window;
            _ticketSeq = ticketSeq;
        }

        private void OnReport(DeliveryReport<long, TradeExecuted> report)
        {
            var error = report.Error;
            var isError = error is { IsError: true };
            if (isError)
                _pool._onError(error.Reason);

            _window?.MarkTradeDelivered(_ticketSeq, isError);

            _window = null;
            _pool.Return(_index);
        }
    }

    private readonly Slot[] _slots;
    private readonly int[] _freeIndices;
    private readonly Lock _lock = new();
    private readonly Action<string> _onError;
    private int _freeTop;

    public DeliveryCallbackPool(int capacity, Action<string> onError)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(capacity, 0);
        _onError = onError;
        _slots = new Slot[capacity];
        _freeIndices = new int[capacity];

        for (var i = 0; i < capacity; i++)
        {
            _slots[i] = new Slot(this, i);
            _freeIndices[i] = i;
        }

        _freeTop = capacity;
    }

    internal Slot RentOrFallback(
        DeliveryWatermarkTracker.PartitionWindow? window,
        long ticketSeq)
    {
        lock (_lock)
        {
            if (_freeTop > 0)
            {
                var idx = _freeIndices[--_freeTop];
                var slot = _slots[idx];
                slot.Bind(window, ticketSeq);
                return slot;
            }
        }

        // Rare fallback when more trades are in flight simultaneously than pool capacity.
        var fallback = new Slot(this, -1);
        fallback.Bind(window, ticketSeq);
        return fallback;
    }

    /// <summary>Returns a rented slot when Produce fails before the broker can report.</summary>
    public void ReturnSlot(Slot slot) => Return(slot.Index);

    private void Return(int index)
    {
        if (index < 0) return;

        lock (_lock)
            if (_freeTop < _freeIndices.Length)
                _freeIndices[_freeTop++] = index;
    }
}
