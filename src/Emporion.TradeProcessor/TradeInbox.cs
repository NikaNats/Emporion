using System.Diagnostics;
using Emporion.Protos;
using Emporion.ServiceDefaults;

namespace Emporion.TradeProcessor;

/// <summary>
///     Hands trades from the task that reads them to the one that stores them. The reader writes straight
///     into the next batch, so a trade is not copied from queue to queue.
/// </summary>
internal sealed class TradeInbox
{
    private readonly int _batchSize;
    private readonly Lock _lock = new();
    private readonly AsyncSignal _batchReturned = new();
    private readonly AsyncSignal _changed = new();
    private readonly Queue<TradeBatch> _full = new();
    private readonly Queue<TradeBatch> _idle = new();
    private TradeBatch _filling;
    private bool _completed;

    /// <param name="batchSize">A batch with at least this number of trades is full.</param>
    /// <param name="batches">All that exist, including those that are being stored.</param>
    public TradeInbox(int batchSize, int batches)
    {
        _batchSize = batchSize;
        _filling = new TradeBatch(batchSize);
        for (var i = 1; i < batches; i++) _idle.Enqueue(new TradeBatch(batchSize));
    }

    /// <summary>Adds the trades of one message. Only one task may add. False if every batch is full.</summary>
    public bool TryAdd(ReadOnlySpan<TradeMessage> trades, int partition, long offset, ActivityContext traceContext)
    {
        bool tell;
        lock (_lock)
        {
            if (_completed) throw new InvalidOperationException("No more trades are accepted.");

            if (_filling.Rows >= _batchSize)
            {
                if (_idle.Count == 0) return false;

                _full.Enqueue(_filling);
                _filling = _idle.Dequeue();
            }

            tell = !_filling.HasContent;
            _filling.Add(trades, partition, offset, traceContext);
            tell |= _filling.Rows >= _batchSize;
        }

        if (tell) _changed.Set();
        return true;
    }

    /// <summary>To be called after <see cref="TryAdd" /> returned false, which can happen again afterwards.</summary>
    public async ValueTask WaitForRoomAsync(CancellationToken token)
    {
        await using var registration = token.UnsafeRegister(
            static signal => ((AsyncSignal)signal!).Set(), _batchReturned).ConfigureAwait(false);
        await _batchReturned.WaitAsync().ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
    }

    /// <summary>Returns the oldest batch, or null if there is none.</summary>
    /// <param name="onlyFull">Leaves a batch that has room for more trades.</param>
    public TradeBatch? TryTake(bool onlyFull)
    {
        lock (_lock)
        {
            if (_full.TryDequeue(out var batch)) return batch;
            if (!_filling.HasContent || (onlyFull && _filling.Rows < _batchSize) || _idle.Count == 0) return null;

            batch = _filling;
            _filling = _idle.Dequeue();
            return batch;
        }
    }

    /// <summary>Gives a stored batch back.</summary>
    public void Return(TradeBatch batch)
    {
        batch.Clear();
        lock (_lock) _idle.Enqueue(batch);
        _batchReturned.Set();
    }

    /// <summary>
    ///     Waits until there may be a batch to take, or until <see cref="Complete" />. Only one task may wait.
    /// </summary>
    public ValueTask WaitAsync() => _changed.WaitAsync();

    /// <summary>No more trades follow.</summary>
    public void Complete()
    {
        lock (_lock) _completed = true;
        _changed.Set();
        _batchReturned.Set();
    }

    /// <summary>Everything was taken and nothing follows.</summary>
    public bool IsFinished
    {
        get
        {
            lock (_lock) return _completed && _full.Count == 0 && !_filling.HasContent;
        }
    }
}
