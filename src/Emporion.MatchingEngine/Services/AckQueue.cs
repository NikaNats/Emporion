using Emporion.MatchingEngine.Models;
using Emporion.ServiceDefaults;

namespace Emporion.MatchingEngine.Services;

/// <summary>
///     Outcomes on their way to one client. Any thread adds them, one task takes everything that is
///     there at once, so that both sides rarely need the lock at the same time.
/// </summary>
internal sealed class AckQueue
{
    private const int InitialSize = 64;
    private const long Open = long.MaxValue;

    private readonly Lock _lock = new();
    private readonly AsyncSignal _changed = new();
    private OrderAck[] _acks = new OrderAck[InitialSize];
    private OrderAck[] _taken = new OrderAck[InitialSize];
    private int _count;
    private int _takenCount;
    private long _left = Open; // acks that are still to be taken, once that is known
    private long _totalTaken;

    public bool IsEmpty => Volatile.Read(ref _count) == 0;

    public void Add(in OrderAck ack)
    {
        bool first;
        lock (_lock)
        {
            if (_count == _acks.Length) Array.Resize(ref _acks, _count * 2);
            _acks[_count++] = ack;
            first = _count == 1;
        }

        if (first) _changed.Set(); // otherwise the reader was already told
    }

    /// <summary>No more than this number of acks will have been added in the end.</summary>
    public void Complete(long total)
    {
        lock (_lock) _left = total - _totalTaken;
        _changed.Set();
    }

    /// <summary>Lets a waiting <see cref="TakeAsync" /> notice that its token was cancelled.</summary>
    public void Wake() => _changed.Set();

    /// <summary>
    ///     Waits for acks and takes all of them. Empty after the last one. The result is valid until the
    ///     next call.
    /// </summary>
    public async ValueTask<ArraySegment<OrderAck>> TakeAsync(CancellationToken token)
    {
        Array.Clear(_taken, 0, _takenCount); // they may refer to strings and arrays
        _takenCount = 0;

        while (true)
        {
            token.ThrowIfCancellationRequested();
            lock (_lock)
            {
                if (_count > 0)
                {
                    (_acks, _taken) = (_taken, _acks);
                    (_count, _takenCount) = (0, _count);
                    _totalTaken += _takenCount;
                    if (_left != Open) _left -= _takenCount;
                    return new ArraySegment<OrderAck>(_taken, 0, _takenCount);
                }

                if (_left == 0) return ArraySegment<OrderAck>.Empty;
            }

            await _changed.WaitAsync().ConfigureAwait(false);
        }
    }
}
