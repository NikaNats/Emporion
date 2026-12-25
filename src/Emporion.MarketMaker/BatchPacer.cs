namespace Emporion.MarketMaker;

/// <summary>
///     Decides when the next batch is due. A timer alone is not enough: its clock advances in steps, 4 ms on
///     many Linux servers and about 16 ms on Windows, and the ticks in between are lost. One batch per tick of
///     a 1 ms timer sent a quarter of the configured load.
/// </summary>
internal struct BatchPacer(TimeSpan interval)
{
    /// <summary>After a longer pause the load continues at its normal rate, without a burst.</summary>
    private static readonly TimeSpan MaxBacklog = TimeSpan.FromMilliseconds(100);

    private TimeSpan _next;

    /// <summary>Returns true once for every batch that is due.</summary>
    /// <param name="elapsed">The time since the start, from a precise clock.</param>
    public bool TryStartBatch(TimeSpan elapsed)
    {
        if (elapsed < _next) return false;

        if (elapsed - _next > MaxBacklog) _next = elapsed;
        _next += interval;
        return true;
    }
}
