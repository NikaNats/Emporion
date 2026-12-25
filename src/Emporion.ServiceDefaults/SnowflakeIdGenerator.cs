namespace Emporion.ServiceDefaults;

/// <summary>
///     Thread-safe 64-bit Snowflake IDs:
///     [1-bit sign (0) | 41-bit ms since 2025-01-01 | 10-bit nodeId | 12-bit sequence].
///     Unique across nodes and monotonic through backward NTP clock adjustments.
/// </summary>
/// <remarks>
///     The generator is called from the matching thread, so it must not wait for the wall clock.
///     When a millisecond's sequence is exhausted (or the clock stepped backwards) it advances a
///     logical timestamp instead. The logical clock may lead the wall clock by at most
///     <see cref="MaxDriftMs" />; only beyond that does it wait, which bounds the window in which a
///     restarted process could reuse a timestamp.
/// </remarks>
public sealed class SnowflakeIdGenerator
{
    private const long EpochMs = 1735689600000L; // 2025-01-01T00:00:00Z
    private const int NodeIdBits = 10;
    private const int SequenceBits = 12;
    private const long MaxSequence = (1L << SequenceBits) - 1;

    /// <summary>Maximum lead of the logical timestamp over the wall clock.</summary>
    public const long MaxDriftMs = 1_000;

    private readonly long _nodeId;
    private readonly Func<long> _clock;
    private readonly Lock _lock = new(); // System.Threading.Lock (.NET 9+)
    private long _lastTimestampMs = -1;
    private long _highestWallClockMs = -1;
    private long _sequence;

    public SnowflakeIdGenerator(int nodeId)
        : this(nodeId, static () => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
    {
    }

    /// <param name="nodeId">Node identifier in [0, 1023].</param>
    /// <param name="clock">Unix time in milliseconds; injectable for deterministic tests.</param>
    public SnowflakeIdGenerator(int nodeId, Func<long> clock)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(nodeId);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(nodeId, 1 << NodeIdBits);
        ArgumentNullException.ThrowIfNull(clock);
        _nodeId = nodeId;
        _clock = clock;
    }

    public long NextId()
    {
        lock (_lock)
        {
            var wallMs = _clock();
            if (wallMs > _highestWallClockMs) _highestWallClockMs = wallMs;

            // Never emit a smaller timestamp than before (backward NTP step or earlier borrow).
            var timestampMs = Math.Max(wallMs, _lastTimestampMs);

            if (timestampMs == _lastTimestampMs)
            {
                _sequence = (_sequence + 1) & MaxSequence;
                if (_sequence == 0)
                {
                    // Sequence exhausted: borrow the next logical millisecond. The drift is
                    // measured against the highest wall time seen, so a backward clock step
                    // cannot stall the caller for the size of the step.
                    timestampMs++;
                    var spinner = new SpinWait();
                    while (timestampMs - _highestWallClockMs > MaxDriftMs)
                    {
                        spinner.SpinOnce();
                        var now = _clock();
                        if (now > _highestWallClockMs) _highestWallClockMs = now;
                        else if (now < _highestWallClockMs - MaxDriftMs) break; // clock stepped far back
                    }
                }
            }
            else
            {
                _sequence = 0;
            }

            _lastTimestampMs = timestampMs;

            return ((timestampMs - EpochMs) << (NodeIdBits + SequenceBits))
                   | (_nodeId << SequenceBits)
                   | _sequence;
        }
    }
}
