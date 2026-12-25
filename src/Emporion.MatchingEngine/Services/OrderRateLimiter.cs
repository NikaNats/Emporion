using System.Threading.RateLimiting;

namespace Emporion.MatchingEngine.Services;

/// <summary>
///     Per-client order rate limit for the gRPC stream. HTTP rate limiting only counts the call
///     that opens a stream, so every message inside it is limited here. A client over its rate is
///     slowed down (back-pressure), not disconnected.
/// </summary>
public sealed class OrderRateLimiter : IDisposable
{
    /// <summary>Streams of one client that may wait for tokens before further ones are refused.</summary>
    private const int MaxWaitingStreams = 1_024;

    private readonly PartitionedRateLimiter<string>? _limiter;

    /// <param name="ordersPerSecond">Sustained rate and one-second burst per client; 0 disables.</param>
    public OrderRateLimiter(int ordersPerSecond)
    {
        if (ordersPerSecond <= 0) return;

        // Refill every 100 ms so throttling is smooth rather than in one-second bursts.
        var smooth = ordersPerSecond >= 10;
        var options = new TokenBucketRateLimiterOptions
        {
            TokenLimit = ordersPerSecond,
            TokensPerPeriod = smooth ? ordersPerSecond / 10 : ordersPerSecond,
            ReplenishmentPeriod = TimeSpan.FromMilliseconds(smooth ? 100 : 1_000),
            QueueLimit = MaxWaitingStreams,
            QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
            AutoReplenishment = true
        };

        _limiter = PartitionedRateLimiter.Create<string, string>(
            client => RateLimitPartition.GetTokenBucketLimiter(client, _ => options));
    }

    /// <summary>Waits for permission to submit one order. False means the client must back off.</summary>
    public ValueTask<bool> AcquireAsync(string client, CancellationToken token)
    {
        if (_limiter is null) return ValueTask.FromResult(true);

        using var lease = _limiter.AttemptAcquire(client);
        return lease.IsAcquired ? ValueTask.FromResult(true) : WaitAsync(_limiter, client, token);
    }

    private static async ValueTask<bool> WaitAsync(
        PartitionedRateLimiter<string> limiter, string client, CancellationToken token)
    {
        using var lease = await limiter.AcquireAsync(client, 1, token).ConfigureAwait(false);
        return lease.IsAcquired;
    }

    public void Dispose() => _limiter?.Dispose();
}
