using System.Diagnostics;
using Emporion.MatchingEngine.Models;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Stress;

/// <summary>Tests that measure time. They run on their own, after the ones that share the CPU.</summary>
[CollectionDefinition(nameof(TimingTests), DisableParallelization = true)]
public class TimingTests;

[Collection(nameof(TimingTests))]
public class MatchingPerformanceTests
{
    [Fact]
    public void OrderBook_500ThousandFills_ShouldProcessUnder200Milliseconds()
    {
        // Best of up to 10 fresh books. Other programs compete for the CPU and its cache, so
        // single measurements vary a lot; the matching core must be capable of the target.
#if DEBUG
        // Debug builds keep OrderPool.Debug.Assert bounds/double-free guards in the hot path.
        const int thresholdMs = 400;
#else
        const int thresholdMs = 200;
#endif
        var bestMs = long.MaxValue;

        for (var attempt = 0; attempt < 10 && bestMs >= thresholdMs; attempt++)
        {
            var orderBook = new OrderBook(90, 110, 2_000_000);
            var tradesCount = 0;

            // Setup 500,000 sells @ 100
            for (var i = 1; i <= 500_000; i++)
                orderBook.ProcessOrder(new Order(i, OrderSide.Sell, 100, 10), _ => { });

            var sw = Stopwatch.StartNew();

            // Act: 500,000 buys @ 100 consume all resting sells
            for (var i = 500_001; i <= 1_000_000; i++)
                orderBook.ProcessOrder(new Order(i, OrderSide.Buy, 100, 10), _ => tradesCount++);

            sw.Stop();
            tradesCount.Should().Be(500_000);
            bestMs = Math.Min(bestMs, sw.ElapsedMilliseconds);
        }

        bestMs.Should().BeLessThan(thresholdMs,
            $"500,000 fills took {bestMs}ms at best across 10 attempts");
    }
}
