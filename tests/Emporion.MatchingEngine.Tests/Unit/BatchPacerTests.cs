using Emporion.MarketMaker;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Unit;

public class BatchPacerTests
{
    private static int Count(ref BatchPacer pacer, double elapsedMs)
    {
        var batches = 0;
        while (pacer.TryStartBatch(TimeSpan.FromMilliseconds(elapsedMs))) batches++;
        return batches;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(15.6)]
    public void Batches_ShouldKeepTheirRate_HoweverRarelyTheTimerFires(double timerMs)
    {
        var pacer = new BatchPacer(TimeSpan.FromMilliseconds(1));
        var batches = 0;
        for (var now = 0.0; now < 10_000; now += timerMs) batches += Count(ref pacer, now);

        batches.Should().BeInRange(9_980, 10_001);
    }

    [Fact]
    public void LongPause_ShouldNotCauseABurst()
    {
        var pacer = new BatchPacer(TimeSpan.FromMilliseconds(1));
        Count(ref pacer, 0).Should().Be(1);

        Count(ref pacer, 60_000).Should().Be(1);
        Count(ref pacer, 60_010).Should().Be(10);
    }
}
