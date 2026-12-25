using Emporion.MatchingEngine;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Unit;

public class PriceLevelBitsetTests
{
    [Fact]
    public void FindMinAndFindMax_ShouldTrackSetLevels_InO1()
    {
        var bits = new PriceLevelBitset(1000);
        bits.FindMin().Should().Be(-1);
        bits.FindMax().Should().Be(-1);

        bits.Set(5);
        bits.Set(500);
        bits.Set(999);

        bits.FindMin().Should().Be(5);
        bits.FindMax().Should().Be(999);

        bits.Clear(5);
        bits.FindMin().Should().Be(500);

        bits.Clear(500);
        bits.Clear(999);
        bits.FindMin().Should().Be(-1);
        bits.FindMax().Should().Be(-1);
    }

    [Fact]
    public void Reset_ShouldClearAllLevels()
    {
        var bits = new PriceLevelBitset(262_144);
        bits.Set(0);
        bits.Set(131_072);
        bits.Set(262_143);

        bits.FindMin().Should().Be(0);
        bits.FindMax().Should().Be(262_143);

        bits.Reset();
        bits.FindMin().Should().Be(-1);
    }

    [Fact]
    public void Constructor_ShouldRejectInvalidRanges()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new PriceLevelBitset(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new PriceLevelBitset(262_145));
    }
}
