using Emporion.MatchingEngine;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Unit;

public class PrimitiveOrderMapTests
{
    [Fact]
    public void SetContainsRemove_ShouldHandleAnyLongKey()
    {
        var map = new PrimitiveOrderMap(64);

        map.Set(0, 0);
        map.Set(-1, 1);
        map.Set(long.MinValue, 2);
        map.Set(long.MaxValue, 3);

        map.ContainsKey(0).Should().BeTrue();
        map.ContainsKey(-1).Should().BeTrue();
        map.ContainsKey(long.MinValue).Should().BeTrue();
        map.ContainsKey(long.MaxValue).Should().BeTrue();
        map.ContainsKey(42).Should().BeFalse();

        map.Remove(-1, out var value).Should().BeTrue();
        value.Should().Be(1);
        map.ContainsKey(-1).Should().BeFalse();
        map.ContainsKey(0).Should().BeTrue("backward-shift must not break other chains");
    }

    [Fact]
    public void Churn_ShouldNotAccumulateTombstonesOrLoseEntries()
    {
        var map = new PrimitiveOrderMap(32);
        for (var i = 0; i < 10_000; i++)
        {
            map.Set(i, i);
            map.Remove(i, out var value);
            value.Should().Be(i);
            map.ContainsKey(i).Should().BeFalse();
        }

        for (var i = 0; i < 32; i++) map.Set(i, i + 100);
        for (var i = 0; i < 32; i++)
        {
            map.ContainsKey(i).Should().BeTrue();
            map.Remove(i, out var value).Should().BeTrue();
            value.Should().Be(i + 100);
        }
    }

    [Fact]
    public void Clear_ShouldResetAllEntries()
    {
        var map = new PrimitiveOrderMap(16);
        map.Set(1, 1);
        map.Clear();
        map.ContainsKey(1).Should().BeFalse();
        map.Set(1, 2);
        map.Remove(1, out var value).Should().BeTrue();
        value.Should().Be(2);
    }
}
