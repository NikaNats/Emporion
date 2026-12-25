using Emporion.ServiceDefaults;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Unit;

public class SnowflakeIdGeneratorTests
{
    [Fact]
    public void NextId_ShouldBeUniqueAndMonotonic()
    {
        var generator = new SnowflakeIdGenerator(nodeId: 1);
        var ids = new long[10_000];
        for (var i = 0; i < ids.Length; i++)
            ids[i] = generator.NextId();

        ids.Distinct().Should().HaveCount(ids.Length);
        ids.Should().BeInAscendingOrder();
    }

    [Fact]
    public void DifferentNodes_ShouldProduceDifferentIds()
    {
        var nodeA = new SnowflakeIdGenerator(nodeId: 1).NextId();
        var nodeB = new SnowflakeIdGenerator(nodeId: 2).NextId();
        nodeA.Should().NotBe(nodeB);
    }

    [Fact]
    public void Constructor_ShouldRejectInvalidNodeIds()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new SnowflakeIdGenerator(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new SnowflakeIdGenerator(1 << 10));
    }

    [Fact]
    public void FrozenClock_ShouldBorrowLogicalTimeWhenTheSequenceIsExhausted()
    {
        var generator = new SnowflakeIdGenerator(1, () => 1_800_000_000_000);
        var ids = new long[3 * 4096];

        for (var i = 0; i < ids.Length; i++) ids[i] = generator.NextId();

        ids.Should().BeInAscendingOrder().And.OnlyHaveUniqueItems();
    }

    [Fact]
    public void BackwardClockStep_ShouldNotRepeatOrReorderIds()
    {
        var now = 1_800_000_000_000;
        var generator = new SnowflakeIdGenerator(1, () => now);
        var ids = new List<long> { generator.NextId() };

        now -= 60_000;
        for (var i = 0; i < 2 * 4096; i++) ids.Add(generator.NextId());

        ids.Should().BeInAscendingOrder().And.OnlyHaveUniqueItems();
    }
}
