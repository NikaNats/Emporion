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

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void GrowingMap_ShouldMatchADictionary(int seed)
    {
        // 50,000 entries make the table double seven times. Between two sizes the entries are spread
        // over both tables, so every operation has to work while they are being moved.
        const int maxEntries = 50_000;
        var random = new Random(seed);
        var map = new PrimitiveOrderMap(maxEntries);
        var expected = new Dictionary<(long Key, long Account), int>();
        var keys = new List<(long Key, long Account)>();

        for (var round = 0; round < 2; round++) // the second one reuses a cleared map
        {
            for (var step = 0; step < 300_000; step++)
            {
                var action = random.Next(10);
                if (action < 5 && keys.Count < maxEntries)
                {
                    var added = (Key: (long)random.Next(100_000), Account: (long)random.Next(3));
                    if (expected.TryAdd(added, step)) keys.Add(added);
                    else expected[added] = step;
                    map.Set(added.Key, step, added.Account);
                }
                else if (action < 7 && keys.Count > 0)
                {
                    var at = random.Next(keys.Count);
                    var removed = keys[at];
                    keys[at] = keys[^1];
                    keys.RemoveAt(keys.Count - 1);
                    expected.Remove(removed, out var expectedValue);
                    if (!map.Remove(removed.Key, removed.Account, out var value) || value != expectedValue)
                        Assert.Fail($"Removing {removed} at step {step} returned {value} instead of {expectedValue}.");
                }
                else
                {
                    var probe = (Key: (long)random.Next(100_000), Account: (long)random.Next(3));
                    var known = expected.TryGetValue(probe, out var expectedValue);
                    if (map.TryGetValue(probe.Key, probe.Account, out var value) != known ||
                        (known && value != expectedValue) ||
                        map.ContainsKey(probe.Key, probe.Account) != known)
                        Assert.Fail($"Looking up {probe} at step {step} differs from the dictionary.");
                }
            }

            foreach (var (key, expectedValue) in expected)
                if (!map.TryGetValue(key.Key, key.Account, out var value) || value != expectedValue)
                    Assert.Fail($"{key} is {value} instead of {expectedValue}.");

            map.Clear();
            keys.Any(k => map.ContainsKey(k.Key, k.Account)).Should().BeFalse();
            expected.Clear();
            keys.Clear();
        }
    }

    [Fact]
    public void FullMap_ShouldHoldEveryEntry()
    {
        const int maxEntries = 100_000;
        var map = new PrimitiveOrderMap(maxEntries);
        for (var i = 0; i < maxEntries; i++) map.Set(i, i);

        for (var i = 0; i < maxEntries; i++)
            if (!map.TryGetValue(i, 0, out var value) || value != i)
                Assert.Fail($"{i} is {value}.");
        map.ContainsKey(maxEntries).Should().BeFalse();
    }
}
