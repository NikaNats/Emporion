using Emporion.ServiceDefaults;
using FluentAssertions;
using Microsoft.Extensions.Configuration;

namespace Emporion.MatchingEngine.Tests.Unit;

public class TopicReplicationTests
{
    private static IConfiguration Config(string? replicas = null, string? minInSync = null)
        => new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Kafka:ReplicationFactor"] = replicas, ["Kafka:MinInSyncReplicas"] = minInSync
        }).Build();

    [Theory]
    [InlineData(1, 1, 1)]
    [InlineData(2, 2, 1)]
    [InlineData(3, 3, 2)]
    [InlineData(9, 3, 2)]
    public void Default_ShouldFollowTheClusterSize(int brokers, short replicas, int minInSync)
        => KafkaUtils.ResolveReplication(Config(), brokers).Should().Be((replicas, minInSync));

    [Fact]
    public void Configuration_ShouldOverrideTheDefault()
        => KafkaUtils.ResolveReplication(Config("5", "3"), 1).Should().Be(((short)5, 3));

    [Theory]
    [InlineData("0", null)]
    [InlineData("two", null)]
    [InlineData("2", "3")]
    public void ImpossibleSettings_ShouldFail(string replicas, string? minInSync)
    {
        var resolve = () => KafkaUtils.ResolveReplication(Config(replicas, minInSync), 3);
        resolve.Should().Throw<InvalidOperationException>();
    }
}
