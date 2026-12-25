using Confluent.Kafka;
using Emporion.ServiceDefaults;
using FluentAssertions;
using Microsoft.Extensions.Configuration;

namespace Emporion.MatchingEngine.Tests.Unit;

public class KafkaSecurityTests
{
    private static ProducerConfig Apply(params (string Key, string Value)[] settings)
        => new ProducerConfig().ApplyKafkaSecurity(new ConfigurationBuilder()
            .AddInMemoryCollection(settings.ToDictionary(s => s.Key, s => (string?)s.Value))
            .Build());

    [Fact]
    public void WithoutSettings_ShouldLeaveTheClientUnchanged()
        => Apply().SecurityProtocol.Should().BeNull();

    [Fact]
    public void LibrdkafkaSpellings_ShouldBeAccepted()
    {
        var config = Apply(
            ("Kafka:SecurityProtocol", "SASL_SSL"),
            ("Kafka:SaslMechanism", "SCRAM-SHA-512"),
            ("Kafka:SaslUsername", "svc"),
            ("Kafka:SaslPassword", "test-only-value"));

        config.SecurityProtocol.Should().Be(SecurityProtocol.SaslSsl);
        config.SaslMechanism.Should().Be(SaslMechanism.ScramSha512);
    }

    [Theory]
    [InlineData("Kafka:SaslUsername", "svc")] // credentials without a protocol
    [InlineData("Kafka:SecurityProtocol", "SASL_SSL")] // SASL without credentials
    [InlineData("Kafka:SecurityProtocol", "tls-please")]
    [InlineData("Kafka:SecurityProtocol", "3")]
    public void IncompleteOrUnknownSettings_ShouldFailClosed(string key, string value)
    {
        var apply = () => Apply((key, value));

        apply.Should().Throw<InvalidOperationException>();
    }
}
