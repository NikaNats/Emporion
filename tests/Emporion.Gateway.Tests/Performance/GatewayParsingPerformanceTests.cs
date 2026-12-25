using System.Diagnostics;
using Emporion.Gateway.Hubs;
using Emporion.Gateway.Workers;
using FluentAssertions;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using Xunit;

namespace Emporion.Gateway.Tests.Performance;

public class GatewayParsingPerformanceTests
{
    [Fact]
    public void ProcessMessage_500ThousandMessages_ShouldParseUnder300Milliseconds()
    {
        // Arrange
        var redis = Substitute.For<IConnectionMultiplexer>();
        var hubContext = Substitute.For<IHubContext<MarketHub, IMarketClient>>();
        var clientProxy = Substitute.For<IMarketClient>();
        var config = Substitute.For<IConfiguration>();

        hubContext.Clients.All.Returns(clientProxy);

        var subscriber = new RedisSubscriber(
            NullLogger<RedisSubscriber>.Instance,
            redis,
            hubContext,
            config
        );

        // Compiled delegate over the internal parser: no reflection in the hot loop
        Action<RedisValue> processMessage = subscriber.ProcessMessage;

        RedisValue payload = "EURUSD:10550";

        // Warmup (JIT compilation)
        processMessage(payload);

        // Best of up to 10: a full-solution run executes Docker-hosted integration tests in
        // parallel, so transient CPU contention can inflate any single measurement. The
        // algorithm must be capable of the target on at least one uncontended attempt.
        var bestMs = long.MaxValue;
        for (var attempt = 0; attempt < 10 && bestMs >= 300; attempt++)
        {
            var sw = Stopwatch.StartNew();
            for (var i = 0; i < 500_000; i++) processMessage(payload);
            sw.Stop();
            bestMs = Math.Min(bestMs, sw.ElapsedMilliseconds);
        }

        bestMs.Should().BeLessThan(300,
            $"500,000 Span parses took {bestMs}ms at best across 10 attempts");
    }
}
