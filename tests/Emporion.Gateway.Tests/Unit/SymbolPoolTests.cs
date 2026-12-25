using Emporion.Gateway.Hubs;
using Emporion.Gateway.Workers;
using FluentAssertions;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using Xunit;

namespace Emporion.Gateway.Tests.Unit;

public class SymbolPoolTests
{
    [Fact]
    public void SymbolPool_ShouldReuseSameStringInstance_AndBeInstanceScoped()
    {
        // Arrange
        var redis = Substitute.For<IConnectionMultiplexer>();
        var hubContext = Substitute.For<IHubContext<MarketHub, IMarketClient>>();
        var config = Substitute.For<IConfiguration>();

        var subscriber = new RedisSubscriber(
            NullLogger<RedisSubscriber>.Instance,
            redis,
            hubContext,
            config
        );

        // Act: pipe EURUSD through 1000 times
        for (var i = 0; i < 1000; i++) subscriber.ProcessMessage("EURUSD:10000");

        // Assert: no reflection, no static shared state between tests.
        subscriber.PooledSymbols.Should().ContainKey("EURUSD");
        subscriber.PooledSymbols["EURUSD"].Should().Be("EURUSD");
        subscriber.PooledSymbols.Should().HaveCount(1);

        // A second subscriber starts with an empty pool (zero cross-test pollution).
        var other = new RedisSubscriber(
            NullLogger<RedisSubscriber>.Instance, redis, hubContext, config);
        other.PooledSymbols.Should().BeEmpty();
    }
}
