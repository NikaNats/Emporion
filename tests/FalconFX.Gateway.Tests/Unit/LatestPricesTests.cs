using FalconFX.Gateway.Hubs;
using FluentAssertions;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace FalconFX.Gateway.Tests.Unit;

public class LatestPricesTests
{
    [Fact]
    public void StoredPrice_ShouldNotReplaceALiveOne()
    {
        var prices = new LatestPrices();

        prices.Update("EURUSD", 105);
        prices.Add("EURUSD", 100).Should().BeFalse();
        prices.Add("USDJPY", 12_000).Should().BeTrue();
        prices.Update("USDJPY", 12_001);

        prices.All.Should().BeEquivalentTo(new Dictionary<string, long> { ["EURUSD"] = 105, ["USDJPY"] = 12_001 });
    }

    [Fact]
    public async Task NewClient_ShouldReceiveTheLatestPricesAtOnce()
    {
        var prices = new LatestPrices();
        prices.Update("EURUSD", 105);
        var caller = Substitute.For<IMarketClient>();
        var clients = Substitute.For<IHubCallerClients<IMarketClient>>();
        clients.Caller.Returns(caller);
        using var hub = new MarketHub(NullLogger<MarketHub>.Instance, prices)
        {
            Clients = clients, Context = Substitute.For<HubCallerContext>()
        };

        await hub.OnConnectedAsync();

        await caller.Received(1).ReceiveMarketUpdate("EURUSD", 105);
    }
}
