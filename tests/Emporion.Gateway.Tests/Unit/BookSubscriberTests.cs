using Emporion.Gateway.Hubs;
using Emporion.Gateway.Workers;
using Emporion.Protos;
using FluentAssertions;
using Google.Protobuf;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using Xunit;

namespace Emporion.Gateway.Tests.Unit;

public class BookSubscriberTests
{
    private readonly LatestBooks _latest = new();
    private readonly BookSubscriber _subscriber;

    public BookSubscriberTests()
        => _subscriber = new BookSubscriber(
            NullLogger<BookSubscriber>.Instance,
            Substitute.For<IConnectionMultiplexer>(),
            Substitute.For<IHubContext<MarketHub, IMarketClient>>(),
            _latest);

    private static byte[] Book(string symbol, long bid) => new OrderBookDepth
    {
        Symbol = symbol,
        LastPrice = 100,
        Bids = { new PriceLevel { Price = bid, Quantity = 5 }, new PriceLevel { Price = bid - 1, Quantity = 7 } },
        Asks = { new PriceLevel { Price = bid + 2, Quantity = 3 } },
        Epoch = 7,
        Sequence = 3,
        Timestamp = 1_000,
        PriceFormat = new PriceFormat { Offset = 10_900, Decimals = 4, MinPrice = 1, MaxPrice = 199 }
    }.ToByteArray();

    [Fact]
    public void ProcessMessage_ShouldKeepTheNewestBookOfEverySymbol()
    {
        _subscriber.ProcessMessage(Book("EURUSD", 99));
        _subscriber.ProcessMessage(Book("USDJPY", 12_500));
        _subscriber.ProcessMessage(Book("EURUSD", 98));

        _latest.All.Should().HaveCount(2);
        _latest.All.Single(b => b.Symbol == "EURUSD").Should().BeEquivalentTo(new OrderBookView(
            "EURUSD", 100, [new BookLevelView(98, 5), new BookLevelView(97, 7)], [new BookLevelView(100, 3)],
            7, 3, 1_000, new PriceFormatView(10_900, 4, 1, 199)));
    }

    [Fact]
    public void ProcessMessage_ShouldIgnoreWhatIsNotABook()
    {
        _subscriber.ProcessMessage(RedisValue.Null);
        _subscriber.ProcessMessage("EURUSD:100");
        _subscriber.ProcessMessage(new OrderBookDepth().ToByteArray());

        _latest.All.Should().BeEmpty();
    }

    [Fact]
    public async Task NewClient_ShouldReceiveTheLatestBooksAtOnce()
    {
        _subscriber.ProcessMessage(Book("EURUSD", 99));
        var client = Substitute.For<IMarketClient>();
        var clients = Substitute.For<IHubCallerClients<IMarketClient>>();
        clients.Caller.Returns(client);
        var hub = new MarketHub(NullLogger<MarketHub>.Instance, new LatestPrices(), _latest)
        {
            Context = Substitute.For<HubCallerContext>(),
            Clients = clients
        };

        await hub.OnConnectedAsync();

        await client.Received(1).ReceiveOrderBook(_latest.All.Single());
    }
}
