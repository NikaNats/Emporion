using Emporion.MatchingEngine.Models;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using Order = Emporion.MatchingEngine.Models.Order;
using static Emporion.MatchingEngine.Tests.EngineTestHelpers;

namespace Emporion.MatchingEngine.Tests.Unit;

/// <summary>Order book depth and the price limit of market orders, as the running engine applies them.</summary>
public class MarketDataTests
{
    private static Order Order(long id, OrderSide side, long price, long quantity,
        OrderExecutionType type = OrderExecutionType.Limit)
        => new(id, side, price, quantity, accountId: id, symbol: "USDJPY", executionType: type);

    [Fact]
    public async Task Depth_ShouldAddUpTheOrdersOfEachPrice()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        await engine.StartAsync(CancellationToken.None);
        await engine.SubmitAsync(Order(1, OrderSide.Buy, 12_000, 5));
        await engine.SubmitAsync(Order(2, OrderSide.Buy, 12_000, 7));
        await engine.SubmitAsync(Order(3, OrderSide.Buy, 11_990, 1));
        await engine.SubmitAsync(Order(4, OrderSide.Sell, 12_010, 9));
        await engine.SubmitAsync(Order(5, OrderSide.Sell, 12_000, 6)); // takes 5 + 1

        var books = await engine.CaptureDepthAsync(TestContext.Current.CancellationToken).WaitAsync(WaitLimit, TestContext.Current.CancellationToken);

        books.Select(b => b.Symbol).Should().BeEquivalentTo(InstrumentCatalog.All.Select(i => i.Symbol));
        var book = books.Single(b => b.Symbol == "USDJPY");
        book.LastPrice.Should().Be(12_000);
        book.Bids.Should().Equal(new BookLevel(12_000, 6), new BookLevel(11_990, 1));
        book.Asks.Should().Equal(new BookLevel(12_010, 9));
        books.Single(b => b.Symbol == "EURUSD").Bids.Should().BeEmpty();

        var message = DepthPublisher.ToMessage(book, epoch: 7, sequence: 3, timestamp: 1_000);
        message.Bids.Select(l => (l.Price, l.Quantity)).Should().Equal((12_000, 6), (11_990, 1));
        (message.Epoch, message.Sequence, message.Timestamp).Should().Be((7, 3, 1_000));
        await engine.StopAsync(CancellationToken.None);
    }

    [Theory]
    [InlineData("EURUSD", 100, "1.1")]
    [InlineData("USDJPY", 12_500, "125")]
    [InlineData("BTCUSD", 100_000, "100000")]
    public void Depth_ShouldSayHowToShowItsPrices(string symbol, long ticks, string expected)
    {
        var format = DepthPublisher.ToMessage(new BookDepth(symbol, ticks, [], []), 1, 1, 1).PriceFormat;

        ((ticks + format.Offset) / (decimal)Math.Pow(10, format.Decimals)).Should().Be(decimal.Parse(expected, System.Globalization.CultureInfo.InvariantCulture));
        ticks.Should().BeInRange(format.MinPrice, format.MaxPrice);
    }

    [Fact]
    public async Task PublishedBooks_ShouldBeNumberedPerSymbolEvenWhenRedisFails()
    {
        var messages = new System.Collections.Concurrent.ConcurrentQueue<Protos.OrderBookDepth>();
        var subscriber = Substitute.For<ISubscriber>();
        subscriber.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>()).Returns(call =>
        {
            messages.Enqueue(Protos.OrderBookDepth.Parser.ParseFrom((byte[])call.Arg<RedisValue>()!));
            return messages.Count == 2 ? Task.FromException<long>(new RedisException("gone")) : Task.FromResult(1L);
        });
        var redis = Substitute.For<IConnectionMultiplexer>();
        redis.GetSubscriber().Returns(subscriber);
        using var engine = CreateEngine(new FakeTradeProducer());
        await engine.StartAsync(CancellationToken.None);
        using var publisher = new DepthPublisher(engine, redis, NullLogger<DepthPublisher>.Instance);
        await publisher.StartAsync(CancellationToken.None);

        for (var price = 12_000; messages.Count(m => m.Symbol == "USDJPY") < 4; price++)
        {
            await engine.SubmitAsync(Order(price, OrderSide.Buy, price, 1));
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }

        await publisher.StopAsync(CancellationToken.None);
        await engine.StopAsync(CancellationToken.None);
        messages.Select(m => m.Epoch).Distinct().Should().ContainSingle().Which.Should().BePositive();
        messages.Should().OnlyContain(m => m.Timestamp >= m.Epoch);
        foreach (var symbol in messages.GroupBy(m => m.Symbol))
            symbol.Select(m => m.Sequence).Should().Equal(Enumerable.Range(1, symbol.Count()).Select(i => (long)i));
    }

    [Fact]
    public async Task Depth_ShouldBeCancelledWhenTheEngineHasStopped()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        await engine.StartAsync(CancellationToken.None);
        await engine.StopAsync(CancellationToken.None);

        var capture = async () =>
            await engine.CaptureDepthAsync(TestContext.Current.CancellationToken).WaitAsync(WaitLimit, TestContext.Current.CancellationToken);

        await capture.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task MarketOrder_ShouldNotTradeFarAwayFromTheBestPrice()
    {
        var trades = new System.Collections.Concurrent.ConcurrentQueue<Protos.TradeExecuted>();
        using var engine = CreateEngine(new FakeTradeProducer { Trades = trades });
        await engine.StartAsync(CancellationToken.None);
        await engine.SubmitAsync(Order(1, OrderSide.Sell, 12_400, 1));
        await engine.SubmitAsync(Order(2, OrderSide.Buy, 12_400, 1));
        await engine.SubmitAsync(Order(3, OrderSide.Sell, 12_900, 5)); // was near the market once
        await engine.SubmitAsync(Order(7, OrderSide.Sell, 12_600, 5)); // will be exactly at the limit
        await engine.SubmitAsync(Order(4, OrderSide.Sell, 12_000, 1));
        await engine.SubmitAsync(Order(5, OrderSide.Buy, 12_000, 1));
        await engine.SubmitAsync(Order(6, OrderSide.Sell, 12_100, 5));
        trades.Clear();

        var ack = await engine.SubmitAsync(Order(8, OrderSide.Buy, 0, 20, OrderExecutionType.Market));

        ack.Accepted.Should().BeTrue();
        ack.FilledQuantity.Should().Be(10);
        ack.RestingQuantity.Should().Be(0);
        await engine.StopAsync(CancellationToken.None);
        trades.Select(t => t.Price).Should().Equal(12_100, 12_600);
    }
}
