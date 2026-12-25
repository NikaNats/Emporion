using Emporion.MarketMaker;
using Emporion.MatchingEngine.Models;
using Emporion.MatchingEngine.Services;
using Emporion.Protos;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Unit;

/// <summary>Lets the simulated participants trade in the engine's real order book.</summary>
public class SimulatedMarketTests
{
    private const int Steps = 200_000;

    /// <summary>Executes orders like the engine and reports trades back some orders later.</summary>
    private sealed class Exchange : IOrderSink
    {
        private const int ReportDelay = 100;

        private readonly PreTradeRiskChecker _risk;
        private readonly Queue<(long At, TradeMessage Trade)> _reports = new();
        private readonly List<TradeMessage> _reported = [];
        private readonly Dictionary<long, long> _positions = [];
        private long _nextId;
        private long _submitted;

        public Exchange(string symbol, ulong seed)
        {
            var definition = InstrumentCatalog.All.Single(i => i.Symbol == symbol);
            Instrument = SimulatedInstrument.All.Single(i => i.Symbol == symbol);
            Book = new OrderBook(definition.MinPrice, definition.MaxPrice, 20_000);
            _risk = new PreTradeRiskChecker(
                definition.MaxOrderQuantity, definition.MaxNotionalValue, definition.MaxPriceDeviation);
            Market = new SimulatedMarket(Instrument, this, () => ++_nextId, seed);
        }

        public SimulatedInstrument Instrument { get; }
        public OrderBook Book { get; }
        public SimulatedMarket Market { get; }
        public List<long> Prices { get; } = [];
        public int Rejected { get; private set; }
        public int Cancelled { get; private set; }

        public long PositionOf(long account) => _positions.GetValueOrDefault(account);

        public void Step()
        {
            Market.Step();
            Report(_submitted);
        }

        /// <summary>After a crash the engine repeats trades that were already published.</summary>
        public void RepeatTrades(int count)
        {
            foreach (var trade in _reported.TakeLast(count).ToList()) Market.OnTrade(in trade);
        }

        public void ReportEverything() => Report(long.MaxValue);

        private void Report(long until)
        {
            while (_reports.TryPeek(out var next) && next.At <= until)
            {
                _reports.Dequeue();
                _reported.Add(next.Trade);
                Market.OnTrade(in next.Trade);
            }
        }

        public void Submit(SubmitOrderRequest request)
        {
            _submitted++;
            if (request.Action == OrderAction.Cancel)
            {
                if (Book.CancelOrder(request.Id, request.AccountId)) Cancelled++;
                return;
            }

            var order = new Order(request.Id, (OrderSide)request.Side, request.Price, request.Quantity,
                request.AccountId, request.Symbol, (OrderExecutionType)request.OrderType);
            var reference = Book.LastTradedPrice != -1 ? Book.LastTradedPrice : order.Price;
            if (_risk.ValidateOrder(in order, reference) != RiskCheckResult.Passed ||
                Book.ProcessOrder(order, trade => OnTrade(in trade, order.Side), 1) != OrderResult.Success)
                Rejected++;
        }

        private void OnTrade(in Trade trade, OrderSide takerSide)
        {
            Prices.Add(trade.Price);
            var bought = takerSide == OrderSide.Buy ? trade.Quantity : -trade.Quantity;
            _positions[trade.TakerAccountId] = PositionOf(trade.TakerAccountId) + bought;
            _positions[trade.MakerAccountId] = PositionOf(trade.MakerAccountId) - bought;
            _reports.Enqueue((_submitted + ReportDelay, new TradeMessage
            {
                Id = Prices.Count,
                Symbol = Instrument.Symbol, Price = trade.Price, Quantity = trade.Quantity,
                MakerOrderId = trade.MakerOrderId, TakerOrderId = trade.TakerOrderId,
                MakerAccountId = trade.MakerAccountId, TakerAccountId = trade.TakerAccountId
            }));
        }
    }

    public static TheoryData<string> Symbols => [.. SimulatedInstrument.All.Select(i => i.Symbol)];

    [Theory]
    [MemberData(nameof(Symbols))]
    public void Market_ShouldLookLikeAMarket(string symbol)
    {
        var exchange = new Exchange(symbol, seed: 42);
        var bids = new BookLevel[10];
        var asks = new BookLevel[10];
        int samples = 0, deep = 0;
        double spreads = 0, distances = 0;

        for (var step = 0; step < Steps; step++)
        {
            exchange.Step();
            if (step < 1_000 || step % 10 != 0) continue;

            samples++;
            var bidLevels = exchange.Book.CopyDepth(OrderSide.Buy, bids);
            var askLevels = exchange.Book.CopyDepth(OrderSide.Sell, asks);
            if (bidLevels < 5 || askLevels < 5) continue;

            deep++;
            Assert.True(bids[0].Price < asks[0].Price);
            spreads += asks[0].Price - bids[0].Price;
            distances += Math.Abs((asks[0].Price + bids[0].Price) / 2.0 - exchange.Market.FairValue);
        }

        var halfSpread = exchange.Instrument.HalfSpread;
        var levelStep = exchange.Instrument.LevelStep;
        TestContext.Current.TestOutputHelper?.WriteLine(
            $"{symbol}: {exchange.Prices.Count} trades from {exchange.Prices.Min()} to {exchange.Prices.Max()}, " +
            $"spread {spreads / deep:F2}, distance from fair value {distances / deep:F2}, " +
            $"{exchange.Cancelled} cancelled, {(double)deep / samples:P1} deep");

        exchange.Rejected.Should().Be(0);
        exchange.Cancelled.Should().BeGreaterThan(Steps / 10);
        exchange.Prices.Count.Should().BeGreaterThan(Steps / 10);
        ((double)deep / samples).Should().BeGreaterThan(0.95, "both sides are almost always quoted");
        (spreads / deep).Should().BeInRange(1, 2 * halfSpread + 2 * levelStep);
        (distances / deep).Should().BeLessThan(2 * halfSpread + 2 * levelStep, "trading finds the fair value");
        (exchange.Prices.Max() - exchange.Prices.Min()).Should().BeGreaterThan(
            10 * (long)Math.Ceiling(halfSpread), "the price moves by many spreads");
    }

    [Theory]
    [MemberData(nameof(Symbols))]
    public void MarketMakers_ShouldKnowAndLimitTheirInventory(string symbol)
    {
        var exchange = new Exchange(symbol, seed: 7);
        long highest = 0;
        for (var step = 0; step < Steps; step++)
        {
            exchange.Step();
            foreach (var maker in exchange.Market.Makers)
                highest = Math.Max(highest, Math.Abs(maker.Inventory));
        }

        exchange.ReportEverything();

        // At the limit the quotes of that side go, but those that still rest can be filled.
        highest.Should().BeLessThan(2 * MarketMakerAgent.MaxInventory);
        foreach (var maker in exchange.Market.Makers)
            maker.Inventory.Should().Be(exchange.PositionOf(maker.Account));
    }

    [Fact]
    public void RepeatedTrades_ShouldNotCountTwice()
    {
        var exchange = new Exchange("EURUSD", seed: 7);
        for (var step = 0; step < 20_000; step++)
        {
            exchange.Step();
            if (step % 5_000 == 0) exchange.RepeatTrades(500);
        }

        exchange.ReportEverything();

        foreach (var maker in exchange.Market.Makers)
            maker.Inventory.Should().Be(exchange.PositionOf(maker.Account));
    }

    [Theory]
    [MemberData(nameof(Symbols))]
    public void CancelAll_ShouldLeaveAnEmptyBook(string symbol)
    {
        // This also shows that no order was forgotten on the way, so the book cannot fill up.
        var exchange = new Exchange(symbol, seed: 3);
        for (var step = 0; step < Steps; step++) exchange.Step();
        exchange.Book.GetDepths().BidCount.Should().BePositive();

        exchange.Market.CancelAll();

        exchange.Book.GetDepths().Should().Be((0, 0));
    }

    [Fact]
    public void SameSeed_ShouldGiveTheSameMarket()
    {
        long[] Run(ulong seed)
        {
            var exchange = new Exchange("BTCUSD", seed);
            for (var step = 0; step < 20_000; step++) exchange.Step();
            return [.. exchange.Prices];
        }

        Run(5).Should().Equal(Run(5));
        Run(5).Should().NotEqual(Run(6));
    }

    [Fact]
    public void Instruments_ShouldBeAcceptedByTheEngineAfterEveryRestart()
    {
        foreach (var simulated in SimulatedInstrument.All)
        {
            var definition = InstrumentCatalog.All.Single(i => i.Symbol == simulated.Symbol);
            var quotes = (long)Math.Ceiling(8 * simulated.HalfSpread) + 8 * simulated.LevelStep;

            // The last trade can be at one end of the range when the next run begins in the middle.
            (simulated.MaxMove + 2 * quotes).Should().BeLessThanOrEqualTo(
                definition.MaxPriceDeviation, simulated.Symbol);
            (simulated.StartPrice - simulated.MaxMove - quotes).Should().BeGreaterThanOrEqualTo(definition.MinPrice);
            (simulated.StartPrice + simulated.MaxMove + quotes).Should().BeLessThanOrEqualTo(definition.MaxPrice);
        }
    }
}
