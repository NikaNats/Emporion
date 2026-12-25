using Emporion.MarketMaker;
using Emporion.MatchingEngine;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;
using Emporion.ServiceDefaults;

namespace Emporion.Benchmarks;

/// <summary>One order or cancel of the simulated participants.</summary>
internal readonly record struct FlowMessage(
    long Id,
    long AccountId,
    long Price,
    long Quantity,
    string Symbol,
    OrderAction Action,
    OrderSide Side,
    OrderExecutionType ExecutionType)
{
    public Order ToOrder() => new(Id, Side, Price, Quantity, AccountId, Symbol, ExecutionType);
}

/// <summary>
///     Records what MarketMaker's participants send while they trade with each other in real order books:
///     quotes, limit, market and IOC orders, and cancels, for all instruments. Always the same for the
///     same number of messages.
/// </summary>
internal sealed class SimulatedFlow : IOrderSink
{
    /// <summary>Trades are reported to the participants after this many further messages.</summary>
    private const int ReportDelay = 100;

    /// <summary>IDs carry the time, as if 10,000 messages were sent per second.</summary>
    private const int MessagesPerMillisecond = 10;

    private readonly FlowMessage[] _messages;
    private readonly Dictionary<string, OrderBook> _books;
    private readonly Queue<(int At, TradeMessage Trade)> _reports = new();
    private int _count;
    private long _tradeId;

    private SimulatedFlow(int count)
    {
        _messages = new FlowMessage[count];
        _books = InstrumentCatalog.All.ToDictionary(i => i.Symbol, i => new OrderBook(i.MinPrice, i.MaxPrice));
    }

    public static FlowMessage[] Record(int count) => Record(count, out _);

    /// <param name="trades">How many trades the messages cause.</param>
    public static FlowMessage[] Record(int count, out long trades)
    {
        var flow = new SimulatedFlow(count);
        var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds();
        var ids = new SnowflakeIdGenerator(0, () => start + flow._count / MessagesPerMillisecond);
        var markets = SimulatedInstrument.All
            .Select((instrument, i) => (instrument.Symbol, Market: new SimulatedMarket(
                instrument, flow, ids.NextId, 42 + (ulong)i * 7919)))
            .ToDictionary(m => m.Symbol, m => m.Market);

        while (flow._count < count)
        {
            foreach (var (_, market) in markets) market.Step();
            while (flow._reports.TryPeek(out var report) && report.At <= flow._count)
            {
                flow._reports.Dequeue();
                markets[report.Trade.Symbol].OnTrade(in report.Trade);
            }
        }

        trades = flow._tradeId;
        return flow._messages;
    }

    public void Submit(SubmitOrderRequest order)
    {
        if (_count == _messages.Length) return;

        var message = new FlowMessage(order.Id, order.AccountId, order.Price, order.Quantity,
            _books.Keys.First(s => s == order.Symbol), order.Action, (OrderSide)order.Side,
            (OrderExecutionType)order.OrderType);
        _messages[_count++] = message;

        var book = _books[message.Symbol];
        if (message.Action == OrderAction.Cancel) book.CancelOrder(message.Id, message.AccountId);
        else book.ProcessOrder(message.ToOrder(), trade => Report(message.Symbol, in trade), 1);
    }

    private void Report(string symbol, in Trade trade)
        => _reports.Enqueue((_count + ReportDelay, new TradeMessage
        {
            Id = ++_tradeId, Symbol = symbol, Price = trade.Price, Quantity = trade.Quantity,
            MakerOrderId = trade.MakerOrderId, TakerOrderId = trade.TakerOrderId,
            MakerAccountId = trade.MakerAccountId, TakerAccountId = trade.TakerAccountId
        }));
}
