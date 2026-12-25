using Emporion.Protos;

namespace Emporion.MarketMaker;

/// <summary>
///     The participants of one instrument. In every step one of them acts:
///     <list type="bullet">
///         <item>Market makers quote both sides and earn the spread (<see cref="MarketMakerAgent" />).</item>
///         <item>Noise traders buy or sell for reasons of their own, and give up waiting after a while.</item>
///         <item>Momentum traders follow the recent trades and so prolong a move.</item>
///         <item>Informed traders know the fair value and take quotes that are out of date.</item>
///     </list>
///     Nobody sets the price. The fair value stands for news; the market finds it through trading.
/// </summary>
/// <remarks>Depends only on the seed, the IDs and the trades that are reported. Not thread-safe.</remarks>
internal sealed class SimulatedMarket
{
    private const long NoiseAccounts = 2_000;
    private const long MomentumAccounts = 3_000;
    private const long InformedAccounts = 4_000;

    /// <summary>Without a trade for this many steps, traders look at the fair value instead.</summary>
    private const long LastPriceExpiry = 2_000;

    private readonly SimulatedInstrument _instrument;
    private readonly IOrderSink _sink;
    private readonly Func<long> _nextId;
    private readonly MarketMakerAgent[] _makers;
    private readonly SubmitOrderRequest _request;

    /// <summary>Limit orders of the noise traders by the step at which they are cancelled.</summary>
    private readonly PriorityQueue<(long Id, long Account), long> _expiring = new();

    private XorShift64 _random;
    private long _step;
    private double _drift;

    private long _lastTradeId = -1;
    private long _tradeLogId;
    private long _lastPrice;
    private long _lastTradeStep = long.MinValue / 2;
    private double _fastAverage;
    private double _slowAverage;

    public SimulatedMarket(SimulatedInstrument instrument, IOrderSink sink, Func<long> nextId, ulong seed)
    {
        _instrument = instrument;
        _sink = sink;
        _nextId = nextId;
        _random = new XorShift64(seed);
        _request = new SubmitOrderRequest { Symbol = instrument.Symbol };
        FairValue = _fastAverage = _slowAverage = instrument.StartPrice;
        _makers = [new MarketMakerAgent(this, 1_001, instrument), new MarketMakerAgent(this, 1_002, instrument)];
    }

    /// <summary>What the instrument is worth given all news. Only informed traders know it exactly.</summary>
    public double FairValue { get; private set; }

    public IReadOnlyList<MarketMakerAgent> Makers => _makers;

    /// <summary>One participant acts. It may decide to do nothing.</summary>
    public void Step()
    {
        _step++;
        MoveFairValue();

        while (_expiring.TryPeek(out var order, out var expiry) && expiry <= _step)
        {
            _expiring.Dequeue();
            Cancel(order.Id, order.Account); // as in reality it may have traded in the meantime
        }

        switch (_random.Next(0, 100))
        {
            case < 30:
                _makers[_random.Next(0, _makers.Length)].UpdateQuotes(FairValue, _step);
                break;
            case < 85:
                TradeOnNoise();
                break;
            case < 93:
                TradeOnMomentum();
                break;
            default:
                TradeOnInformation();
                break;
        }
    }

    /// <summary>Takes note of a trade the engine has reported for this instrument.</summary>
    /// <remarks>
    ///     After a crash the engine repeats trades with the same IDs. All orders of an instrument are in
    ///     one partition, so its trade IDs only grow and a repeat is easy to recognise.
    /// </remarks>
    public void OnTrade(in TradeMessage trade)
    {
        if (trade.LogId == _tradeLogId && trade.Id <= _lastTradeId) return;
        _tradeLogId = trade.LogId;
        _lastTradeId = trade.Id;

        if (_step - _lastTradeStep > LastPriceExpiry) _fastAverage = _slowAverage = trade.Price;
        _lastPrice = trade.Price;
        _lastTradeStep = _step;
        _fastAverage += 0.05 * (trade.Price - _fastAverage);
        _slowAverage += 0.005 * (trade.Price - _slowAverage);

        foreach (var maker in _makers)
        {
            if (trade.MakerAccountId == maker.Account) maker.OnFill(trade.MakerOrderId, trade.Quantity);
            if (trade.TakerAccountId == maker.Account) maker.OnFill(trade.TakerOrderId, trade.Quantity);
        }
    }

    /// <summary>Takes all orders out of the market, as an exchange does when a participant disconnects.</summary>
    public void CancelAll()
    {
        foreach (var maker in _makers) maker.CancelAll();
        while (_expiring.TryDequeue(out var order, out _)) Cancel(order.Id, order.Account);
    }

    internal long Place(
        long account, bool isBuy, long price, long quantity, OrderType type = OrderType.Limit)
    {
        _request.Id = _nextId();
        _request.AccountId = account;
        _request.Action = OrderAction.New;
        _request.OrderType = type;
        _request.Side = isBuy ? 1 : 2;
        _request.Price = price;
        _request.Quantity = quantity;
        _sink.Submit(_request);
        return _request.Id;
    }

    internal void Cancel(long orderId, long account)
    {
        _request.Id = orderId;
        _request.AccountId = account;
        _request.Action = OrderAction.Cancel;
        _request.OrderType = OrderType.Limit;
        _request.Side = 0;
        _request.Price = 0;
        _request.Quantity = 0;
        _sink.Submit(_request);
    }

    /// <summary>A random walk with phases in which news push the value in one direction.</summary>
    private void MoveFairValue()
    {
        if (_random.Next(0, 10_000) == 0) _drift = Symmetric() * 0.03 * _instrument.Volatility;

        FairValue += _drift + Symmetric() * _instrument.Volatility;
        var distance = FairValue - _instrument.StartPrice;
        if (Math.Abs(distance) <= _instrument.MaxMove) return;

        FairValue = _instrument.StartPrice + Math.Sign(distance) * _instrument.MaxMove;
        _drift = -_drift;
    }

    private void TradeOnNoise()
    {
        var account = NoiseAccounts + _random.Next(0, 50);
        var isBuy = _random.Next(0, 2) == 0;
        var quantity = NextQuantity();
        if (_random.Next(0, 100) < 45)
        {
            Place(account, isBuy, 0, quantity, OrderType.Market);
            return;
        }

        var distance = _random.Next(0, 8) * _instrument.LevelStep;
        var id = Place(account, isBuy, ReferencePrice + (isBuy ? -distance : distance), quantity);
        _expiring.Enqueue((id, account), _step + _random.Next(200, 5_000));
    }

    private void TradeOnMomentum()
    {
        var trend = _fastAverage - _slowAverage;
        if (Math.Abs(trend) < _instrument.HalfSpread) return;

        var isBuy = trend > 0;
        var limit = ReferencePrice + (isBuy ? 1 : -1) * _instrument.LevelStep;
        Place(MomentumAccounts + _random.Next(0, 10), isBuy, limit, NextQuantity(), OrderType.Ioc);
    }

    private void TradeOnInformation()
    {
        // The limit is the fair value itself, so the order only trades with a profit.
        var isBuy = FairValue > ReferencePrice;
        var limit = (long)(isBuy ? Math.Floor(FairValue) : Math.Ceiling(FairValue));
        if (Math.Abs(FairValue - ReferencePrice) < _instrument.HalfSpread) return;

        Place(InformedAccounts + _random.Next(0, 5), isBuy, limit, 5 * NextQuantity(), OrderType.Ioc);
    }

    private long ReferencePrice
        => _step - _lastTradeStep <= LastPriceExpiry ? _lastPrice : (long)Math.Round(FairValue);

    /// <summary>Mostly small orders and now and then a large one.</summary>
    internal long NextQuantity() => _random.Next(1, 11) * (_random.Next(0, 50) == 0 ? 10 : 1);

    /// <summary>Uniform in [-1, 1).</summary>
    private double Symmetric() => _random.NextDouble() * 2 - 1;
}
