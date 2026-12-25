namespace FalconFX.MarketMaker;

/// <summary>
///     Offers to buy and to sell at the same time, on several price levels around the price it believes
///     in. When that price moves, it cancels the quotes that are no longer right and places new ones.
///     When it has bought too much it lowers its prices, so that others buy from it, and the reverse.
/// </summary>
internal sealed class MarketMakerAgent(SimulatedMarket market, long account, SimulatedInstrument instrument)
{
    public const int Levels = 5;
    public const long MaxInventory = 2_000;

    /// <summary>Quotes are renewed after this many steps, in case the report of a fill was missed.</summary>
    private const long MaxQuoteAge = 20_000;

    /// <summary>A fill may be reported this many steps after its quote was cancelled.</summary>
    private const long LateFillWindow = 50_000;

    private sealed record Quote(long Id, bool IsBuy, long Price, long PlacedAt)
    {
        public long Remaining { get; set; }
    }

    private readonly List<Quote> _quotes = [];
    private readonly Dictionary<long, Quote> _quotesById = [];
    private readonly Queue<(Quote Quote, long ForgetAt)> _finished = new();

    /// <summary>What it believes the price is. It learns about news a little later than others.</summary>
    private double _belief = instrument.StartPrice;

    public long Account { get; } = account;

    /// <summary>Bought minus sold.</summary>
    public long Inventory { get; private set; }

    public void UpdateQuotes(double fairValue, long step)
    {
        while (_finished.TryPeek(out var finished) && finished.ForgetAt <= step)
            _quotesById.Remove(_finished.Dequeue().Quote.Id);

        _belief += 0.3 * (fairValue - _belief);

        // At the limit the whole ladder has moved by three spreads.
        var center = _belief - 6 * instrument.HalfSpread * Inventory / MaxInventory;
        var bestBid = (long)Math.Floor((center - instrument.HalfSpread) / instrument.LevelStep) * instrument.LevelStep;
        var bestAsk = (long)Math.Ceiling((center + instrument.HalfSpread) / instrument.LevelStep) * instrument.LevelStep;

        // Cancels go first, otherwise a new bid could meet an old ask of its own.
        for (var i = _quotes.Count - 1; i >= 0; i--)
        {
            var quote = _quotes[i];
            var distance = quote.IsBuy ? bestBid - quote.Price : quote.Price - bestAsk;
            var isWanted = distance >= 0 && distance < Levels * instrument.LevelStep && MayTrade(quote.IsBuy);
            if (quote.Remaining > 0 && isWanted && step - quote.PlacedAt < MaxQuoteAge) continue;

            if (quote.Remaining > 0) market.Cancel(quote.Id, Account);
            _quotes.RemoveAt(i);
            _finished.Enqueue((quote, step + LateFillWindow));
        }

        for (var level = 0; level < Levels; level++)
        {
            Place(true, bestBid - level * instrument.LevelStep, level, step);
            Place(false, bestAsk + level * instrument.LevelStep, level, step);
        }
    }

    public void OnFill(long orderId, long quantity)
    {
        if (!_quotesById.TryGetValue(orderId, out var quote)) return; // from an earlier run

        quote.Remaining -= quantity;
        Inventory += quote.IsBuy ? quantity : -quantity;
    }

    public void CancelAll()
    {
        foreach (var quote in _quotes) market.Cancel(quote.Id, Account);
        _quotes.Clear();
    }

    private bool MayTrade(bool isBuy) => isBuy ? Inventory < MaxInventory : Inventory > -MaxInventory;

    /// <summary>Keeps a quote that is already there, because a new one would lose its place in the queue.</summary>
    private void Place(bool isBuy, long price, int level, long step)
    {
        if (!MayTrade(isBuy) || _quotes.Exists(q => q.IsBuy == isBuy && q.Price == price)) return;

        var quantity = 20 * (level + 1) + market.NextQuantity(); // more where a trade is less likely
        var quote = new Quote(market.Place(Account, isBuy, price, quantity), isBuy, price, step)
        {
            Remaining = quantity
        };
        _quotes.Add(quote);
        _quotesById.Add(quote.Id, quote);
    }
}
