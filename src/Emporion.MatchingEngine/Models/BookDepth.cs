namespace Emporion.MatchingEngine.Models;

/// <summary>What the market sees of an order book: the best prices and how much is offered there.</summary>
internal sealed record BookDepth(string Symbol, long LastPrice, BookLevel[] Bids, BookLevel[] Asks)
{
    public const int Levels = 10;

    public static BookDepth Of(string symbol, OrderBook book) => new(
        symbol, book.LastTradedPrice, Copy(book, OrderSide.Buy), Copy(book, OrderSide.Sell));

    private static BookLevel[] Copy(OrderBook book, OrderSide side)
    {
        Span<BookLevel> levels = stackalloc BookLevel[Levels];
        return levels[..book.CopyDepth(side, levels)].ToArray();
    }

    public bool ShowsTheSameAs(BookDepth? other)
        => other is not null && LastPrice == other.LastPrice &&
           Bids.AsSpan().SequenceEqual(other.Bids) && Asks.AsSpan().SequenceEqual(other.Asks);
}
