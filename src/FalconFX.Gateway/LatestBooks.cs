using System.Collections.Concurrent;
using FalconFX.Protos;

namespace FalconFX.Gateway;

/// <summary>All orders that rest at one price.</summary>
public sealed record BookLevelView(long Price, long Quantity);

/// <summary>The best prices of an order book, best first on both sides.</summary>
public sealed record OrderBookView(
    string Symbol, long LastPrice, IReadOnlyList<BookLevelView> Bids, IReadOnlyList<BookLevelView> Asks)
{
    public static OrderBookView From(OrderBookDepth depth) => new(
        depth.Symbol, depth.LastPrice, [.. depth.Bids.Select(From)], [.. depth.Asks.Select(From)]);

    private static BookLevelView From(PriceLevel level) => new(level.Price, level.Quantity);
}

/// <summary>Newest order book per symbol, for clients that have just connected.</summary>
public sealed class LatestBooks
{
    private readonly ConcurrentDictionary<string, OrderBookView> _books = new(StringComparer.Ordinal);

    public IEnumerable<OrderBookView> All => _books.Values;

    public void Update(OrderBookView book) => _books[book.Symbol] = book;
}
