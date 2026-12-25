using System.Collections.Concurrent;
using Emporion.Protos;

namespace Emporion.Gateway;

/// <summary>All orders that rest at one price.</summary>
public sealed record BookLevelView(long Price, long Quantity);

/// <summary>How to show and check integer prices: (price + offset) / 10^decimals.</summary>
public sealed record PriceFormatView(long Offset, int Decimals, long MinPrice, long MaxPrice);

/// <summary>The best prices of an order book, best first on both sides.</summary>
/// <param name="Epoch">Grows when the engine restarts, and <paramref name="Sequence" /> starts again.</param>
/// <param name="Sequence">Grows by one with every book of this symbol that the engine publishes.</param>
/// <param name="Timestamp">When the engine read the book, in Unix milliseconds.</param>
/// <param name="PriceFormat">Null when the engine is older than this field.</param>
public sealed record OrderBookView(
    string Symbol,
    long LastPrice,
    IReadOnlyList<BookLevelView> Bids,
    IReadOnlyList<BookLevelView> Asks,
    long Epoch,
    long Sequence,
    long Timestamp,
    PriceFormatView? PriceFormat)
{
    public static OrderBookView From(OrderBookDepth depth) => new(
        depth.Symbol, depth.LastPrice, [.. depth.Bids.Select(From)], [.. depth.Asks.Select(From)],
        depth.Epoch, depth.Sequence, depth.Timestamp,
        depth.PriceFormat is { } f ? new PriceFormatView(f.Offset, f.Decimals, f.MinPrice, f.MaxPrice) : null);

    private static BookLevelView From(PriceLevel level) => new(level.Price, level.Quantity);
}

/// <summary>Newest order book per symbol, for clients that have just connected.</summary>
public sealed class LatestBooks
{
    private readonly ConcurrentDictionary<string, OrderBookView> _books = new(StringComparer.Ordinal);

    public IEnumerable<OrderBookView> All => _books.Values;

    public void Update(OrderBookView book) => _books[book.Symbol] = book;
}
