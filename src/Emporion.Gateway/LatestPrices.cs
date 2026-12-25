using System.Collections.Concurrent;

namespace Emporion.Gateway;

/// <summary>
///     Newest price per symbol, so a client that connects while the market is quiet sees prices at
///     once instead of waiting for the next trade.
/// </summary>
public sealed class LatestPrices
{
    /// <summary>Stops unexpected channel content from growing memory without limit.</summary>
    private const int MaxSymbols = 10_000;

    private readonly ConcurrentDictionary<string, long> _prices = new(StringComparer.Ordinal);
    private int _count;

    public IEnumerable<KeyValuePair<string, long>> All => _prices;

    public void Update(string symbol, long price)
    {
        if (_prices.ContainsKey(symbol) || !Add(symbol, price)) _prices[symbol] = price;
    }

    /// <summary>Adds a stored price unless a live update was faster.</summary>
    public bool Add(string symbol, long price)
    {
        if (Volatile.Read(ref _count) >= MaxSymbols || !_prices.TryAdd(symbol, price)) return false;

        Interlocked.Increment(ref _count);
        return true;
    }
}
