namespace FalconFX.MatchingEngine;

/// <summary>Static definition of a tradable instrument: price band, risk limits and capacity.</summary>
/// <param name="PriceOffset">
///     Together with <paramref name="PriceDecimals" /> this turns ticks into the price people know:
///     (ticks + offset) / 10^decimals. Only used for display.
/// </param>
internal sealed record InstrumentDefinition(
    string Symbol,
    long MinPrice,
    long MaxPrice,
    long MaxOrderQuantity,
    long MaxNotionalValue,
    long MaxPriceDeviation,
    long PriceOffset,
    int PriceDecimals,
    int PoolSize = 500_000);

internal static class InstrumentCatalog
{
    /// <summary>Instrument assumed for in-process orders that carry no symbol.</summary>
    public const string DefaultSymbol = "EURUSD";

    public static readonly IReadOnlyList<InstrumentDefinition> All =
    [
        // One tick is one pip and 100 is 1.1000, so this is 1.0901 .. 1.1099.
        new(DefaultSymbol, 1, 199, 10_000, 10_000_000, 50, 10_900, 4),
        new("USDJPY", 10_000, 15_000, 10_000, 200_000_000, 500, 0, 2),
        // Scaled in $1 ticks ($50,000 .. $150,000 -> 100,001 levels <= 262,144).
        new("BTCUSD", 50_000, 150_000, 1_000, 200_000_000, 5_000, 0, 0)
    ];

    private static readonly HashSet<string> Symbols =
        [with(StringComparer.Ordinal), .. All.Select(i => i.Symbol)];

    public static bool Contains(string symbol) => Symbols.Contains(symbol);
}
