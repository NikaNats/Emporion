namespace FalconFX.MatchingEngine;

/// <summary>Static definition of a tradable instrument: price band, risk limits and capacity.</summary>
internal sealed record InstrumentDefinition(
    string Symbol,
    long MinPrice,
    long MaxPrice,
    long MaxOrderQuantity,
    long MaxNotionalValue,
    long MaxPriceDeviation,
    int PoolSize = 500_000);

internal static class InstrumentCatalog
{
    /// <summary>Instrument assumed for in-process orders that carry no symbol.</summary>
    public const string DefaultSymbol = "EURUSD";

    public static readonly IReadOnlyList<InstrumentDefinition> All =
    [
        new(DefaultSymbol, 90, 110, 10_000, 10_000_000, 10),
        new("USDJPY", 10_000, 15_000, 10_000, 200_000_000, 500),
        // Scaled in $1 ticks ($50,000 .. $150,000 -> 100,001 levels <= 262,144).
        new("BTCUSD", 50_000, 150_000, 1_000, 200_000_000, 5_000)
    ];

    private static readonly HashSet<string> Symbols =
        [with(StringComparer.Ordinal), .. All.Select(i => i.Symbol)];

    public static bool Contains(string symbol) => Symbols.Contains(symbol);
}
