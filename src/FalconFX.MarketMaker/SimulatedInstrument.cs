namespace FalconFX.MarketMaker;

/// <summary>How one instrument behaves in the simulation. Prices are in the engine's ticks.</summary>
/// <param name="Symbol">Must be listed in the engine's InstrumentCatalog.</param>
/// <param name="StartPrice">Where the fair value starts, and the middle of its range.</param>
/// <param name="MaxMove">
///     How far the fair value gets from <paramref name="StartPrice" />. Has to stay clearly below the
///     engine's MaxPriceDeviation: otherwise the engine would refuse the start price after a restart,
///     because the last trade was too far away.
/// </param>
/// <param name="Volatility">Typical move of the fair value in one step of the simulation.</param>
/// <param name="HalfSpread">Distance of a market maker's best quote from the price it believes in.</param>
/// <param name="LevelStep">Distance between two quotes of a market maker.</param>
internal sealed record SimulatedInstrument(
    string Symbol,
    long StartPrice,
    long MaxMove,
    double Volatility,
    double HalfSpread,
    long LevelStep)
{
    public static readonly IReadOnlyList<SimulatedInstrument> All =
    [
        new("EURUSD", 100, 20, 0.02, 0.6, 1),
        new("USDJPY", 12_500, 300, 0.04, 0.8, 1),
        new("BTCUSD", 100_000, 3_000, 0.5, 6, 5)
    ];
}
