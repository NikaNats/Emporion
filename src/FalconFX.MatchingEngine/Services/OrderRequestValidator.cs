using FalconFX.Protos;

namespace FalconFX.MatchingEngine.Services;

/// <summary>
///     Shape validation for orders arriving from outside (Kafka and gRPC). Proto enums and
///     integers must be checked before they are narrowed to the engine's byte enums: a side of
///     257 would otherwise be executed as a buy.
/// </summary>
internal static class OrderRequestValidator
{
    /// <summary>Returns the reason the request must be rejected, or null when it is well formed.</summary>
    /// <remarks>
    ///     A cancel without a symbol passes: the engine then searches every book. The gRPC endpoint
    ///     asks for the symbol, because it decides which partition the cancel is written to.
    /// </remarks>
    public static string? Validate(OrderAction action, int side, OrderType orderType, string symbol)
    {
        switch (action)
        {
            case OrderAction.Cancel:
                return null;
            case OrderAction.New:
                break;
            default:
                return "Unknown order action";
        }

        if (side is not (1 or 2))
            return "Side must be 1 (buy) or 2 (sell)";

        if (orderType is not (OrderType.Limit or OrderType.Market or OrderType.Ioc))
            return "Unknown order type";

        return string.IsNullOrWhiteSpace(symbol) ? "Symbol is required" : null;
    }
}
