namespace Emporion.MatchingEngine.Models;

public enum OrderSide : byte
{
    Buy = 1, // Bid
    Sell = 2 // Ask
}

public enum OrderExecutionType : byte
{
    Limit = 0,
    Market = 1,
    ImmediateOrCancel = 2
}
