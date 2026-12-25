namespace Emporion.MatchingEngine.Models;

/// <summary>
///     Intrusive doubly-linked list node for zero-allocation OrderBook storage.
///     Uses array indices (Next, Prev) instead of heap-allocated C# object references.
/// </summary>
public struct OrderNode
{
    public long Id;
    public long AccountId; // Used by Self-Trade Prevention
    public long Price; // Scaled Price
    public long Quantity;
    public int PriceIndex; // Needed for O(1) CancelOrder
    public byte Side; // 1 = Buy, 2 = Sell

    public int Next; // -1 means end of list (NIL)
    public int Prev; // -1 means start of list (NIL)
}
