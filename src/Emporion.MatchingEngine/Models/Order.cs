namespace Emporion.MatchingEngine.Models;

/// <summary>
///     Value-type order. <see cref="AccountId" /> enables self-trade prevention,
///     <see cref="Symbol" /> selects the instrument's book and <see cref="ExecutionType" />
///     controls whether the remainder rests in the book.
/// </summary>
public struct Order(
    long id,
    OrderSide side,
    long price,
    long quantity,
    long accountId = 0,
    string? symbol = null,
    OrderExecutionType executionType = OrderExecutionType.Limit)
{
    public long Id { get; init; } = id;
    public OrderSide Side { get; init; } = side;
    public long Price { get; init; } = price;
    public long OriginalQuantity { get; init; } = quantity;
    public long AccountId { get; init; } = accountId;
    public string? Symbol { get; init; } = symbol;
    public OrderExecutionType ExecutionType { get; init; } = executionType;

    // This field changes while the order is being matched.
    public long RemainingQuantity { get; set; } = quantity;
}
