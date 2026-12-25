namespace Emporion.MatchingEngine.Models;

/// <param name="price">Price of the resting (maker) order.</param>
/// <param name="quantity">Traded quantity.</param>
/// <param name="makerId">Order that was resting in the book.</param>
/// <param name="takerId">Incoming order.</param>
/// <param name="timestamp">UTC ticks; 0 reads the clock.</param>
/// <param name="makerAccountId">Owner of the resting order.</param>
/// <param name="takerAccountId">Owner of the incoming order.</param>
public readonly struct Trade(
    long price,
    long quantity,
    long makerId,
    long takerId,
    long timestamp = 0,
    long makerAccountId = 0,
    long takerAccountId = 0)
{
    public long Price { get; } = price;
    public long Quantity { get; } = quantity;
    public long MakerOrderId { get; } = makerId;
    public long TakerOrderId { get; } = takerId;
    public long MakerAccountId { get; } = makerAccountId;
    public long TakerAccountId { get; } = takerAccountId;
    public long Timestamp { get; } = timestamp == 0 ? DateTime.UtcNow.Ticks : timestamp;
}
