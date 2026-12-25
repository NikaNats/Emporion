using System.Diagnostics;
using Confluent.Kafka;
using Emporion.Protos;

namespace Emporion.MatchingEngine.Models;

/// <summary>Matching outcome reported back to the originating gRPC stream.</summary>
public readonly record struct OrderAck(
    long OrderId,
    bool Accepted,
    int RejectReason = 0,
    string Message = "",
    long FilledQuantity = 0,
    long RestingQuantity = 0,
    IReadOnlyList<long>? SelfTradeCancelledOrderIds = null)
{
    /// <summary>
    ///     Pre-trade risk rejections are reported as this value plus the RiskCheckResult, keeping
    ///     them distinct from order book results (OrderResult), which use the range below it.
    /// </summary>
    public const int RiskRejectReasonBase = 100;

    /// <summary>The order never reached the order log. It will not execute and may be sent again.</summary>
    public const int OrderLogUnavailable = 200;

    /// <summary>The order may be in the log and may still execute.</summary>
    public const int OutcomeUnknown = 201;
}

/// <summary>Delivers matching outcomes to whoever appended the order to the log.</summary>
public interface IOrderAckRouter
{
    /// <summary>Called on the matching thread, so it must not block. Unknown IDs are ignored.</summary>
    void Route(long correlationId, in OrderAck ack);
}

/// <summary>
///     Carries an inbound order (or a cancel/skip instruction) together with its originating
///     Kafka offset. Every mutation is executed on the single matching thread.
/// </summary>
public readonly record struct OrderEnvelope(
    Order? Order,
    TopicPartitionOffset? KafkaOffset = null,
    Action<OrderAck>? OnProcessed = null,
    ActivityContext TraceContext = default,
    OrderAction Action = OrderAction.New,
    long CancelOrderId = 0,
    string? CancelSymbol = null,
    DeliveryWatermarkTracker.OrderAckTicket Ticket = default,
    long CancelAccountId = 0,
    long CorrelationId = 0)
{
    /// <summary>False when nobody waits for the outcome, so no acknowledgement has to be built.</summary>
    public bool WantsAck => OnProcessed is not null || CorrelationId != 0;

    /// <summary>An envelope that changes nothing and only advances the delivery watermark.</summary>
    public static OrderEnvelope Skip(
        TopicPartitionOffset? offset,
        DeliveryWatermarkTracker.OrderAckTicket ticket = default)
        => new(null, offset, Ticket: ticket);

    /// <param name="orderId">Resting order to cancel.</param>
    /// <param name="accountId">Account asking for the cancel; it must own the order.</param>
    public static OrderEnvelope Cancel(
        long orderId,
        long accountId,
        string? symbol = null,
        TopicPartitionOffset? kafkaOffset = null,
        Action<OrderAck>? onProcessed = null,
        ActivityContext traceContext = default,
        DeliveryWatermarkTracker.OrderAckTicket ticket = default,
        long correlationId = 0)
        => new(null, kafkaOffset, onProcessed, traceContext, OrderAction.Cancel, orderId, symbol, ticket,
            accountId, correlationId);
}
