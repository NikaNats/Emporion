using System.Diagnostics;
using Confluent.Kafka;

namespace Emporion.MatchingEngine.Models;

internal enum QueuedAction : byte
{
    /// <summary>Changes nothing and only advances the delivery watermark.</summary>
    Skip,
    New,
    Cancel
}

/// <summary>
///     An <see cref="OrderEnvelope" /> as it waits in the queue. It is flat and small, because copying
///     the envelope cost the matching thread more time than matching the order.
/// </summary>
internal struct QueuedOrder
{
    public long OrderId;
    public long AccountId;
    public long Price;
    public long Quantity;
    public long CorrelationId;
    public DeliveryWatermarkTracker.OrderAckTicket Ticket;

    /// <summary>Null or blank when the sender named none.</summary>
    public string? Symbol;

    public Action<OrderAck>? OnProcessed;

    /// <summary>Set for the few orders that need it.</summary>
    public QueuedOrderDetails? Details;

    public QueuedAction Action;
    public OrderSide Side;
    public OrderExecutionType ExecutionType;

    /// <summary>False when nobody waits for the outcome, so no acknowledgement has to be built.</summary>
    public readonly bool WantsAck => OnProcessed is not null || CorrelationId != 0;

    public readonly Order ToOrder() => new(OrderId, Side, Price, Quantity, AccountId, Symbol, ExecutionType);

    public static QueuedOrder From(in OrderEnvelope envelope)
    {
        var queued = new QueuedOrder
        {
            CorrelationId = envelope.CorrelationId,
            Ticket = envelope.Ticket,
            OnProcessed = envelope.OnProcessed,
            Details = QueuedOrderDetails.Create(envelope.TraceContext, envelope.KafkaOffset)
        };

        if (envelope.Action == Protos.OrderAction.Cancel)
        {
            queued.Action = QueuedAction.Cancel;
            queued.OrderId = envelope.CancelOrderId;
            queued.AccountId = envelope.CancelAccountId;
            queued.Symbol = envelope.CancelSymbol;
        }
        else if (envelope.Order is { } order)
        {
            queued.Action = QueuedAction.New;
            queued.OrderId = order.Id;
            queued.AccountId = order.AccountId;
            queued.Price = order.Price;
            queued.Quantity = order.OriginalQuantity;
            queued.Symbol = order.Symbol;
            queued.Side = order.Side;
            queued.ExecutionType = order.ExecutionType;
        }

        return queued;
    }
}

/// <param name="TraceContext">Trace of a sampled order.</param>
/// <param name="KafkaOffset">Log position of an order whose ticket the engine has to create.</param>
internal sealed record QueuedOrderDetails(ActivityContext TraceContext, TopicPartitionOffset? KafkaOffset)
{
    /// <summary>Returns null when there is nothing to keep.</summary>
    public static QueuedOrderDetails? Create(ActivityContext traceContext, TopicPartitionOffset? kafkaOffset = null)
        => traceContext == default && kafkaOffset is null ? null : new QueuedOrderDetails(traceContext, kafkaOffset);
}
