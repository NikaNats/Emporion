using System.Diagnostics;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;

namespace Emporion.MatchingEngine;

/// <summary>
///     Publishes through any <see cref="IProducer{TKey,TValue}" />, so the engine can run without a
///     broker in tests and benchmarks. The service uses <see cref="KafkaTradePublisher" />.
/// </summary>
internal sealed class ClientTradePublisher(
    IProducer<long, TradeExecuted> producer,
    ILogger logger) : ITradePublisher
{
    private static readonly TopicPartition TradesPartition = new("trades", Partition.Any);

    /// <summary>Shared and never modified; the client would otherwise allocate one per message.</summary>
    private static readonly Headers NoHeaders = new();

    private readonly DeliveryCallbackPool _callbacks = new(65_536, logger.LogTradeProduceError);

    public ITradeWriter CreateWriter() => new Writer(this);

    public void WaitForDelivery(TimeSpan timeout) => producer.Flush(timeout);

    private void Produce(
        Message<long, TradeExecuted> message,
        in DeliveryWatermarkTracker.OrderAckTicket ticket)
    {
        var callback = _callbacks.RentOrFallback(ticket.Window, ticket.Seq);

        while (true)
            try
            {
                producer.Produce(TradesPartition, message, callback.Handler);
                return;
            }
            catch (ProduceException<long, TradeExecuted> ex)
                when (ex.Error.Code == ErrorCode.Local_QueueFull)
            {
                producer.Poll(TimeSpan.FromMilliseconds(1));
            }
            catch (ProduceException<long, TradeExecuted> ex)
            {
                logger.LogTradeProduceError(ex.Error.Reason);
                ticket.MarkTradeDelivered(isError: true);
                _callbacks.ReturnSlot(callback);
                return;
            }
    }

    private sealed class Writer(ClientTradePublisher publisher) : ITradeWriter
    {
        // Reuse is safe: Produce serializes the message before it returns.
        private readonly Message<long, TradeExecuted> _message = new() { Value = new TradeExecuted() };

        public void Write(
            in TradeMessage trade,
            TradeRoute route,
            in DeliveryWatermarkTracker.OrderAckTicket ticket,
            Activity? activity)
        {
            var value = _message.Value;
            value.Id = trade.Id;
            value.LogId = trade.LogId;
            value.MakerAccountId = trade.MakerAccountId;
            value.TakerAccountId = trade.TakerAccountId;
            value.MakerOrderId = trade.MakerOrderId;
            value.TakerOrderId = trade.TakerOrderId;
            value.Price = trade.Price;
            value.Quantity = trade.Quantity;
            value.Symbol = trade.Symbol;
            value.Timestamp = trade.Timestamp;

            _message.Key = route.Key;
            if (activity is { Recorded: true })
            {
                _message.Headers = []; // sampled trades only
                KafkaTracing.Inject(activity, _message.Headers);
            }
            else
            {
                _message.Headers = NoHeaders;
            }

            publisher.Produce(_message, in ticket);
        }

        public void Flush()
        {
        }
    }
}
