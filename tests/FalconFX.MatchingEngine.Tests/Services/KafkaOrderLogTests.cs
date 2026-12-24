using Confluent.Kafka;
using FalconFX.MatchingEngine.Models;
using FalconFX.MatchingEngine.Services;
using FalconFX.Protos;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using static FalconFX.MatchingEngine.Tests.EngineTestHelpers;

namespace FalconFX.MatchingEngine.Tests.Services;

public class KafkaOrderLogTests
{
    private sealed class Receiver : IOrderAckReceiver
    {
        public List<OrderAck> Acks { get; } = [];

        public void OnAck(in OrderAck ack)
        {
            lock (Acks) Acks.Add(ack);
        }
    }

    private readonly IProducer<long, SubmitOrderRequest> _producer =
        Substitute.For<IProducer<long, SubmitOrderRequest>>();

    private readonly Receiver _receiver = new();

    private static SubmitOrderRequest Order(long id) => new()
    {
        Id = id, Side = 1, Price = 100, Quantity = 1, Symbol = "EURUSD"
    };

    private void OnProduce(Action<ulong, Action<DeliveryReport<long, SubmitOrderRequest>>> action)
        => _producer.When(p => p.Produce(Arg.Any<TopicPartition>(), Arg.Any<Message<long, SubmitOrderRequest>>(),
                Arg.Any<Action<DeliveryReport<long, SubmitOrderRequest>>>()))
            .Do(call => action(call.Arg<Message<long, SubmitOrderRequest>>().Value.CorrelationId,
                call.Arg<Action<DeliveryReport<long, SubmitOrderRequest>>>()));

    private static DeliveryReport<long, SubmitOrderRequest> Failure(ulong correlationId, PersistenceStatus status)
        => new()
        {
            TopicPartitionOffsetError = new TopicPartitionOffsetError("orders", 0, 0, new Error(ErrorCode.Local_MsgTimedOut)),
            Status = status,
            Message = new Message<long, SubmitOrderRequest>
            {
                Value = new SubmitOrderRequest { CorrelationId = correlationId }
            }
        };

    [Fact]
    public async Task Order_ShouldBeAcknowledgedOnceAndOnlyAfterTheEngineReadIt()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        using var log = new KafkaOrderLog(engine, _producer, NullLogger<KafkaOrderLog>.Instance);
        var correlationId = 0L;
        OnProduce((id, _) => correlationId = (long)id);

        await log.AppendAsync(Order(5), _receiver, CancellationToken.None);
        _receiver.Acks.Should().BeEmpty();

        var ack = new OrderAck(5, true, 0, "ok");
        log.Route(correlationId, in ack);
        log.Route(correlationId, in ack); // the same order replayed

        _receiver.Acks.Should().ContainSingle().Which.OrderId.Should().Be(5);
    }

    [Theory]
    [InlineData(PersistenceStatus.NotPersisted, OrderAck.OrderLogUnavailable)]
    [InlineData(PersistenceStatus.PossiblyPersisted, OrderAck.OutcomeUnknown)]
    public async Task FailedDelivery_ShouldSayWhetherTheOrderMayStillExecute(PersistenceStatus status, int reason)
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        using var log = new KafkaOrderLog(engine, _producer, NullLogger<KafkaOrderLog>.Instance);
        OnProduce((id, onDelivery) => onDelivery(Failure(id, status)));

        await log.AppendAsync(Order(5), _receiver, CancellationToken.None);

        _receiver.Acks.Should().ContainSingle().Which.Should()
            .Match<OrderAck>(a => !a.Accepted && a.RejectReason == reason && a.OrderId == 5);
    }

    [Fact]
    public async Task StoppedEngine_ShouldAnswerWaitingAndLaterOrders()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        using var log = new KafkaOrderLog(engine, _producer, NullLogger<KafkaOrderLog>.Instance);
        await engine.StartAsync(CancellationToken.None);
        await log.AppendAsync(Order(1), _receiver, CancellationToken.None);

        await engine.StopAsync(CancellationToken.None);
        await WaitUntilAsync(() => _receiver.Acks.Count == 1, "answer for the waiting order");
        await log.AppendAsync(Order(2), _receiver, CancellationToken.None);

        _receiver.Acks.Select(a => a.OrderId).Should().Equal(1, 2);
        _receiver.Acks.Should().OnlyContain(a => a.RejectReason == OrderAck.OutcomeUnknown);
    }

    [Fact]
    public async Task FullSendQueue_ShouldWaitAndTryAgain()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        using var log = new KafkaOrderLog(engine, _producer, NullLogger<KafkaOrderLog>.Instance);
        var attempts = 0;
        OnProduce((_, _) =>
        {
            if (++attempts < 3)
                throw new ProduceException<long, SubmitOrderRequest>(new Error(ErrorCode.Local_QueueFull), null!);
        });

        await log.AppendAsync(Order(1), _receiver, CancellationToken.None);

        attempts.Should().Be(3);
        _receiver.Acks.Should().BeEmpty();
    }

    [Fact]
    public async Task TraceHeaders_ShouldNotAccumulateInTheReusedMessage()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        using var log = new KafkaOrderLog(engine, _producer, NullLogger<KafkaOrderLog>.Instance);
        List<int> headersPerOrder = [];

        // The tracing producer of Aspire writes to the message it is given.
        _producer.When(p => p.Produce(Arg.Any<TopicPartition>(), Arg.Any<Message<long, SubmitOrderRequest>>(),
                Arg.Any<Action<DeliveryReport<long, SubmitOrderRequest>>>()))
            .Do(call =>
            {
                var headers = call.Arg<Message<long, SubmitOrderRequest>>().Headers;
                headers.Add("traceparent", [1]);
                headersPerOrder.Add(headers.Count);
            });

        for (var id = 1; id <= 3; id++) await log.AppendAsync(Order(id), _receiver, CancellationToken.None);

        headersPerOrder.Should().Equal(1, 1, 1);
    }

    [Fact]
    public void PendingAcks_ShouldNotConfuseReusedSlots()
    {
        var pending = new PendingAcks();
        var first = pending.Add(1, _receiver);
        pending.TryTake(first, out var orderId, out _).Should().BeTrue();
        orderId.Should().Be(1);

        var second = pending.Add(2, _receiver);

        second.Should().NotBe(first);
        pending.TryTake(first, out _, out _).Should().BeFalse();
        pending.TryTake(0, out _, out _).Should().BeFalse();
        pending.Snapshot().Should().Equal(second);
    }
}
