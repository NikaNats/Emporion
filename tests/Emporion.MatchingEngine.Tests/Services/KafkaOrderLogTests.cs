using Emporion.MatchingEngine.Models;
using Emporion.MatchingEngine.Services;
using Emporion.Protos;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using static Emporion.MatchingEngine.Tests.EngineTestHelpers;

namespace Emporion.MatchingEngine.Tests.Services;

public sealed class KafkaOrderLogTests : IDisposable
{
    private sealed class Receiver : IOrderAckReceiver
    {
        public List<OrderAck> Acks { get; } = [];

        public void OnAck(in OrderAck ack)
        {
            lock (Acks) Acks.Add(ack);
        }
    }

    private sealed class FakeOrderProducer : IOrderProducer
    {
        public OrderFailedHandler? Failed { get; set; }
        public int Batches { get; private set; }

        /// <summary>Orders that reached the broker.</summary>
        public List<(long OrderId, long CorrelationId)> Sent { get; } = [];

        public IOrderBatch CreateBatch()
        {
            Batches++;
            return new Batch(this);
        }

        private sealed class Batch(FakeOrderProducer producer) : IOrderBatch
        {
            private readonly List<(long, long)> _held = [];

            public void Add(SubmitOrderRequest order, long correlationId) => _held.Add((order.Id, correlationId));

            public void Flush()
            {
                producer.Sent.AddRange(_held);
                _held.Clear();
            }
        }
    }

    private readonly EngineWorker _engine = CreateEngine(new FakeTradeProducer());
    private readonly FakeOrderProducer _producer = new();
    private readonly Receiver _receiver = new();
    private readonly KafkaOrderLog _log;

    public KafkaOrderLogTests()
        => _log = new KafkaOrderLog(_engine, _producer, NullLogger<KafkaOrderLog>.Instance);

    public void Dispose()
    {
        _log.Dispose();
        _engine.Dispose();
    }

    private static SubmitOrderRequest Order(long id) => new()
    {
        Id = id, Side = 1, Price = 100, Quantity = 1, Symbol = "EURUSD"
    };

    [Fact]
    public async Task Order_ShouldBeAcknowledgedOnceAndOnlyAfterTheEngineReadIt()
    {
        using var writer = _log.CreateWriter(_receiver);
        await writer.AppendAsync(Order(5), CancellationToken.None);
        writer.Flush();
        _receiver.Acks.Should().BeEmpty();

        var correlationId = _producer.Sent.Should().ContainSingle().Which.CorrelationId;
        var ack = new OrderAck(5, true, 0, "ok");
        _log.Route(correlationId, in ack);
        _log.Route(correlationId, in ack); // the same order replayed

        _receiver.Acks.Should().ContainSingle().Which.OrderId.Should().Be(5);
    }

    [Theory]
    [InlineData(false, OrderAck.OrderLogUnavailable)]
    [InlineData(true, OrderAck.OutcomeUnknown)]
    public async Task FailedDelivery_ShouldSayWhetherTheOrderMayStillExecute(bool mayExecute, int reason)
    {
        using var writer = _log.CreateWriter(_receiver);
        await writer.AppendAsync(Order(5), CancellationToken.None);
        writer.Flush();

        _producer.Failed!(_producer.Sent[0].CorrelationId, mayExecute, "timed out");

        _receiver.Acks.Should().ContainSingle().Which.Should()
            .Match<OrderAck>(a => !a.Accepted && a.RejectReason == reason && a.OrderId == 5);
    }

    [Fact]
    public async Task StoppedEngine_ShouldAnswerWaitingAndLaterOrders()
    {
        using var writer = _log.CreateWriter(_receiver);
        await _engine.StartAsync(CancellationToken.None);
        await writer.AppendAsync(Order(1), CancellationToken.None);

        await _engine.StopAsync(CancellationToken.None);
        await WaitUntilAsync(() => _receiver.Acks.Count == 1, "answer for the waiting order");
        await writer.AppendAsync(Order(2), CancellationToken.None);

        _receiver.Acks.Select(a => a.OrderId).Should().Equal(1, 2);
        _receiver.Acks.Should().OnlyContain(a => a.RejectReason == OrderAck.OutcomeUnknown);
    }

    [Fact]
    public async Task DisposedWriter_ShouldSendItsOrdersAndPassItsBatchOn()
    {
        for (var id = 1; id <= 3; id++)
            using (var writer = _log.CreateWriter(_receiver))
                await writer.AppendAsync(Order(id), CancellationToken.None);

        _producer.Sent.Select(o => o.OrderId).Should().Equal(1, 2, 3);
        _producer.Batches.Should().Be(1);
    }

    [Fact]
    public async Task TooManyWaitingOrders_ShouldBeSentAndHoldBackTheNextOne()
    {
        using var writer = _log.CreateWriter(_receiver);
        for (var id = 1; id <= PendingAcks.Capacity; id++)
        {
            var append = writer.AppendAsync(Order(id), CancellationToken.None);
            Assert.True(append.IsCompletedSuccessfully);
        }

        var next = writer.AppendAsync(Order(-1), CancellationToken.None).AsTask();
        _producer.Sent.Should().HaveCount(PendingAcks.Capacity, "their outcome makes room for the next order");
        next.IsCompleted.Should().BeFalse();

        var ack = new OrderAck(1, true, 0, "ok");
        _log.Route(_producer.Sent[0].CorrelationId, in ack);
        await next.WaitAsync(WaitLimit, TestContext.Current.CancellationToken);
        writer.Flush();

        _producer.Sent[^1].OrderId.Should().Be(-1);
    }

    [Fact]
    public void PendingAcks_ShouldNotConfuseReusedSlots()
    {
        var pending = new PendingAcks();
        var sender = pending.CreateSender();
        sender.TryAdd(1, _receiver, out var first).Should().BeTrue();
        pending.TryTake(first, out var orderId, out _).Should().BeTrue();
        orderId.Should().Be(1);

        sender.TryAdd(2, _receiver, out var second).Should().BeTrue();

        second.Should().NotBe(first);
        pending.TryTake(first, out _, out _).Should().BeFalse();
        pending.TryTake(0, out _, out _).Should().BeFalse();
        pending.Snapshot().Should().Equal(second);
    }

    [Fact]
    public void PendingAcks_ShouldGetBackSlotsThatASenderDidNotUse()
    {
        var pending = new PendingAcks();
        for (var round = 0; round < 3; round++)
        {
            List<long> added = [];
            var paused = pending.CreateSender();
            for (var id = 0; id < 4; id++) // the third reservation is only partly used
            {
                paused.TryAdd(id, _receiver, out var correlationId).Should().BeTrue();
                added.Add(correlationId);
            }

            paused.Release();
            var other = pending.CreateSender();
            while (other.TryAdd(added.Count, _receiver, out var correlationId)) added.Add(correlationId);

            added.ToHashSet().Should().HaveCount(PendingAcks.Capacity);
            pending.Snapshot().ToHashSet().SetEquals(added).Should().BeTrue();
            foreach (var correlationId in added) Assert.True(pending.TryTake(correlationId, out _, out _));
        }
    }
}
