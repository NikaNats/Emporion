using Confluent.Kafka;
using Emporion.MatchingEngine;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Emporion.MatchingEngine.Tests.Unit;

public class DeliveryWatermarkTrackerTests
{
    private static readonly TopicPartition Partition = new("orders", 0);

    [Fact]
    public void Ticket_ShouldReleaseOnlyAfterSealAndAllDeliveryReports()
    {
        var tracker = new DeliveryWatermarkTracker();
        var ticket = tracker.CreateTicket(new TopicPartitionOffset(Partition, 7));

        ticket.MarkTradeDelivered(isError: false);
        tracker.ReadyOffsets.Should().BeEmpty("the ticket is not sealed yet");

        ticket.Seal(trades: 2);
        tracker.ReadyOffsets.Should().BeEmpty("one trade is still outstanding");

        ticket.MarkTradeDelivered(isError: false);
        tracker.ReadyOffsets[Partition].Should().Be(7);
    }

    [Fact]
    public void MessageWithSeveralOrders_ShouldOnlyBeDoneWithItsLastOrder()
    {
        var tracker = new DeliveryWatermarkTracker();
        var window = tracker.WindowFor(Partition);
        tracker.CreateTicket(new TopicPartitionOffset(Partition, 6)).Seal();
        var first = window.Enqueue(7, endsMessage: false);
        var second = window.Enqueue(7, endsMessage: false);
        var last = window.Enqueue(7);

        first.Seal();
        second.Seal(trades: 1);
        tracker.ReadyOffsets[Partition].Should().Be(6, "message 7 would be lost otherwise");

        last.Seal();
        tracker.ReadyOffsets[Partition].Should().Be(6, "a trade of the second order is still outstanding");

        second.MarkTradeDelivered(isError: false);
        tracker.ReadyOffsets[Partition].Should().Be(7);
    }

    [Fact]
    public void FaultedDelivery_ShouldNeverReleaseOffset()
    {
        var tracker = new DeliveryWatermarkTracker();
        var ticket = tracker.CreateTicket(new TopicPartitionOffset(Partition, 3));

        ticket.Seal(trades: 1);
        ticket.MarkTradeDelivered(isError: true);

        tracker.ReadyOffsets.Should().BeEmpty();
    }

    [Fact]
    public void InFlightOrFaultedHead_ShouldBlockSubsequentOffsetsFromAdvancingWatermark()
    {
        var tracker = new DeliveryWatermarkTracker();
        var p = new TopicPartition("orders", 0);

        var t0 = tracker.CreateTicket(new TopicPartitionOffset(p, 0));
        t0.Seal(trades: 1);

        // Offset 1 has zero trades and completes immediately, but MUST NOT jump past 0.
        var t1 = tracker.CreateTicket(new TopicPartitionOffset(p, 1));
        t1.Seal();
        tracker.ReadyOffsets.Should().BeEmpty();

        // Once offset 0 succeeds, the contiguous watermark advances cleanly to 1.
        t0.MarkTradeDelivered(isError: false);
        tracker.ReadyOffsets[p].Should().Be(1);

        // Offset 2 faults; offset 3 completes. The watermark MUST remain at 1.
        var t2 = tracker.CreateTicket(new TopicPartitionOffset(p, 2));
        t2.Seal(trades: 1);
        t2.MarkTradeDelivered(isError: true);

        var t3 = tracker.CreateTicket(new TopicPartitionOffset(p, 3));
        t3.Seal();

        tracker.ReadyOffsets[p].Should().Be(1);
    }

    [Fact]
    public void RingBuffer_ShouldGrowAndPreserveFifoOrderBeyondInitialCapacity()
    {
        const int count = 10_000;
        var tracker = new DeliveryWatermarkTracker();
        var p = new TopicPartition("orders", 0);

        var tickets = new DeliveryWatermarkTracker.OrderAckTicket[count];
        for (var i = 0; i < count; i++)
        {
            tickets[i] = tracker.CreateTicket(new TopicPartitionOffset(p, i));
        }

        tracker.HasUnconfirmedDeliveries.Should().BeTrue();

        for (var i = 0; i < count; i++)
        {
            tickets[i].MarkTradeDelivered(isError: false);
            tickets[i].Seal(trades: 1);
        }

        tracker.ReadyOffsets[p].Should().Be(count - 1);
        tracker.HasUnconfirmedDeliveries.Should().BeFalse();
    }

    [Fact]
    public void RingGrowthAfterWrapAround_ShouldKeepDeliveryReportsValid()
    {
        const int initialCapacity = 4096;
        var tracker = new DeliveryWatermarkTracker();
        var p = new TopicPartition("orders", 0);

        // Advance the head past the initial ring so growth happens after wrap-around.
        for (var i = 0; i < initialCapacity; i++)
        {
            var seed = tracker.CreateTicket(new TopicPartitionOffset(p, i));
            seed.Seal(trades: 1);
            seed.MarkTradeDelivered(isError: false);
        }

        tracker.ReadyOffsets[p].Should().Be(initialCapacity - 1);

        // Force several growth steps while tickets are still in flight.
        var pending = new DeliveryWatermarkTracker.OrderAckTicket[5000];
        for (var i = 0; i < pending.Length; i++)
        {
            pending[i] = tracker.CreateTicket(new TopicPartitionOffset(p, initialCapacity + i));
        }

        for (var i = 0; i < pending.Length; i++)
        {
            pending[i].MarkTradeDelivered(isError: false);
            pending[i].Seal(trades: 1);
        }

        tracker.ReadyOffsets[p].Should().Be(initialCapacity + pending.Length - 1);
    }

    [Fact]
    public void RingBuffer_WhenWrappedAroundWithNonZeroHead_ShouldStillCompleteAfterResize()
    {
        var tracker = new DeliveryWatermarkTracker();
        var p = new TopicPartition("orders", 0);

        // Advance _head past zero.
        for (var i = 0; i < 500; i++)
            tracker.CreateTicket(new TopicPartitionOffset(p, i)).Seal();
        tracker.ReadyOffsets[p].Should().Be(499);

        // Keep 5,000 tickets in flight so the ring wraps and grows with head > 0.
        const int inFlight = 5_000;
        var tickets = new DeliveryWatermarkTracker.OrderAckTicket[inFlight];
        for (var i = 0; i < inFlight; i++)
        {
            tickets[i] = tracker.CreateTicket(new TopicPartitionOffset(p, 500 + i));
            tickets[i].Seal(trades: 1);
        }

        for (var i = 0; i < inFlight; i++)
            tickets[i].MarkTradeDelivered(isError: false);

        tracker.ReadyOffsets[p].Should().Be(500 + inFlight - 1);
        tracker.HasUnconfirmedDeliveries.Should().BeFalse();
    }

    [Fact]
    public void UnconfirmedAndFaultedDeliveries_ShouldBeVisibleToSnapshotLogic()
    {
        var tracker = new DeliveryWatermarkTracker();
        var p = new TopicPartition("orders", 0);

        var t0 = tracker.CreateTicket(new TopicPartitionOffset(p, 0));
        t0.Seal(trades: 1);

        tracker.HasUnconfirmedDeliveries.Should().BeTrue();
        tracker.HasPermanentDeliveryFailure.Should().BeFalse();

        t0.MarkTradeDelivered(isError: false);
        tracker.HasUnconfirmedDeliveries.Should().BeFalse();

        var t1 = tracker.CreateTicket(new TopicPartitionOffset(p, 1));
        t1.Seal(trades: 1);
        t1.MarkTradeDelivered(isError: true);

        tracker.HasUnconfirmedDeliveries.Should().BeTrue();
        tracker.HasPermanentDeliveryFailure.Should().BeTrue();
    }

    [Fact]
    public async Task ConcurrentSealAndMarkTradeDelivered_ShouldNeverDropCompletion()
    {
        const int iterations = 50_000;
        var tracker = new DeliveryWatermarkTracker();
        var partition = new TopicPartition("orders", 0);

        for (var i = 0; i < iterations; i++)
        {
            var ticket = tracker.CreateTicket(new TopicPartitionOffset(partition, i));

            using var startGate = new ManualResetEventSlim(false);

            var callbackTask = Task.Run(() =>
            {
                startGate.Wait();
                ticket.MarkTradeDelivered(isError: false);
            }, TestContext.Current.CancellationToken);

            startGate.Set();
            ticket.Seal(trades: 1);

            await callbackTask;
        }

        tracker.ReadyOffsets.Should().ContainKey(partition);
        tracker.ReadyOffsets[partition].Should().Be(iterations - 1);
    }

    [Fact]
    public void EnforceSnapshotCap_ShouldHoldCommitsUntilSnapshotAdvances_EvenAcrossStartup()
    {
        var tracker = new DeliveryWatermarkTracker();
        var p = new TopicPartition("orders", 0);

        // Startup restoration happens before any messages arrive in _windows.
        tracker.RecordSnapshotOffsets(new Dictionary<TopicPartition, long> { [p] = 5 });

        tracker.CreateTicket(new TopicPartitionOffset(p, 6)).Seal();
        tracker.CreateTicket(new TopicPartitionOffset(p, 7)).Seal();

        var consumer = Substitute.For<IConsumer<Ignore, byte[]>>();
        var logger = NullLogger.Instance;

        tracker.DrainTo(consumer, logger, enforceSnapshotCap: true);

        // Must store 6 (snapshot 5 + 1), NOT 8 (contiguous 7 + 1).
        consumer.Received(1).StoreOffset(new TopicPartitionOffset(p, 6));

        // Once the durable snapshot includes 7, commits advance to 8.
        tracker.RecordSnapshotOffsets(new Dictionary<TopicPartition, long> { [p] = 7 });
        tracker.DrainTo(consumer, logger, enforceSnapshotCap: true);
        consumer.Received(1).StoreOffset(new TopicPartitionOffset(p, 8));
    }

    [Fact]
    public void ReadyOffsets_ShouldKeepThePerPartitionHighWaterMark()
    {
        var tracker = new DeliveryWatermarkTracker();

        foreach (var offset in new long[] { 1, 5, 3, 9 })
            tracker.CreateTicket(new TopicPartitionOffset(Partition, offset)).Seal();

        tracker.ReadyOffsets[Partition].Should().Be(9);
    }

    [Fact]
    public async Task ConsumerMatcherAndConfirmations_ShouldWorkConcurrently()
    {
        const int count = 1_000_000;
        var token = TestContext.Current.CancellationToken;
        var tracker = new DeliveryWatermarkTracker();
        var window = tracker.WindowFor(Partition);
        var tickets = System.Threading.Channels.Channel.CreateUnbounded<DeliveryWatermarkTracker.OrderAckTicket>();
        var trades = System.Threading.Channels.Channel.CreateUnbounded<long>();

        var consumer = Task.Run(() =>
        {
            for (var offset = 0; offset < count; offset++) tickets.Writer.TryWrite(window.Enqueue(offset));
            tickets.Writer.Complete();
        }, token);
        var matcher = Task.Run(async () =>
        {
            await foreach (var ticket in tickets.Reader.ReadAllAsync(token))
            {
                var fills = (int)(ticket.Offset % 3);
                for (var i = 0; i < fills; i++) trades.Writer.TryWrite(ticket.Seq);
                ticket.Seal(fills);
            }

            trades.Writer.Complete();
        }, token);
        var confirmations = Task.Run(async () =>
        {
            await foreach (var seq in trades.Reader.ReadAllAsync(token)) window.MarkTradesDelivered([seq], false);
        }, token);

        var all = Task.WhenAll(consumer, matcher, confirmations);
        long last = -1;
        while (!all.IsCompleted)
        {
            var now = window.ContiguousOffset;
            now.Should().BeGreaterThanOrEqualTo(last);
            last = now;
            await Task.Yield();
        }

        await all;
        window.ContiguousOffset.Should().Be(count - 1);
        window.HasInFlight.Should().BeFalse();
    }
}
