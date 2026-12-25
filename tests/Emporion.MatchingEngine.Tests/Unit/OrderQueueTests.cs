using System.Runtime.CompilerServices;
using Emporion.MatchingEngine.Models;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Unit;

public class OrderQueueTests
{
    private static QueuedOrder Queued(long id, long accountId = 0)
        => QueuedOrder.From(new OrderEnvelope(new Order(id, OrderSide.Buy, 100, 1, accountId)));

    [Fact]
    public void FullQueue_ShouldRefuseUntilASlotIsReleased()
    {
        using var queue = new OrderQueue(4);
        for (var id = 1; id <= 4; id++) queue.TryEnqueue(Queued(id)).Should().BeTrue();
        queue.TryEnqueue(Queued(5)).Should().BeFalse();

        queue.Peek().OrderId.Should().Be(1);
        queue.Release();

        queue.TryEnqueue(Queued(5)).Should().BeTrue();
    }

    [Fact]
    public async Task CompletedQueue_ShouldKeepAcceptedOrdersAndRefuseNewOnes()
    {
        using var queue = new OrderQueue(4);
        queue.TryEnqueue(Queued(1));
        queue.Complete();
        queue.Complete();

        queue.TryEnqueue(Queued(2)).Should().BeFalse();
        var enqueue = async () => await queue.EnqueueAsync(Queued(2), CancellationToken.None);
        await enqueue.Should().ThrowAsync<InvalidOperationException>();

        queue.IsDrained.Should().BeFalse();
        queue.Release();
        queue.IsDrained.Should().BeTrue();
    }

    [Fact]
    public async Task ManyProducers_ShouldDeliverEveryOrderOnceAndInTheirOwnOrder()
    {
        const int producers = 4, perProducer = 200_000;
        using var queue = new OrderQueue(1024);

        var consumer = Task.Run(() =>
        {
            var last = new long[producers];
            long count = 0;
            while (!queue.IsDrained)
            {
                ref readonly var order = ref queue.Peek();
                if (Unsafe.IsNullRef(in order))
                {
                    queue.Park(10);
                    continue;
                }

                if (order.OrderId != last[order.AccountId] + 1) return -1;
                last[order.AccountId] = order.OrderId;
                count++;
                queue.Release();
            }

            return count;
        }, TestContext.Current.CancellationToken);

        await Task.WhenAll(Enumerable.Range(0, producers).Select(p => Task.Run(async () =>
        {
            for (var id = 1; id <= perProducer; id++)
                await queue.EnqueueAsync(Queued(id, accountId: p), CancellationToken.None);
        })));
        queue.Complete();

        (await consumer.WaitAsync(TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken))
            .Should().Be(producers * perProducer);
    }

    [Fact]
    public void ParkedConsumer_ShouldWakeForAnOrder()
    {
        using var queue = new OrderQueue(4);
        using var awake = new ManualResetEventSlim();
        var thread = new Thread(() =>
        {
            queue.Park(Timeout.Infinite);
            awake.Set();
        }) { IsBackground = true };
        thread.Start();

        queue.TryEnqueue(Queued(1));

        awake.Wait(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken).Should().BeTrue();
    }
}
