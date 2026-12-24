using System.Runtime.CompilerServices;
using FalconFX.MatchingEngine.Models;
using FluentAssertions;

namespace FalconFX.MatchingEngine.Tests.Unit;

public class OrderQueueTests
{
    private static OrderEnvelope Envelope(long id) => new(new Order(id, OrderSide.Buy, 100, 1));

    [Fact]
    public void FullQueue_ShouldRefuseUntilASlotIsReleased()
    {
        using var queue = new OrderQueue(4);
        for (var id = 1; id <= 4; id++) queue.TryEnqueue(Envelope(id)).Should().BeTrue();
        queue.TryEnqueue(Envelope(5)).Should().BeFalse();

        queue.Peek().Order!.Value.Id.Should().Be(1);
        queue.Release();

        queue.TryEnqueue(Envelope(5)).Should().BeTrue();
    }

    [Fact]
    public async Task CompletedQueue_ShouldKeepAcceptedOrdersAndRefuseNewOnes()
    {
        using var queue = new OrderQueue(4);
        queue.TryEnqueue(Envelope(1));
        queue.Complete();
        queue.Complete();

        queue.TryEnqueue(Envelope(2)).Should().BeFalse();
        var enqueue = async () => await queue.EnqueueAsync(Envelope(2), CancellationToken.None);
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
                ref readonly var envelope = ref queue.Peek();
                if (Unsafe.IsNullRef(in envelope))
                {
                    queue.Park(10);
                    continue;
                }

                var order = envelope.Order!.Value;
                if (order.Id != last[order.AccountId] + 1) return -1;
                last[order.AccountId] = order.Id;
                count++;
                queue.Release();
            }

            return count;
        }, TestContext.Current.CancellationToken);

        await Task.WhenAll(Enumerable.Range(0, producers).Select(p => Task.Run(async () =>
        {
            for (var id = 1; id <= perProducer; id++)
                await queue.EnqueueAsync(
                    new OrderEnvelope(new Order(id, OrderSide.Buy, 100, 1, accountId: p)), CancellationToken.None);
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

        queue.TryEnqueue(Envelope(1));

        awake.Wait(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken).Should().BeTrue();
    }
}
