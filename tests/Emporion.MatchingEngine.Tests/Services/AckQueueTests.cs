using Emporion.MatchingEngine.Models;
using Emporion.MatchingEngine.Services;
using FluentAssertions;
using static Emporion.MatchingEngine.Tests.EngineTestHelpers;

namespace Emporion.MatchingEngine.Tests.Services;

public class AckQueueTests
{
    private static OrderAck Ack(long id) => new(id, true, 0, "ok");

    [Fact]
    public async Task ManyWriters_ShouldNeverLeaveTheReaderAsleep()
    {
        const int writers = 3, perWriter = 200_000;
        var queue = new AckQueue();
        var add = Enumerable.Range(0, writers).Select(writer => Task.Run(() =>
        {
            for (var i = 0; i < perWriter; i++)
            {
                queue.Add(Ack((long)writer * perWriter + i));
                if (i % 100 == 0) Thread.SpinWait(500); // so that the reader goes to sleep again and again
            }
        })).ToArray();
        _ = Task.WhenAll(add).ContinueWith(_ => queue.Complete(writers * perWriter), TaskScheduler.Default);

        var next = new long[writers];
        await Task.Run(async () =>
        {
            while (await queue.TakeAsync(CancellationToken.None) is { Count: > 0 } acks)
                foreach (var ack in acks)
                    Assert.Equal(next[ack.OrderId / perWriter]++, ack.OrderId % perWriter); // in order per writer
        }).WaitAsync(WaitLimit, TestContext.Current.CancellationToken);

        next.Should().AllBeEquivalentTo((long)perWriter);
    }

    [Fact]
    public async Task Reader_ShouldWaitForAcksThatAreStillExpected()
    {
        var queue = new AckQueue();
        queue.Complete(total: 1);

        var take = queue.TakeAsync(CancellationToken.None).AsTask();
        take.IsCompleted.Should().BeFalse();
        queue.Add(Ack(7));

        (await take.WaitAsync(WaitLimit, TestContext.Current.CancellationToken)).Single().OrderId.Should().Be(7);
        (await queue.TakeAsync(CancellationToken.None)).Should().BeEmpty();
    }

    [Fact]
    public async Task Reader_ShouldNoticeCancellationWhenWoken()
    {
        using var cancellation = new CancellationTokenSource();
        var queue = new AckQueue();
        await using var registration = cancellation.Token.Register(queue.Wake);

        var take = queue.TakeAsync(cancellation.Token).AsTask();
        await cancellation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => take.WaitAsync(WaitLimit, TestContext.Current.CancellationToken));
    }
}
