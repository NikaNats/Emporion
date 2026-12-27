using System.Buffers.Binary;
using System.Diagnostics;
using Emporion.Protos;
using FluentAssertions;
using Xunit;

namespace Emporion.TradeProcessor.Tests.Pipeline;

public class TradeInboxTests
{
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(30);

    [Fact]
    public void Batch_ShouldBeEncodedInTheOrderOfTheTradeIds()
    {
        var batch = new TradeBatch(expectedTrades: 2); // grows
        long[][] messages = [[30, 31], [20], [10], [11, 12], [], [-5]];
        foreach (var ids in messages) batch.Add([.. ids.Select(Trade)], 3, 42, default(ActivityContext));

        batch.Encode();
        EncodedIds(batch).Should().Equal(-5, 10, 11, 12, 20, 30, 31);

        // Batches are reused, a shorter one must not repeat trades of the one before.
        batch.Clear();
        batch.Add([Trade(8), Trade(7)], 3, 43, default(ActivityContext));
        batch.Encode();
        EncodedIds(batch).Should().Equal(7, 8);

        batch.Clear();
        batch.Add([Trade(9)], 3, 44, default(ActivityContext));
        batch.Encode();
        EncodedIds(batch).Should().Equal(9);
    }

    [Fact]
    public void Batch_ShouldKnowTheLastPriceOfEachSymbol()
    {
        var batch = new TradeBatch(expectedTrades: 10);
        batch.Add([Trade(1, "A", 5), Trade(2, "B", 6), Trade(3, "A", 7)], 0, 1, default(ActivityContext));
        batch.Add([Trade(4, "B", 8), Trade(5, "B", 9)], 0, 2, default(ActivityContext));

        batch.Prices.Should().Equal(new Dictionary<string, long> { ["A"] = 7, ["B"] = 9 });
    }

    [Fact]
    public void Message_ShouldNeverBeSplitBetweenBatches()
    {
        // The offset of a batch counts as done once it is stored. If the rest of a message were in the next
        // batch, a crash in between would lose it.
        var inbox = new TradeInbox(batchSize: 3, batches: 3);
        inbox.TryAdd([Trade(1), Trade(2)], 0, 7, default(ActivityContext)).Should().BeTrue();
        inbox.TryTake(onlyFull: true).Should().BeNull();
        inbox.TryAdd([Trade(3), Trade(4)], 0, 8, default(ActivityContext)).Should().BeTrue();
        inbox.TryAdd([Trade(5)], 0, 9, default(ActivityContext)).Should().BeTrue();

        var full = inbox.TryTake(onlyFull: true)!;
        full.Rows.Should().Be(4);
        full.Offsets.Should().Equal(new Dictionary<int, long> { [0] = 8 });
        inbox.TryTake(onlyFull: true).Should().BeNull();
        inbox.TryTake(onlyFull: false)!.Offsets.Should().Equal(new Dictionary<int, long> { [0] = 9 });
    }

    [Fact]
    public async Task UnreadableMessage_ShouldStillBeTakenForItsOffset()
    {
        var inbox = new TradeInbox(batchSize: 3, batches: 2);
        var changed = inbox.WaitAsync().AsTask();
        inbox.TryAdd([], 4, 7, default(ActivityContext)).Should().BeTrue();
        await changed.WaitAsync(WaitLimit, TestContext.Current.CancellationToken);
        inbox.Complete();

        inbox.IsFinished.Should().BeFalse();
        inbox.TryTake(onlyFull: false)!.Offsets.Should().ContainKey(4);
        inbox.IsFinished.Should().BeTrue();
    }

    [Fact]
    public async Task SlowStorage_ShouldHoldTheReaderBackWithoutLosingTrades()
    {
        const int messages = 20_000;
        var inbox = new TradeInbox(batchSize: 10, batches: 3);
        var reading = Task.Run(async () =>
        {
            for (var i = 0; i < messages; i++)
                while (!inbox.TryAdd([Trade(2 * i), Trade(2 * i + 1)], 0, i, default(ActivityContext)))
                    await inbox.WaitForRoomAsync(CancellationToken.None);
            inbox.Complete();
        }, TestContext.Current.CancellationToken);

        List<long> stored = [];
        await Task.Run(async () =>
        {
            while (!inbox.IsFinished)
            {
                if (inbox.TryTake(onlyFull: false) is not { } batch)
                {
                    await inbox.WaitAsync();
                    continue;
                }

                batch.Encode();
                stored.AddRange(EncodedIds(batch));
                inbox.Return(batch);
            }
        }, TestContext.Current.CancellationToken).WaitAsync(WaitLimit, TestContext.Current.CancellationToken);
        await reading;

        Assert.Equal(Enumerable.Range(0, 2 * messages).Select(i => (long)i), stored);
    }

    [Fact]
    public async Task WaitingReader_ShouldStopWhenCancelled()
    {
        using var cancellation = new CancellationTokenSource();
        var inbox = new TradeInbox(batchSize: 1, batches: 1);
        inbox.TryAdd([Trade(1)], 0, 1, default(ActivityContext)).Should().BeTrue();
        inbox.TryAdd([Trade(2)], 0, 2, default(ActivityContext)).Should().BeFalse();

        var waiting = inbox.WaitForRoomAsync(cancellation.Token).AsTask();
        await cancellation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => waiting.WaitAsync(WaitLimit, TestContext.Current.CancellationToken));
    }

    private static IEnumerable<long> EncodedIds(TradeBatch batch)
    {
        // 19 bytes of header; a row starts with its column count and LogId, length and value each.
        var data = batch.CopyData.Complete().ToArray();
        var rowSize = (data.Length - 19 - 2) / batch.CopyData.Rows;
        for (var row = 0; row < batch.CopyData.Rows; row++)
            yield return BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(19 + row * rowSize + 2 + 12 + 4));
    }

    private static TradeMessage Trade(long id) => Trade(id, "EURUSD", 1);

    private static TradeMessage Trade(long id, string symbol, long price)
        => new() { Id = id, Symbol = symbol, Price = price };
}
