using System.Security.Cryptography;
using System.Text;
using Confluent.Kafka;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;
using FluentAssertions;
using static Emporion.MatchingEngine.Tests.EngineTestHelpers;

namespace Emporion.MatchingEngine.Tests.Unit;

public class EngineSnapshotTests
{
    private static readonly TopicPartition Orders = new("orders", 0);

    private static readonly Order RestingSell = new(1, OrderSide.Sell, 100, 10, accountId: 7, symbol: "EURUSD");
    private static readonly Order CrossingBuy = new(2, OrderSide.Buy, 100, 10, accountId: 8, symbol: "EURUSD");

    private static EngineOptions Options(TempDirectory directory, TimeSpan? interval = null, bool verify = false)
        => new()
        {
            SnapshotDirectory = directory.Path,
            SnapshotInterval = interval ?? TimeSpan.FromHours(1),
            RequireSnapshotVerification = verify,
            OrderPoolSize = 10_000
        };

    /// <summary>Runs an engine until one sell order from offset 5 rests, then stops it cleanly.</summary>
    private static async Task WriteSnapshotWithRestingOrderAsync(TempDirectory directory, string sourceId)
    {
        using var engine = CreateEngine(new FakeTradeProducer(), Options(directory), enableSnapshot: true);
        engine.PrepareReplay(sourceId, Log(0, 0));
        await engine.StartAsync(CancellationToken.None);
        await engine.SubmitAsync(RestingSell, new TopicPartitionOffset(Orders, 5));
        await engine.StopAsync(CancellationToken.None);
    }

    private static OrderLogPartition[] Log(long low, long high, long? committed = null)
        => [new OrderLogPartition(Orders, low, high, committed)];

    [Fact]
    public async Task Restart_ShouldRestoreRestingOrdersAndReplayPosition()
    {
        using var directory = new TempDirectory();
        await WriteSnapshotWithRestingOrderAsync(directory, "topic-a");

        var producer = new FakeTradeProducer();
        using var engine = CreateEngine(producer, Options(directory, verify: true), enableSnapshot: true);
        engine.LoadedSnapshotOffsets.Should().ContainKey(Orders).WhoseValue.Should().Be(5);
        engine.PrepareReplay("topic-a", Log(0, 6)).Should().Equal(new TopicPartitionOffset(Orders, 6));
        await engine.StartAsync(CancellationToken.None);

        await engine.SubmitAsync(CrossingBuy);
        await engine.StopAsync(CancellationToken.None);

        producer.ProducedCount.Should().Be(1);
        producer.LastMakerOrderId.Should().Be(RestingSell.Id);
    }

    [Fact]
    public async Task IdleEngine_ShouldSnapshotWithoutWaitingForMoreOrders()
    {
        using var directory = new TempDirectory();
        using var engine = CreateEngine(new FakeTradeProducer(),
            Options(directory, TimeSpan.FromMilliseconds(50)), enableSnapshot: true);
        await engine.StartAsync(CancellationToken.None);

        await engine.SubmitAsync(RestingSell);

        await WaitUntilAsync(() => File.Exists(directory.SnapshotFile), "idle snapshot");
        await engine.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task BusyEngine_ShouldSnapshotWhileOrdersAreStillQueued()
    {
        using var directory = new TempDirectory();
        using var engine = CreateEngine(new FakeTradeProducer(),
            Options(directory, TimeSpan.Zero), enableSnapshot: true);
        using var release = new ManualResetEventSlim();
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Everything is queued before the start, so the matching thread never goes idle before
        // it reaches the blocking order.
        for (var id = 1; id <= 600; id++)
            engine.EnqueueOrder(new Order(id, OrderSide.Sell, 100, 1, symbol: "EURUSD"));
        engine.TryEnqueueOrder(new OrderEnvelope(
            new Order(601, OrderSide.Sell, 100, 1, symbol: "EURUSD"),
            OnProcessed: _ =>
            {
                reached.SetResult();
                release.Wait(WaitLimit);
            }));

        await engine.StartAsync(CancellationToken.None);
        await reached.Task.WaitAsync(WaitLimit, TestContext.Current.CancellationToken);

        await WaitUntilAsync(() => File.Exists(directory.SnapshotFile), "snapshot under load");

        release.Set();
        await engine.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Snapshot_ShouldWaitForTradeDeliveryBeforeReplacingTheFile()
    {
        using var directory = new TempDirectory();
        var producer = new FakeTradeProducer { HoldDeliveries = true };
        using var engine = CreateEngine(producer,
            Options(directory, TimeSpan.FromMilliseconds(20)), enableSnapshot: true);

        engine.EnqueueOrder(RestingSell);
        engine.EnqueueOrder(CrossingBuy);
        await engine.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => producer.ProducedCount == 1, "trade produced");

        await Task.Delay(300, TestContext.Current.CancellationToken);
        File.Exists(directory.SnapshotFile).Should().BeFalse("the trade is not on the broker yet");

        producer.ReleaseDeliveries();

        await WaitUntilAsync(() => File.Exists(directory.SnapshotFile), "snapshot after delivery");
        await engine.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task SnapshotOfAnotherTopic_ShouldBeSetAsideAndNotRestored()
    {
        using var directory = new TempDirectory();
        await WriteSnapshotWithRestingOrderAsync(directory, "topic-a");

        var producer = new FakeTradeProducer();
        using var engine = CreateEngine(producer, Options(directory, verify: true), enableSnapshot: true);
        engine.PrepareReplay("topic-b", Log(0, 100)).Should().Equal(new TopicPartitionOffset(Orders, 0));

        engine.LoadedSnapshotOffsets.Should().BeEmpty();
        File.Exists(directory.SnapshotFile + ".stale").Should().BeTrue();

        await engine.StartAsync(CancellationToken.None);
        await engine.SubmitAsync(CrossingBuy);
        await engine.StopAsync(CancellationToken.None);
        producer.ProducedCount.Should().Be(0);
    }

    [Theory]
    [InlineData(0, 0)] // log ends before the replay position
    [InlineData(10, 20)] // needed offsets already deleted
    public async Task SnapshotWithMissingReplayOffsets_ShouldStopTheEngine(long low, long high)
    {
        using var directory = new TempDirectory();
        await WriteSnapshotWithRestingOrderAsync(directory, "topic-a");

        using var engine = CreateEngine(new FakeTradeProducer(),
            Options(directory, verify: true), enableSnapshot: true);

        var verify = () => engine.PrepareReplay("topic-a", Log(low, high));

        verify.Should().Throw<InvalidOperationException>().WithMessage("*Orders are missing*");
        File.Exists(directory.SnapshotFile).Should().BeTrue();
    }

    [Fact]
    public async Task VersionOneSnapshot_ShouldStillBeRestored()
    {
        using var directory = new TempDirectory();
        var book = new OrderBook(90, 110, 100);
        book.ProcessOrder(RestingSell, _ => { });

        // The previous format: offsets, books, SHA-256 (no header, no source id).
        using var payload = new MemoryStream();
        using (var writer = new BinaryWriter(payload, Encoding.UTF8, leaveOpen: true))
        {
            writer.Write(1);
            writer.Write(Orders.Topic);
            writer.Write(0);
            writer.Write(5L);
            writer.Write(1);
            writer.Write("EURUSD");
            book.WriteSnapshot(writer);
        }

        var bytes = payload.ToArray();
        await File.WriteAllBytesAsync(directory.SnapshotFile, [.. bytes, .. SHA256.HashData(bytes)],
            TestContext.Current.CancellationToken);

        var producer = new FakeTradeProducer();
        using var engine = CreateEngine(producer, Options(directory), enableSnapshot: true);
        await engine.StartAsync(CancellationToken.None);
        await engine.SubmitAsync(CrossingBuy);
        await engine.StopAsync(CancellationToken.None);

        engine.LoadedSnapshotOffsets.Should().ContainKey(Orders);
        producer.LastMakerOrderId.Should().Be(RestingSell.Id);
    }

    [Fact]
    public void CorruptSnapshot_ShouldBeKeptAsideAndStartEmpty()
    {
        using var directory = new TempDirectory();
        File.WriteAllBytes(directory.SnapshotFile, new byte[100]);

        using var engine = CreateEngine(new FakeTradeProducer(), Options(directory), enableSnapshot: true);

        engine.LoadedSnapshotOffsets.Should().BeEmpty();
        File.Exists(directory.SnapshotFile).Should().BeFalse();
        File.Exists(directory.SnapshotFile + ".stale").Should().BeTrue();
    }

    private static EngineOptions Lost(TempDirectory directory, MissingSnapshotPolicy policy)
        => Options(directory, verify: true) with { MissingSnapshot = policy };

    [Fact]
    public void MissingSnapshot_AfterOrdersWereProcessed_ShouldStopByDefaultAndWriteNothing()
    {
        using var directory = new TempDirectory();
        using (var engine = CreateEngine(new FakeTradeProducer(), Options(directory, verify: true), enableSnapshot: true))
        {
            var prepare = () => engine.PrepareReplay("topic-a", Log(0, 100, committed: 50));
            prepare.Should().Throw<InvalidOperationException>().WithMessage("*Engine:MissingSnapshot*");
        }

        File.Exists(directory.SnapshotFile).Should().BeFalse("an empty snapshot would hide the loss at the next start");
    }

    [Theory]
    [InlineData(MissingSnapshotPolicy.Replay, 0)]
    [InlineData(MissingSnapshotPolicy.StartEmpty, 50)]
    public void MissingSnapshotPolicy_ShouldDecideWhereReadingStarts(MissingSnapshotPolicy policy, long expected)
    {
        using var directory = new TempDirectory();
        using var engine = CreateEngine(new FakeTradeProducer(), Lost(directory, policy), enableSnapshot: true);

        engine.PrepareReplay("topic-a", Log(0, 100, committed: 50))
            .Should().Equal(new TopicPartitionOffset(Orders, expected));
    }

    [Fact]
    public void Replay_WithDeletedOrders_ShouldStop()
    {
        using var directory = new TempDirectory();
        using var engine = CreateEngine(
            new FakeTradeProducer(), Lost(directory, MissingSnapshotPolicy.Replay), enableSnapshot: true);

        var prepare = () => engine.PrepareReplay("topic-a", Log(10, 100, committed: 50));

        prepare.Should().Throw<InvalidOperationException>().WithMessage("*complete order log*");
    }

    [Fact]
    public void FirstStart_ShouldNotNeedADecision()
    {
        using var directory = new TempDirectory();
        using var engine = CreateEngine(new FakeTradeProducer(), Options(directory, verify: true), enableSnapshot: true);

        engine.PrepareReplay("topic-a", Log(0, 3)).Should().Equal(new TopicPartitionOffset(Orders, 0));
    }

    [Fact]
    public void SecondEngine_OnTheSameDirectory_ShouldBeRefused()
    {
        using var directory = new TempDirectory();
        using var first = CreateEngine(new FakeTradeProducer(), Options(directory), enableSnapshot: true);

        var second = () => CreateEngine(new FakeTradeProducer(), Options(directory), enableSnapshot: true);

        second.Should().Throw<InvalidOperationException>().WithMessage("*Another matching engine*");
    }

    [Fact]
    public async Task CompletedOrder_ShouldStayADuplicateAfterRestart()
    {
        using var directory = new TempDirectory();
        using (var engine = CreateEngine(new FakeTradeProducer(), Options(directory), enableSnapshot: true))
        {
            await engine.StartAsync(CancellationToken.None);
            await engine.SubmitAsync(RestingSell);
            (await engine.SubmitAsync(CrossingBuy)).FilledQuantity.Should().Be(10);
            await engine.StopAsync(CancellationToken.None);
        }

        using var restarted = CreateEngine(new FakeTradeProducer(), Options(directory), enableSnapshot: true);
        await restarted.StartAsync(CancellationToken.None);
        var ack = await restarted.SubmitAsync(CrossingBuy);
        await restarted.StopAsync(CancellationToken.None);

        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().Be((int)OrderResult.Rejected_DuplicateOrderId);
    }

    [Fact]
    public async Task ReplayAfterACrash_ShouldProduceIdenticalTrades()
    {
        async Task<List<TradeExecuted>> RunAsync()
        {
            using var directory = new TempDirectory();
            var producer = new FakeTradeProducer { Trades = new() };
            using var engine = CreateEngine(producer, Options(directory, verify: true), enableSnapshot: true);
            engine.PrepareReplay("topic-a", Log(0, 500));
            await engine.StartAsync(CancellationToken.None);
            var random = new Random(7);
            for (var i = 0; i < 500; i++)
                await engine.EnqueueOrderAsync(new OrderEnvelope(
                    new Order(i + 1, (OrderSide)random.Next(1, 3), random.Next(98, 103), random.Next(1, 50),
                        accountId: random.Next(1, 20), symbol: "EURUSD"),
                    new TopicPartitionOffset(Orders, i)), TestContext.Current.CancellationToken);
            await engine.StopAsync(CancellationToken.None);
            return [.. producer.Trades];
        }

        var first = await RunAsync();
        var second = await RunAsync();

        first.Should().NotBeEmpty();
        first.Select(t => t.Id).Should().OnlyHaveUniqueItems();
        first.Should().OnlyContain(t => t.LogId != 0 && t.MakerAccountId != 0 && t.TakerAccountId != 0);
        second.Select(t => (t.LogId, t.Id, t.MakerOrderId, t.TakerOrderId, t.Price, t.Quantity))
            .Should().Equal(first.Select(t => (t.LogId, t.Id, t.MakerOrderId, t.TakerOrderId, t.Price, t.Quantity)));
    }

    /// <summary>Queues orders the way they are read from the log: several per message.</summary>
    private static async Task EnqueueMessageAsync(EngineWorker engine, long offset, bool isComplete, params Order[] orders)
    {
        var window = engine.WatermarkTracker.WindowFor(Orders);
        for (var i = 0; i < orders.Length; i++)
            await engine.EnqueueOrderAsync(
                new OrderEnvelope(orders[i], new TopicPartitionOffset(Orders, offset),
                    Ticket: window.Enqueue(offset, endsMessage: isComplete && i == orders.Length - 1)),
                TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ReplayOfMessagesWithSeveralOrders_ShouldProduceIdenticalTrades()
    {
        async Task<List<TradeExecuted>> RunAsync()
        {
            using var directory = new TempDirectory();
            var producer = new FakeTradeProducer { Trades = new() };
            using var engine = CreateEngine(producer, Options(directory, verify: true), enableSnapshot: true);
            engine.PrepareReplay("topic-a", Log(0, 100));
            await engine.StartAsync(CancellationToken.None);
            var random = new Random(8);
            var id = 0;
            for (var offset = 0; offset < 100; offset++)
                await EnqueueMessageAsync(engine, offset, isComplete: true, [
                    .. Enumerable.Range(0, random.Next(1, 20)).Select(_ => new Order(
                        ++id, (OrderSide)random.Next(1, 3), random.Next(98, 103), random.Next(1, 50),
                        accountId: random.Next(1, 20), symbol: "EURUSD"))
                ]);
            await engine.StopAsync(CancellationToken.None);
            return [.. producer.Trades];
        }

        var first = await RunAsync();
        var second = await RunAsync();

        first.Should().NotBeEmpty();
        first.Select(t => t.Id).Should().OnlyHaveUniqueItems();
        second.Select(t => (t.LogId, t.Id, t.MakerOrderId, t.TakerOrderId, t.Price, t.Quantity))
            .Should().Equal(first.Select(t => (t.LogId, t.Id, t.MakerOrderId, t.TakerOrderId, t.Price, t.Quantity)));
    }

    [Fact]
    public async Task TradesOfAMessage_ShouldBeNumberedAcrossItsOrders()
    {
        var producer = new FakeTradeProducer { Trades = new() };
        using var directory = new TempDirectory();
        using var engine = CreateEngine(producer, Options(directory, verify: true), enableSnapshot: true);
        engine.PrepareReplay("topic-a", Log(0, 2));
        await engine.StartAsync(CancellationToken.None);

        await EnqueueMessageAsync(engine, 0, isComplete: true,
            new Order(1, OrderSide.Sell, 100, 30, accountId: 7, symbol: "EURUSD"),
            new Order(2, OrderSide.Buy, 100, 10, accountId: 8, symbol: "EURUSD"),
            new Order(3, OrderSide.Buy, 100, 10, accountId: 8, symbol: "EURUSD"));
        await EnqueueMessageAsync(engine, 1, isComplete: true,
            new Order(4, OrderSide.Buy, 100, 10, accountId: 8, symbol: "EURUSD"));
        await engine.StopAsync(CancellationToken.None);

        producer.Trades.Select(t => t.Id).Should().Equal(
            TradeIdentity.Create(0, 0, 0), TradeIdentity.Create(0, 0, 1), TradeIdentity.Create(0, 1, 0));
    }

    [Fact]
    public async Task Snapshot_ShouldWaitForTheEndOfAMessage()
    {
        using var directory = new TempDirectory();
        using var engine = CreateEngine(new FakeTradeProducer(),
            Options(directory, TimeSpan.FromMilliseconds(20)), enableSnapshot: true);
        await engine.StartAsync(CancellationToken.None);

        await EnqueueMessageAsync(engine, 0, isComplete: false, RestingSell);
        await WaitUntilAsync(() => engine.OrdersProcessed == 1, "the first order of the message");
        await Task.Delay(300, TestContext.Current.CancellationToken);
        File.Exists(directory.SnapshotFile).Should().BeFalse("the book holds only a part of the message");

        await EnqueueMessageAsync(engine, 0, isComplete: true,
            new Order(3, OrderSide.Sell, 101, 10, accountId: 7, symbol: "EURUSD"));

        await WaitUntilAsync(() => File.Exists(directory.SnapshotFile), "snapshot after the message");
        await engine.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task StopWithinAMessage_ShouldKeepThePreviousSnapshotAndReadTheMessageAgain()
    {
        using var directory = new TempDirectory();
        await WriteSnapshotWithRestingOrderAsync(directory, "topic-a");
        using (var engine = CreateEngine(new FakeTradeProducer(), Options(directory, verify: true), enableSnapshot: true))
        {
            engine.PrepareReplay("topic-a", Log(0, 7));
            await engine.StartAsync(CancellationToken.None);
            await EnqueueMessageAsync(engine, 6, isComplete: false, CrossingBuy);
            await engine.StopAsync(CancellationToken.None);
        }

        var producer = new FakeTradeProducer { Trades = new() };
        using var restarted = CreateEngine(producer, Options(directory, verify: true), enableSnapshot: true);

        restarted.PrepareReplay("topic-a", Log(0, 7)).Should().Equal(new TopicPartitionOffset(Orders, 6));
        await restarted.StartAsync(CancellationToken.None);
        await EnqueueMessageAsync(restarted, 6, isComplete: true, CrossingBuy);
        await restarted.StopAsync(CancellationToken.None);
        producer.Trades.Should().ContainSingle().Which.Id.Should().Be(TradeIdentity.Create(0, 6, 0));
    }
}
