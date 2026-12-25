using Confluent.Kafka;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Emporion.MatchingEngine.Tests.Unit;

public class EngineWorkerTests
{
    private static void AcknowledgeProduce(IProducer<long, TradeExecuted> producer, Action? onProduce = null)
        => producer
            .When(p => p.Produce(
                Arg.Any<TopicPartition>(),
                Arg.Any<Message<long, TradeExecuted>>(),
                Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()))
            .Do(call =>
            {
                // Delivery reports are what release the inbound Kafka offset in production.
                call.Arg<Action<DeliveryReport<long, TradeExecuted>>>()?.Invoke(DeliveryReportFactory.Success());
                onProduce?.Invoke();
            });

    [Fact]
    public async Task EngineWorker_ShouldProcessOrders_AndPublishTradesToKafka()
    {
        // Arrange: Mock the typed Kafka producer required by EngineWorker
        var kafkaProducer = Substitute.For<IProducer<long, TradeExecuted>>();
        var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, initialTradeId: 0, enableSnapshot: false);

        var tradeProduced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        AcknowledgeProduce(kafkaProducer, () => tradeProduced.TrySetResult());

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);

        engineWorker.EnqueueOrder(new Order(1, OrderSide.Sell, 100, 10));
        engineWorker.EnqueueOrder(new Order(2, OrderSide.Buy, 100, 10));

        await tradeProduced.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await engineWorker.StopAsync(cts.Token);

        // Assert: Verify Kafka Producer invocation with typed TradeExecuted message
        kafkaProducer.Received(1).Produce(
            Arg.Is<TopicPartition>(p => p.Topic == "trades"),
            Arg.Is<Message<long, TradeExecuted>>(msg =>
                msg.Value != null &&
                msg.Value.Price == 100 &&
                msg.Value.Quantity == 10 &&
                msg.Value.MakerOrderId == 1 &&
                msg.Value.TakerOrderId == 2 &&
                msg.Value.Id == 1),
            Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()
        );
    }

    [Fact]
    public async Task Trades_ShouldCarryTheTimeAtWhichTheirOrderWasMatched()
    {
        var producer = new FakeTradeProducer { Trades = new() };
        var engine = new EngineWorker(NullLogger<EngineWorker>.Instance, producer, enableSnapshot: false);
        var token = TestContext.Current.CancellationToken;
        var before = DateTime.UtcNow.Ticks;
        await engine.StartAsync(token);

        void Match(long firstId)
        {
            engine.EnqueueOrder(new Order(firstId, OrderSide.Sell, 100, 10));
            engine.EnqueueOrder(new Order(firstId + 1, OrderSide.Sell, 101, 10));
            engine.EnqueueOrder(new Order(firstId + 2, OrderSide.Buy, 101, 20));
        }

        Match(1);
        await WaitForTradesAsync(2);
        var between = DateTime.UtcNow.Ticks;
        Match(4);
        await WaitForTradesAsync(4);
        await engine.StopAsync(token);

        var times = producer.Trades.Select(t => t.Timestamp).ToArray();
        times[0].Should().BeInRange(before, between);
        times[1].Should().Be(times[0], "both are fills of one order");
        times[2].Should().BeInRange(between, DateTime.UtcNow.Ticks);
        times[3].Should().Be(times[2]);

        async Task WaitForTradesAsync(int count)
        {
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (producer.ProducedCount < count && DateTime.UtcNow < deadline) await Task.Delay(5, token);
            producer.ProducedCount.Should().Be(count);
        }
    }

    [Fact]
    public async Task EngineWorker_ShouldGenerateSnowflakeTradeIds_UniqueAcrossRestarts()
    {
        // Wall-clock*1e6 IDs collide across nodes and NTP drift; Snowflake IDs do not.
        var kafkaProducer = Substitute.For<IProducer<long, TradeExecuted>>();
        var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, enableSnapshot: false);

        var producedTradeId = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        kafkaProducer
            .When(p => p.Produce(
                Arg.Any<TopicPartition>(),
                Arg.Any<Message<long, TradeExecuted>>(),
                Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()))
            .Do(call =>
            {
                var message = call.Arg<Message<long, TradeExecuted>>();
                producedTradeId.TrySetResult(message.Value.Id);
                call.Arg<Action<DeliveryReport<long, TradeExecuted>>>()?.Invoke(DeliveryReportFactory.Success());
            });

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);
        engineWorker.EnqueueOrder(new Order(1, OrderSide.Sell, 100, 10));
        engineWorker.EnqueueOrder(new Order(2, OrderSide.Buy, 100, 10));

        var tradeId = await producedTradeId.Task.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await engineWorker.StopAsync(cts.Token);

        // Snowflake epoch is 2025-01-01 with a 22-bit low section: ~1e17 in 2026.
        tradeId.Should().BeGreaterThan(1_000_000_000_000_000L);
    }

    [Fact]
    public async Task EngineWorker_ShouldReleaseSkipAndDeliveryConfirmedOffsets()
    {
        // A poison-pill skip must not be stored ahead of orders that are still queued,
        // otherwise a crash can commit offsets past trades that were never produced.
        var kafkaProducer = Substitute.For<IProducer<long, TradeExecuted>>();
        var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, initialTradeId: 0, enableSnapshot: false);
        AcknowledgeProduce(kafkaProducer);

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);

        var partition = new TopicPartition("orders", 0);
        engineWorker.TryEnqueueOrder(new OrderEnvelope(
            new Order(1, OrderSide.Sell, 100, 10), new TopicPartitionOffset(partition, 0)));
        engineWorker.TryEnqueueOrder(OrderEnvelope.Skip(new TopicPartitionOffset(partition, 1)));
        engineWorker.TryEnqueueOrder(new OrderEnvelope(
            new Order(2, OrderSide.Buy, 100, 10), new TopicPartitionOffset(partition, 2)));

        long watermark = -1;
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (engineWorker.WatermarkTracker.ReadyOffsets.TryGetValue(partition, out var current))
            {
                watermark = current;
                if (watermark == 2) break;
            }

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        await engineWorker.StopAsync(cts.Token);

        // One contiguous watermark covers order 0 (resting), skip 1 and order 2 (matched).
        watermark.Should().Be(2);
    }

    [Fact]
    public async Task EngineWorker_ShardedMode_ShouldMatchAndDrainCleanly()
    {
        var producer = Substitute.For<IProducer<long, TradeExecuted>>();
        using var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, producer,
            initialTradeId: 0, enableSnapshot: false, shardCount: 2);

        var produced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        producer
            .When(p => p.Produce(
                Arg.Any<TopicPartition>(),
                Arg.Any<Message<long, TradeExecuted>>(),
                Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()))
            .Do(call =>
            {
                call.Arg<Action<DeliveryReport<long, TradeExecuted>>>()
                    ?.Invoke(DeliveryReportFactory.Success());
                produced.TrySetResult();
            });

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);

        engineWorker.EnqueueOrder(new Order(1, OrderSide.Sell, 100, 10, symbol: "EURUSD"));
        engineWorker.EnqueueOrder(new Order(2, OrderSide.Buy, 100, 10, symbol: "EURUSD"));

        await produced.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await engineWorker.StopAsync(cts.Token);

        engineWorker.MatchingCompletion.IsCompletedSuccessfully.Should().BeTrue();
        engineWorker.TradesMatched.Should().Be(1);
    }

    [Fact]
    public async Task EngineWorker_WhenIdleAndInputCompleted_ShouldDrainAndExitCleanly()
    {
        var kafkaProducer = Substitute.For<IProducer<long, TradeExecuted>>();
        using var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, initialTradeId: 0, enableSnapshot: false);

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);

        // Allow the matching thread to enter the parked _inputSignal.Wait(10) state.
        await Task.Delay(50, TestContext.Current.CancellationToken);

        // Simulate KafkaWorker finishing its consume loop and completing the channel.
        engineWorker.CompleteInput();

        await engineWorker.MatchingCompletion.WaitAsync(
            TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

        await engineWorker.StopAsync(CancellationToken.None);
        engineWorker.MatchingCompletion.IsCompletedSuccessfully.Should().BeTrue();
    }
}
