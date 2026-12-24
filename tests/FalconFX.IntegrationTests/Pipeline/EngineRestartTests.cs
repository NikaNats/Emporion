using Confluent.Kafka;
using Confluent.Kafka.Admin;
using FalconFX.MatchingEngine;
using FalconFX.MatchingEngine.Models;
using FalconFX.MatchingEngine.Services;
using FalconFX.Protos;
using FalconFX.ServiceDefaults;
using FluentAssertions;
using Google.Protobuf;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

namespace FalconFX.IntegrationTests.Pipeline;

/// <summary>
///     Runs the engine and its Kafka worker against a real broker to cover snapshot verification:
///     topic identity, watermarks and replay across restarts.
/// </summary>
public class EngineRestartTests : IAsyncLifetime
{
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(45);

    private readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:8.4.1").Build();
    private readonly string _snapshotDirectory = Directory.CreateTempSubdirectory("falconfx-restart-").FullName;

    private string SnapshotFile => Path.Combine(_snapshotDirectory, "orderbook.snapshot.bin");

    public async ValueTask InitializeAsync()
        => await _kafka.StartAsync(TestContext.Current.CancellationToken);

    public async ValueTask DisposeAsync()
    {
        await _kafka.DisposeAsync();
        Directory.Delete(_snapshotDirectory, recursive: true);
    }

    [Fact]
    public async Task Restart_ShouldKeepRestingOrders_UntilTheOrderTopicIsRecreated()
    {
        var token = TestContext.Current.CancellationToken;
        var bootstrap = _kafka.GetBootstrapAddress();

        // 1. A sell order rests in the book and the engine stops cleanly.
        await using (var first = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            await ProduceAsync(bootstrap, Order(1001, side: 2));
            await first.WaitForOrdersAsync(1);
        }

        File.Exists(SnapshotFile).Should().BeTrue();

        // 2. The buy arrives while the engine is down and must match the restored sell.
        await ProduceAsync(bootstrap, Order(1002, side: 1));
        await using (var second = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            await second.WaitForOrdersAsync(1);
            var trade = ConsumeTrade(bootstrap);
            trade.MakerOrderId.Should().Be(1001);
            trade.TakerOrderId.Should().Be(1002);

            // Leave another resting order behind for the next step.
            await ProduceAsync(bootstrap, Order(1003, side: 2));
            await second.WaitForOrdersAsync(2);
        }

        // 3. A recreated topic is a different log: the snapshot must not be applied to it.
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build())
            await admin.DeleteTopicsAsync(["orders"]);
        await Task.Delay(TimeSpan.FromSeconds(3), token);

        await using (var third = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            await WaitUntilAsync(() => File.Exists(SnapshotFile + ".stale"), third, "stale snapshot set aside");
            await ProduceAsync(bootstrap, Order(1004, side: 1));
            await third.WaitForOrdersAsync(1);
            third.Engine.TradesMatched.Should().Be(0);
        }
    }

    [Fact]
    public async Task OlderSnapshotAfterACrash_ShouldReplayTheSameTrades()
    {
        var bootstrap = _kafka.GetBootstrapAddress();
        await using (var first = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            first.NativeReads.Should().BeTrue();
            await ProduceAsync(bootstrap, Order(1, side: 2));
            await first.WaitForOrdersAsync(1);
        }

        var snapshotBeforeTheCrash = await File.ReadAllBytesAsync(SnapshotFile, TestContext.Current.CancellationToken);

        // Two trades happen after that snapshot ...
        await using (var second = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            await ProduceAsync(bootstrap, Order(2, side: 1), Order(3, side: 2), Order(4, side: 1));
            await second.WaitForOrdersAsync(3);
        }

        // ... and are lost from the engine's state, as after a kill.
        await File.WriteAllBytesAsync(SnapshotFile, snapshotBeforeTheCrash, TestContext.Current.CancellationToken);
        await using (var third = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
            await third.WaitForOrdersAsync(3);

        var trades = ConsumeTrades(bootstrap, 4);
        trades[2..].Select(t => (t.LogId, t.Id, t.MakerOrderId, t.TakerOrderId))
            .Should().Equal(trades[..2].Select(t => (t.LogId, t.Id, t.MakerOrderId, t.TakerOrderId)));
        trades[0].Id.Should().NotBe(trades[1].Id);
    }

    [Fact]
    public async Task LostSnapshot_ShouldStopTheEngineUntilSomeoneDecides()
    {
        var bootstrap = _kafka.GetBootstrapAddress();
        await using (var first = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            await ProduceAsync(bootstrap, Order(1, side: 2));
            await first.WaitForOrdersAsync(1);
        }

        File.Delete(SnapshotFile);

        await using (var undecided = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            var run = async () => await undecided.WorkerCompletion.WaitAsync(WaitLimit);
            await run.Should().ThrowAsync<InvalidOperationException>().WithMessage("*Engine:MissingSnapshot*");
        }

        await using var replayed = await RunningEngine.StartAsync(
            bootstrap, _snapshotDirectory, MissingSnapshotPolicy.Replay);
        await ProduceAsync(bootstrap, Order(2, side: 1));
        await replayed.WaitForOrdersAsync(2);
        replayed.Engine.TradesMatched.Should().Be(1, "the resting order was rebuilt from the log");
    }

    [Fact]
    public async Task AcknowledgedOrder_ShouldBeInTheLogAndSurviveTheLossOfTheEngineState()
    {
        var bootstrap = _kafka.GetBootstrapAddress();
        await using (var first = await RunningEngine.StartAsync(bootstrap, _snapshotDirectory))
        {
            var receiver = new AckReceiver();
            await first.OrderLog.AppendAsync(Order(1, side: 2), receiver, TestContext.Current.CancellationToken);
            var ack = await receiver.Ack.WaitAsync(WaitLimit, TestContext.Current.CancellationToken);
            (ack.Accepted, ack.OrderId, ack.RestingQuantity).Should().Be((true, 1L, 10L));
        }

        File.Delete(SnapshotFile);
        await using var second = await RunningEngine.StartAsync(
            bootstrap, _snapshotDirectory, MissingSnapshotPolicy.Replay);
        await ProduceAsync(bootstrap, Order(2, side: 1));
        await second.WaitForOrdersAsync(2);

        second.Engine.TradesMatched.Should().Be(1);
    }

    private sealed class AckReceiver : IOrderAckReceiver
    {
        private readonly TaskCompletionSource<OrderAck> _ack = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task<OrderAck> Ack => _ack.Task;
        public void OnAck(in OrderAck ack) => _ack.SetResult(ack);
    }

    private static SubmitOrderRequest Order(long id, int side) => new()
    {
        Id = id, Side = side, Price = 100, Quantity = 10, Symbol = "EURUSD"
    };

    private static async Task ProduceAsync(string bootstrap, params SubmitOrderRequest[] orders)
    {
        using var producer = new ProducerBuilder<long, byte[]>(
            new ProducerConfig { BootstrapServers = bootstrap }).Build();
        foreach (var order in orders)
            await producer.ProduceAsync("orders", new Message<long, byte[]>
            {
                Key = KafkaPartitioning.GetSymbolKey(order.Symbol),
                Value = order.ToByteArray()
            }, TestContext.Current.CancellationToken);
    }

    private static TradeExecuted ConsumeTrade(string bootstrap) => ConsumeTrades(bootstrap, 1)[0];

    private static List<TradeExecuted> ConsumeTrades(string bootstrap, int count)
    {
        using var consumer = new ConsumerBuilder<Ignore, byte[]>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = "restart-verification",
            AutoOffsetReset = AutoOffsetReset.Earliest
        }).Build();
        consumer.Subscribe("trades");

        var trades = new List<TradeExecuted>();
        while (trades.Count < count)
        {
            var result = consumer.Consume(WaitLimit);
            result.Should().NotBeNull("a trade should have been published");
            trades.Add(TradeExecuted.Parser.ParseFrom(result!.Message.Value));
        }

        consumer.Close();
        return trades;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, RunningEngine engine, string description)
    {
        var deadline = DateTime.UtcNow + WaitLimit;
        while (!condition())
        {
            engine.ThrowIfFaulted();
            Assert.True(DateTime.UtcNow < deadline, $"Timed out waiting for: {description}");
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }
    }

    private sealed class RunningEngine : IAsyncDisposable
    {
        private readonly IProducer<long, TradeExecuted> _producer;
        private readonly IConsumer<Ignore, OrderMessage> _consumer;
        private readonly IProducer<long, SubmitOrderRequest> _orders;
        private readonly KafkaWorker _worker;

        private RunningEngine(string bootstrap, string snapshotDirectory, MissingSnapshotPolicy missingSnapshot)
        {
            _producer = new ProducerBuilder<long, TradeExecuted>(
                    new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All, EnableIdempotence = true })
                .SetKeySerializer(ReusingInt64Serializer.Instance)
                .SetValueSerializer(ReusingProtobufSerializer<TradeExecuted>.Instance)
                .Build();
            _consumer = new ConsumerBuilder<Ignore, OrderMessage>(new ConsumerConfig
            {
                BootstrapServers = bootstrap,
                GroupId = "matching-engine",
                AutoOffsetReset = AutoOffsetReset.Error,
                EnableAutoCommit = true,
                EnableAutoOffsetStore = false
            }.ApplyHighThroughputFetch()).SetValueDeserializer(new OrderMessageDeserializer(new SymbolCache())).Build();
            _orders = new ProducerBuilder<long, SubmitOrderRequest>(
                    new ProducerConfig { BootstrapServers = bootstrap, LingerMs = 0 })
                .SetKeySerializer(ReusingInt64Serializer.Instance)
                .SetValueSerializer(ReusingProtobufSerializer<SubmitOrderRequest>.Instance)
                .Build();

            Engine = new EngineWorker(NullLogger<EngineWorker>.Instance, _producer, options: new EngineOptions
            {
                SnapshotDirectory = snapshotDirectory,
                RequireSnapshotVerification = true,
                MissingSnapshot = missingSnapshot,
                OrderPoolSize = 10_000
            });

            OrderLog = new KafkaOrderLog(Engine, _orders, NullLogger<KafkaOrderLog>.Instance);
            NativeReads = new OrderLogReader(_consumer, new SymbolCache(), readHeaders: false).IsNative;

            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?> { ["ConnectionStrings:kafka"] = bootstrap })
                .Build();
            _worker = new KafkaWorker(NullLogger<KafkaWorker>.Instance, Engine, _consumer, configuration);
        }

        public EngineWorker Engine { get; }
        public KafkaOrderLog OrderLog { get; }

        /// <summary>False when the allocation-free path does not fit the installed Kafka client.</summary>
        public bool NativeReads { get; }

        public Task WorkerCompletion => _worker.ExecuteTask!;

        public static async Task<RunningEngine> StartAsync(string bootstrap, string snapshotDirectory,
            MissingSnapshotPolicy missingSnapshot = MissingSnapshotPolicy.Stop)
        {
            var running = new RunningEngine(bootstrap, snapshotDirectory, missingSnapshot);
            await running.Engine.StartAsync(CancellationToken.None);
            await running._worker.StartAsync(CancellationToken.None);
            return running;
        }

        public Task WaitForOrdersAsync(long count)
            => WaitUntilAsync(() => Engine.OrdersProcessed >= count, this, $"{count} processed orders");

        public void ThrowIfFaulted()
        {
            if (_worker.ExecuteTask is { IsFaulted: true } worker) worker.GetAwaiter().GetResult();
            if (Engine.ExecuteTask is { IsFaulted: true } engine) engine.GetAwaiter().GetResult();
        }

        public async ValueTask DisposeAsync()
        {
            // Same order as the host: the Kafka worker stops first.
            await _worker.StopAsync(CancellationToken.None);
            await Engine.StopAsync(CancellationToken.None);
            _worker.Dispose();
            Engine.Dispose();
            _consumer.Dispose();
            _producer.Dispose();
            _orders.Dispose();
        }
    }}
