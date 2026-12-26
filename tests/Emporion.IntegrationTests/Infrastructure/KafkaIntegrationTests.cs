using Confluent.Kafka;
using Emporion.MarketMaker;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

namespace Emporion.IntegrationTests.Infrastructure;

public class KafkaIntegrationTests : IAsyncLifetime
{
    // Real Kafka Docker container initialized via Testcontainers
    private readonly KafkaContainer _kafkaContainer = new KafkaBuilder("confluentinc/cp-kafka:8.4.1")
        .Build();

    public async ValueTask InitializeAsync()
    {
        await _kafkaContainer.StartAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await _kafkaContainer.DisposeAsync();
    }

    [Fact]
    public async Task MarketMakerWorker_ShouldProduceValidProtobufOrders_ToKafkaTopic()
    {
        // Arrange
        var bootstrapServers = _kafkaContainer.GetBootstrapAddress();

        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:kafka"] = bootstrapServers
            })
            .Build();

        var logger = NullLogger<Worker>.Instance;
        var worker = new Worker(logger, config);

        var cancellationToken = TestContext.Current.CancellationToken;
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        // Act 1: Run MarketMaker Worker for 5 seconds
        var workerTask = worker.StartAsync(cts.Token);
        await Task.Delay(5000, cancellationToken);
        await cts.CancelAsync();

        try
        {
            await workerTask;
        }
        catch (OperationCanceledException)
        {
        }

        // Act 2: Consume messages from Kafka topic 'orders' (Using long key deserializer)
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = "test-verification-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<long, byte[]>(consumerConfig)
            .SetKeyDeserializer(Deserializers.Int64)
            .Build();

        consumer.Subscribe("orders");

        var consumeResult = consumer.Consume(TimeSpan.FromSeconds(10));

        // Assert: Verify Kafka contains valid Protobuf order batches
        consumeResult.Should().NotBeNull("MarketMaker should produce order messages to Kafka");
        consumeResult.Message.Key.Should().BeGreaterThan(0, "Kafka message key should contain valid OrderId");
        consumeResult.Message.Value.Should().NotBeNull();

        // The participants trade all instruments, so the first message can belong to any of them.
        var symbols = new[] { "EURUSD", "USDJPY", "BTCUSD" };
        var ids = new HashSet<long>();
        var partitions = new Dictionary<string, Partition>();
        var cancels = 0;
        for (var count = 0; count < 5_000;)
        {
            var orders = OrderBatch.Parser.ParseFrom(consumeResult.Message.Value).Orders;
            orders.Count.Should().BeInRange(1, OrderLogEntry.MaxOrders);
            orders.Select(o => o.Symbol).Distinct().Should().ContainSingle("the engine skips orders of another symbol");
            count += orders.Count;

            foreach (var order in orders)
            {
                order.Symbol.Should().BeOneOf(symbols);
                consumeResult.Message.Key.Should().Be(KafkaPartitioning.GetSymbolKey(order.Symbol));
                partitions.TryAdd(order.Symbol, consumeResult.Partition);
                consumeResult.Partition.Should().Be(partitions[order.Symbol]);

                if (order.Action == OrderAction.Cancel)
                {
                    ids.Should().Contain(order.Id, "an order is always sent before its cancel");
                    cancels++;
                }
                else
                {
                    // Orders are handed over in batches of reused memory: each must still arrive as itself.
                    ids.Add(order.Id).Should().BeTrue();
                    order.Side.Should().BeOneOf(1, 2); // 1 = Buy, 2 = Sell
                    order.Quantity.Should().BePositive();
                    order.AccountId.Should().BePositive();
                    if (order.OrderType != OrderType.Market) order.Price.Should().BePositive();
                }
            }

            consumeResult = consumer.Consume(TimeSpan.FromSeconds(10));
            consumeResult.Should().NotBeNull();
        }

        cancels.Should().BePositive();
    }
}