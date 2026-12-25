using System.Diagnostics;
using Confluent.Kafka;
using Emporion.MatchingEngine;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

namespace Emporion.IntegrationTests.Pipeline;

public class KafkaTradePublisherDeliveryTests : IAsyncLifetime
{
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(30);

    private readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:8.4.1").Build();

    public async ValueTask InitializeAsync() => await _kafka.StartAsync(TestContext.Current.CancellationToken);

    public ValueTask DisposeAsync() => _kafka.DisposeAsync();

    [Fact]
    public async Task Trades_ShouldArriveInOrder_AlsoWhenTheSendQueueIsFull()
    {
        const int count = 5_000, tracedTrade = 1_234;
        var bootstrap = _kafka.GetBootstrapAddress();
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["ConnectionStrings:kafka"] = bootstrap })
            .Build();
        await KafkaUtils.EnsureTopicExistsAsync(
            configuration, NullLogger.Instance, "trades", ct: TestContext.Current.CancellationToken);

        var tracker = new DeliveryWatermarkTracker();
        using var activity = new Activity("order").SetIdFormat(ActivityIdFormat.W3C);
        activity.ActivityTraceFlags = ActivityTraceFlags.Recorded;
        activity.Start();

        using (var publisher = new KafkaTradePublisher(
                   new ProducerConfig
                   {
                       BootstrapServers = bootstrap, Acks = Acks.All, EnableIdempotence = true,
                       QueueBufferingMaxMessages = 100
                   },
                   NullLogger<KafkaTradePublisher>.Instance))
        {
            var writer = publisher.CreateWriter();
            var route = new TradeRoute(KafkaPartitioning.GetSymbolKey("EURUSD"), "EURUSD"u8.ToArray());
            for (var i = 0; i < count; i++)
            {
                var ticket = tracker.CreateTicket(new TopicPartitionOffset("orders", 2, i));
                writer.Write(
                    new TradeMessage { Id = i, Price = 100, Symbol = "EURUSD" }, route, in ticket,
                    i == tracedTrade ? activity : null);
                ticket.Seal(trades: 1);
            }

            writer.Flush();
            publisher.WaitForDelivery(WaitLimit);
        }

        tracker.HasUnconfirmedDeliveries.Should().BeFalse();
        tracker.ReadyOffsets[new TopicPartition("orders", 2)].Should().Be(count - 1);

        using var consumer = new ConsumerBuilder<long, byte[]>(new ConsumerConfig
        {
            BootstrapServers = bootstrap, GroupId = "delivery-check", AutoOffsetReset = AutoOffsetReset.Earliest
        }).Build();
        consumer.Subscribe("trades");
        for (var i = 0; i < count; i++)
        {
            var result = consumer.Consume(WaitLimit);
            Assert.NotNull(result);
            Assert.Equal(KafkaPartitioning.GetSymbolKey("EURUSD"), result.Message.Key);
            Assert.Equal(i, TradeExecuted.Parser.ParseFrom(result.Message.Value).Id);
            Assert.Equal(
                i == tracedTrade ? activity.TraceId : default, KafkaTracing.Extract(result.Message.Headers).TraceId);
        }

        consumer.Close();
    }
}
