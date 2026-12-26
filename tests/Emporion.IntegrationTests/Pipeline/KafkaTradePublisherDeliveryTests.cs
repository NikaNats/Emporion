using System.Diagnostics;
using System.Text;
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

        // The trades alternate between two instruments.
        string[] symbols = ["EURUSD", "GBPUSD"];
        long[] keys = [.. symbols.Select(KafkaPartitioning.GetSymbolKey)];
        TradeRoute[] routes = [.. symbols.Select((s, i) => new TradeRoute(keys[i], Encoding.UTF8.GetBytes(s)))];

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
            for (var i = 0; i < count; i++)
            {
                var ticket = tracker.CreateTicket(new TopicPartitionOffset("orders", 2, i));
                writer.Write(
                    new TradeMessage { Id = i, Price = 100, Symbol = symbols[i % 2] }, routes[i % 2], in ticket,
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
        var next = new Dictionary<long, int> { [keys[0]] = 0, [keys[1]] = 1 };
        var messages = 0;
        for (var received = 0; received < count; messages++)
        {
            var result = consumer.Consume(WaitLimit);
            Assert.NotNull(result);
            var trades = TradeBatch.Parser.ParseFrom(result.Message.Value).Trades;
            foreach (var trade in trades)
            {
                Assert.Equal(next[result.Message.Key], trade.Id);
                next[result.Message.Key] += 2;
            }

            // Only the traced trade carries its trace, so it is alone in its message.
            var isTraced = trades.Any(t => t.Id == tracedTrade);
            if (isTraced) Assert.Single(trades);
            Assert.Equal(
                isTraced ? activity.TraceId : default, KafkaTracing.Extract(result.Message.Headers).TraceId);
            received += trades.Count;
        }

        messages.Should().BeLessThan(count / 20, "consecutive trades of an instrument share a message");
        consumer.Close();
    }
}
