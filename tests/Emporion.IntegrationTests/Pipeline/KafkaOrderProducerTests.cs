using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Emporion.MatchingEngine.Services;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.Kafka;

namespace Emporion.IntegrationTests.Pipeline;

public class KafkaOrderProducerTests
{
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(30);

    private static SubmitOrderRequest Order(long id) => new()
    {
        Id = id, Side = 1, Price = 100, Quantity = 10, Symbol = "EURUSD", AccountId = 7
    };

    [Fact]
    public async Task Orders_ShouldArriveInOrder_AlsoWhenOneOfThemIsTraced()
    {
        const int count = 5_000, tracedOrder = 1_234;
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:8.4.1").Build();
        await kafka.StartAsync(TestContext.Current.CancellationToken);
        var bootstrap = kafka.GetBootstrapAddress();
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["ConnectionStrings:kafka"] = bootstrap })
            .Build();
        await KafkaUtils.EnsureTopicExistsAsync(
            configuration, NullLogger.Instance, "orders", ct: TestContext.Current.CancellationToken);

        using var activity = new Activity("order").SetIdFormat(ActivityIdFormat.W3C);
        activity.ActivityTraceFlags = ActivityTraceFlags.Recorded;
        using var producer = new KafkaOrderProducer(
            new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All, EnableIdempotence = true },
            NullLogger<KafkaOrderProducer>.Instance, traceOrders: true);
        var failures = 0;
        producer.Failed = (_, _, _) => Interlocked.Increment(ref failures);

        Activity.Current = null; // the test runner may trace this test itself
        var batch = producer.CreateBatch();
        for (var i = 0; i < count; i++)
        {
            if (i == tracedOrder) activity.Start();
            batch.Add(Order(i), correlationId: i + 1);
            if (i == tracedOrder) activity.Stop();
        }

        batch.Flush();

        using var consumer = new ConsumerBuilder<long, byte[]>(new ConsumerConfig
        {
            BootstrapServers = bootstrap, GroupId = "order-check", AutoOffsetReset = AutoOffsetReset.Earliest
        }).Build();
        consumer.Subscribe("orders");
        int received = 0, messages = 0;
        for (; received < count; messages++)
        {
            var result = consumer.Consume(WaitLimit);
            Assert.NotNull(result);
            Assert.Equal(KafkaPartitioning.GetSymbolKey("EURUSD"), result.Message.Key);

            // The trace is a header, so the traced order is alone in its message.
            var orders = OrderBatch.Parser.ParseFrom(result.Message.Value).Orders;
            var isTraced = received == tracedOrder;
            if (isTraced) Assert.Single(orders);
            Assert.Equal(
                isTraced ? activity.TraceId : default, KafkaTracing.Extract(result.Message.Headers).TraceId);
            foreach (var order in orders)
            {
                var expected = Order(received++);
                expected.CorrelationId = (ulong)received;
                Assert.Equal(expected, order);
            }
        }

        messages.Should().BeLessThan(count / 20, "consecutive orders of an instrument share a message");
        consumer.Close();
        failures.Should().Be(0);
    }

    [Fact]
    public async Task UnreachableBroker_ShouldReportEveryOrderAsNotSent()
    {
        using var producer = new KafkaOrderProducer(
            new ProducerConfig
            {
                BootstrapServers = "localhost:1", MessageTimeoutMs = 1_000, Acks = Acks.All, EnableIdempotence = true
            },
            NullLogger<KafkaOrderProducer>.Instance);
        var failures = new ConcurrentQueue<(long CorrelationId, bool MayExecute)>();
        producer.Failed = (correlationId, mayExecute, _) => failures.Enqueue((correlationId, mayExecute));

        var batch = producer.CreateBatch();
        for (var i = 1; i <= 300; i++) batch.Add(Order(i), correlationId: i);
        batch.Flush();

        var waiting = Stopwatch.StartNew();
        while (failures.Count < 300 && waiting.Elapsed < WaitLimit)
            await Task.Delay(50, TestContext.Current.CancellationToken);

        failures.Select(f => f.CorrelationId).Should().BeEquivalentTo(Enumerable.Range(1, 300).Select(i => (long)i));
        failures.Should().OnlyContain(f => !f.MayExecute);
    }
}
