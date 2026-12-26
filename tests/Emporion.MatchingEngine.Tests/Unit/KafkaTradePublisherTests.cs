using Confluent.Kafka;
using Emporion.Protos;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;

namespace Emporion.MatchingEngine.Tests.Unit;

/// <summary>What can be checked without a broker; the integration tests cover delivery.</summary>
public class KafkaTradePublisherTests
{
    private static readonly TradeRoute Route = new(1, "EURUSD"u8.ToArray());

    [Fact]
    public async Task UndeliverableTrade_ShouldStopTheEngineAndHoldItsOffsetBack()
    {
        using var publisher = new KafkaTradePublisher(
            new ProducerConfig { BootstrapServers = "127.0.0.1:1", MessageTimeoutMs = 200, LingerMs = 0 },
            NullLogger<KafkaTradePublisher>.Instance);
        var tracker = new DeliveryWatermarkTracker();
        var ticket = tracker.CreateTicket(new TopicPartitionOffset("orders", 3, 10));
        var writer = publisher.CreateWriter();

        writer.Write(new TradeMessage { Id = 1, Symbol = "EURUSD" }, Route, in ticket, null);
        writer.Flush();
        ticket.Seal(trades: 1);

        await EngineTestHelpers.WaitUntilAsync(() => tracker.HasPermanentDeliveryFailure, "the failed delivery");
        tracker.ReadyOffsets.Should().BeEmpty();
    }

    [Fact]
    public async Task UndeliverableMessage_ShouldHoldBackEveryOrderInIt()
    {
        using var publisher = new KafkaTradePublisher(
            new ProducerConfig { BootstrapServers = "127.0.0.1:1", MessageTimeoutMs = 200, LingerMs = 0 },
            NullLogger<KafkaTradePublisher>.Instance);
        var writer = publisher.CreateWriter();
        var other = new TradeRoute(2, "GBPUSD"u8.ToArray());

        // Two orders logs, two instruments and more trades than fit into the messages of one batch.
        DeliveryWatermarkTracker[] trackers = [new(), new()];
        for (var i = 0; i < 10_000; i++)
        {
            var ticket = trackers[i % 2].CreateTicket(new TopicPartitionOffset("orders", 3, i));
            writer.Write(new TradeMessage { Id = i, Symbol = "" }, i % 3 == 0 ? Route : other, in ticket, null);
            ticket.Seal(trades: 1);
        }

        writer.Flush();

        foreach (var tracker in trackers)
        {
            await EngineTestHelpers.WaitUntilAsync(() => tracker.HasPermanentDeliveryFailure, "the failed delivery");
            tracker.ReadyOffsets.Should().BeEmpty();
        }
    }

    [Fact]
    public void InvalidSetting_ShouldNameTheProblem()
    {
        var config = new ProducerConfig { BootstrapServers = "127.0.0.1:1" };
        config.Set("no.such.setting", "1");

        var create = () => new KafkaTradePublisher(config, NullLogger<KafkaTradePublisher>.Instance);

        create.Should().Throw<InvalidOperationException>().WithMessage("*no.such.setting*");
    }
}
