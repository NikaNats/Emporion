using System.Diagnostics;
using Emporion.Protos;
using FluentAssertions;
using Xunit;

namespace Emporion.TradeProcessor.Tests.Pipeline;

public class TradeWorkItemTests
{
    [Fact]
    public void OnlyTheLastTradeOfAMessage_ShouldFinishTheMessage()
    {
        // A database batch can end after any trade. If it ended after the first or second one here and the
        // message counted as done, a crash before the next batch would lose the rest.
        List<TradeWorkItem> items = [TradeWorkItem.Skip(3, 41)];
        TradeMessage[] trades = [Trade(1), Trade(2), Trade(3)];

        TradeWorkItem.AddMessage(items, trades, partition: 3, offset: 42, default(ActivityContext));
        TradeWorkItem.AddMessage(items, trades.AsSpan(0, 1), partition: 3, offset: 43, default(ActivityContext));

        items.Select(i => (i.Record?.TradeId, i.Partition, i.Offset)).Should().Equal(
            (null, 3, 41), (1, 3, 41), (2, 3, 41), (3, 3, 42), (1, 3, 43));
    }

    private static TradeMessage Trade(long id) => new() { Id = id, Symbol = "EURUSD" };
}
