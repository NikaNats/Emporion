using System.Buffers.Binary;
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

    [Fact]
    public void Batch_ShouldBeEncodedInTheOrderOfTheTradeIds()
    {
        var batch = new TradeBatch(capacity: 2); // grows
        batch.Items.Add(TradeWorkItem.Skip(3, 41));
        long[] ids = [30, 10, -5, 20, 11];
        foreach (var id in ids) TradeWorkItem.AddMessage(batch.Items, [Trade(id)], 3, 42, default(ActivityContext));

        // Batches are reused, a shorter one must not repeat trades of the one before.
        batch.Encode();
        Encoded().Should().Equal(-5, 10, 11, 20, 30);
        batch.Clear();
        TradeWorkItem.AddMessage(batch.Items, [Trade(8), Trade(7)], 3, 43, default(ActivityContext));
        batch.Encode();
        Encoded().Should().Equal(7, 8);

        IEnumerable<long> Encoded()
        {
            // 19 bytes of header; a row starts with its column count and LogId, length and value each.
            var data = batch.CopyData.Complete().ToArray();
            var rowSize = (data.Length - 19 - 2) / batch.CopyData.Rows;
            for (var row = 0; row < batch.CopyData.Rows; row++)
                yield return BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(19 + row * rowSize + 2 + 12 + 4));
        }
    }

    private static TradeMessage Trade(long id) => new() { Id = id, Symbol = "EURUSD" };
}
