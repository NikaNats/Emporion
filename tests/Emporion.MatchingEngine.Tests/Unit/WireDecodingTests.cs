using Emporion.Protos;
using FluentAssertions;
using Google.Protobuf;

namespace Emporion.MatchingEngine.Tests.Unit;

/// <summary>The hand-written decoders must agree with the official parser.</summary>
public class WireDecodingTests
{
    private static readonly SymbolCache Symbols = new(["EURUSD", "GBPUSD"]);

    private static long AnyLong(Random random) => random.Next(4) switch
    {
        0 => 0,
        1 => random.Next(200),
        2 => random.NextInt64(),
        _ => -random.NextInt64()
    };

    private static string AnySymbol(Random random)
        => random.Next(4) switch { 0 => "", 1 => "EURUSD", 2 => "ლარი", _ => "S" + random.Next(1000) };

    private static SubmitOrderRequest RandomOrder(Random random) => new()
    {
        Id = AnyLong(random), Side = (int)AnyLong(random), Price = AnyLong(random), Quantity = AnyLong(random),
        Symbol = AnySymbol(random), AccountId = AnyLong(random), Action = (OrderAction)random.Next(-1, 4),
        OrderType = (OrderType)random.Next(-1, 5), CorrelationId = (ulong)AnyLong(random)
    };

    private static TradeExecuted RandomTrade(Random random) => new()
    {
        Id = AnyLong(random), MakerOrderId = AnyLong(random), TakerOrderId = AnyLong(random),
        Price = AnyLong(random), Quantity = AnyLong(random), Timestamp = AnyLong(random),
        Symbol = AnySymbol(random), LogId = AnyLong(random),
        MakerAccountId = AnyLong(random), TakerAccountId = AnyLong(random)
    };

    private static void ShouldMatch(SubmitOrderRequest expected, OrderMessage actual)
        => (actual.Id, actual.Side, actual.Price, actual.Quantity, actual.Symbol, actual.AccountId, actual.Action,
                actual.OrderType, (ulong)actual.CorrelationId, actual.IsMalformed)
            .Should().Be((expected.Id, expected.Side, expected.Price, expected.Quantity, expected.Symbol,
                expected.AccountId, expected.Action, expected.OrderType, expected.CorrelationId, false));

    [Fact]
    public void Orders_ShouldDecodeLikeTheOfficialParser()
    {
        var random = new Random(1);
        for (var i = 0; i < 20_000; i++)
        {
            var order = RandomOrder(random);
            ShouldMatch(order, OrderMessage.Decode(order.ToByteArray(), Symbols));
        }
    }

    [Fact]
    public void Trades_ShouldDecodeLikeTheOfficialParser()
    {
        var random = new Random(2);
        for (var i = 0; i < 20_000; i++)
        {
            var expected = RandomTrade(random);
            var actual = TradeMessage.Decode(expected.ToByteArray(), Symbols);

            ShouldMatch(expected, actual);
        }
    }

    [Fact]
    public void TradeBatches_ShouldBeIdenticalToTheOfficialBytesAndReadBack()
    {
        var random = new Random(4);
        var entry = new TradeLogEntry();
        for (var i = 0; i < 2_000; i++)
        {
            var expected = new TradeBatch();
            var buffer = new byte[64 * 1024];
            var length = 0;
            for (var count = random.Next(1, 200); count > 0; count--)
            {
                var trade = RandomTrade(random);
                if (random.Next(10) == 0) trade.Symbol = new string('X', random.Next(30, 65)); // two bytes of length
                expected.Trades.Add(trade);

                var symbol = System.Text.Encoding.UTF8.GetBytes(trade.Symbol);
                var decoded = TradeMessage.Decode(trade.ToByteArray(), Symbols);
                var target = buffer.AsSpan(length, TradeLogEntry.MaxAppendedSize(symbol.Length));
                length += TradeLogEntry.Append(target, in decoded, symbol);
            }

            Assert.True(buffer.AsSpan(0, length).SequenceEqual(expected.ToByteArray()));
            entry.Decode(buffer.AsSpan(0, length), Symbols);
            entry.Trades.Length.Should().Be(expected.Trades.Count);
            for (var t = 0; t < expected.Trades.Count; t++) ShouldMatch(expected.Trades[t], entry.Trades[t]);
        }
    }

    [Fact]
    public void SingleTradesOfEarlierVersions_ShouldStillBeReadable()
    {
        var random = new Random(5);
        var entry = new TradeLogEntry();
        for (var i = 0; i < 5_000; i++)
        {
            var expected = RandomTrade(random);
            expected.Quantity = 1; // never empty
            entry.Decode(expected.ToByteArray(), Symbols);

            entry.Trades.Length.Should().Be(1);
            ShouldMatch(expected, entry.Trades[0]);
        }
    }

    [Fact]
    public void DamagedTradeBatch_ShouldNotLeaveSomeOfItsTrades()
    {
        var batch = new TradeBatch
        {
            Trades = { new TradeExecuted { Id = 1, Symbol = "EURUSD" }, new TradeExecuted { Id = 2, Symbol = "EURUSD" } }
        };
        var bytes = batch.ToByteArray();
        var entry = new TradeLogEntry();

        entry.Decode(bytes, Symbols);
        entry.Trades.Length.Should().Be(2);

        // Cut off anywhere but between the two, which is a valid message with one trade.
        for (var length = 0; length < bytes.Length; length++)
        {
            entry.Decode(bytes.AsSpan(0, length), Symbols);
            entry.Trades.Length.Should().Be(length == bytes.Length / 2 ? 1 : 0, "{0} bytes were left", length);
        }

        // The second trade says that it is shorter than it is, but still within the message.
        bytes[bytes.Length / 2 + 1]--;
        entry.Decode(bytes, Symbols);
        entry.Trades.IsEmpty.Should().BeTrue();
    }

    [Fact]
    public void OrderBatches_ShouldBeIdenticalToTheOfficialBytesAndReadBack()
    {
        var random = new Random(9);
        var entry = new OrderLogEntry();
        for (var i = 0; i < 2_000; i++)
        {
            var expected = new OrderBatch();
            var buffer = new byte[64 * 1024];
            var length = 0;
            for (var count = random.Next(1, OrderLogEntry.MaxOrders + 1); count > 0; count--)
            {
                var order = RandomOrder(random);
                if (random.Next(10) == 0) order.Symbol = new string('X', random.Next(30, 65)); // two bytes of length
                expected.Orders.Add(order);

                var symbol = System.Text.Encoding.UTF8.GetBytes(order.Symbol);
                var target = buffer.AsSpan(length, OrderLogEntry.MaxAppendedSize(symbol.Length));
                length += OrderLogEntry.Append(target, order, (long)order.CorrelationId, symbol);
            }

            Assert.True(buffer.AsSpan(0, length).SequenceEqual(expected.ToByteArray()));
            entry.Decode(buffer.AsSpan(0, length), Symbols);
            entry.Orders.Length.Should().Be(expected.Orders.Count);
            for (var o = 0; o < expected.Orders.Count; o++) ShouldMatch(expected.Orders[o], entry.Orders[o]);
        }
    }

    [Fact]
    public void SingleOrdersOfEarlierVersions_ShouldStillBeReadable()
    {
        var random = new Random(10);
        var entry = new OrderLogEntry();
        for (var i = 0; i < 5_000; i++)
        {
            var expected = RandomOrder(random);
            expected.Quantity = 1; // never empty
            entry.Decode(expected.ToByteArray(), Symbols);

            entry.Orders.Length.Should().Be(1);
            ShouldMatch(expected, entry.Orders[0]);
        }
    }

    [Fact]
    public void DamagedOrderBatch_ShouldNotLeaveSomeOfItsOrders()
    {
        var order = new SubmitOrderRequest { Id = 1, Symbol = "EURUSD" };
        var bytes = new OrderBatch { Orders = { order, order } }.ToByteArray();
        var entry = new OrderLogEntry();

        // Cut off anywhere but between the two, which is a valid message with one order.
        for (var length = 0; length <= bytes.Length; length++)
        {
            entry.Decode(bytes.AsSpan(0, length), Symbols);
            entry.Orders.Length.Should().Be(
                length == bytes.Length ? 2 : length == bytes.Length / 2 ? 1 : 0, "{0} bytes were left", length);
        }
    }

    [Fact]
    public void OrderBatch_WithMoreOrdersThanAllowed_ShouldBeRejected()
    {
        var batch = new OrderBatch();
        for (var i = 1; i <= OrderLogEntry.MaxOrders; i++)
            batch.Orders.Add(new SubmitOrderRequest { Id = i, Symbol = "EURUSD" });
        var entry = new OrderLogEntry();

        entry.Decode(batch.ToByteArray(), Symbols);
        entry.Orders.Length.Should().Be(OrderLogEntry.MaxOrders);

        batch.Orders.Add(new SubmitOrderRequest { Id = 1000, Symbol = "EURUSD" });
        entry.Decode(batch.ToByteArray(), Symbols);
        entry.Orders.IsEmpty.Should().BeTrue();
    }

    private static void ShouldMatch(TradeExecuted expected, in TradeMessage actual)
        => (actual.Id, actual.LogId, actual.MakerOrderId, actual.TakerOrderId, actual.MakerAccountId,
                actual.TakerAccountId, actual.Price, actual.Quantity, actual.Timestamp, actual.Symbol)
            .Should().Be((expected.Id, expected.LogId, expected.MakerOrderId, expected.TakerOrderId,
                expected.MakerAccountId, expected.TakerAccountId, expected.Price, expected.Quantity,
                expected.Timestamp, expected.Symbol));

    [Fact]
    public void DamagedInput_ShouldBeRejectedOrReadLikeTheOfficialParser()
    {
        var random = new Random(3);
        for (var i = 0; i < 100_000; i++)
        {
            var bytes = RandomOrder(random).ToByteArray();
            if (random.Next(2) == 0) bytes = bytes[..random.Next(bytes.Length + 1)];
            for (var flips = random.Next(4); flips > 0 && bytes.Length > 0; flips--)
                bytes[random.Next(bytes.Length)] = (byte)random.Next(256);

            var actual = OrderMessage.Decode(bytes, Symbols);

            SubmitOrderRequest? expected = null;
            try
            {
                expected = SubmitOrderRequest.Parser.ParseFrom(bytes);
            }
            catch (InvalidProtocolBufferException)
            {
            }

            // Rejecting more is fine: the official parser also accepts field tags longer than 32 bits
            // and groups, which no producer of this message writes.
            if (actual.IsMalformed) continue;

            Assert.True(expected is not null, "Accepted invalid input " + Convert.ToHexString(bytes));
            ShouldMatch(expected, actual);
        }
    }

    [Fact]
    public void UnknownFields_ShouldBeSkipped()
    {
        var order = new SubmitOrderRequest { Id = 7, Side = 2, Price = 100, Quantity = 5, Symbol = "GBPUSD" };
        byte[] unknown =
        [
            0xA0, 0x01, 0x96, 0x01, // field 20, varint
            0xA9, 0x01, 1, 2, 3, 4, 5, 6, 7, 8, // field 21, fixed64
            0xB2, 0x01, 0x03, 1, 2, 3, // field 22, bytes
            0xBD, 0x01, 1, 2, 3, 4 // field 23, fixed32
        ];

        ShouldMatch(order, OrderMessage.Decode([.. unknown, .. order.ToByteArray(), .. unknown], Symbols));
    }

    [Fact]
    public void KnownSymbols_ShouldDecodeWithoutAllocating()
    {
        var bytes = new SubmitOrderRequest { Id = 1, Side = 1, Price = 100, Quantity = 5, Symbol = "EURUSD" }.ToByteArray();
        OrderMessage.Decode(bytes, Symbols);

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 10_000; i++) OrderMessage.Decode(bytes, Symbols);

        (GC.GetAllocatedBytesForCurrentThread() - before).Should().Be(0);
    }

    [Fact]
    public void TradeIds_ShouldBeUniqueAndRefuseToOverflow()
    {
        TradeIdentity.Create(0, 0, 0).Should().Be(0);
        new[]
        {
            TradeIdentity.Create(0, 0, 1), TradeIdentity.Create(0, 1, 0), TradeIdentity.Create(1, 0, 0),
            TradeIdentity.Create(TradeIdentity.MaxPartitions - 1, TradeIdentity.MaxOffset, TradeIdentity.MaxFillsPerOrder - 1)
        }.Should().OnlyHaveUniqueItems().And.OnlyContain(id => id > 0);

        var overflow = () => TradeIdentity.Create(0, TradeIdentity.MaxOffset + 1, 0);
        overflow.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void TradeIds_OfAMessageWithVeryManyTrades_ShouldStayUniqueAndRefuseToOverflow()
    {
        const int first = TradeIdentity.MaxFillsPerOrder;
        const int last = TradeIdentity.MaxFillsPerMessage - 1;
        int[] partitions = [0, 1, TradeIdentity.MaxPartitions - 1];
        long[] offsets = [0, 1, TradeIdentity.MaxWideOffset];
        int[] fills = [0, first - 1, first, first + 1, last];

        (from partition in partitions from offset in offsets from fill in fills
                select TradeIdentity.Create(partition, offset, fill))
            .Should().OnlyHaveUniqueItems();
        TradeIdentity.Create(0, 0, first).Should().BeNegative("it must differ from the first trade of the next message");

        Action[] overflows =
        [
            () => TradeIdentity.Create(0, 0, last + 1), () => TradeIdentity.Create(0, 0, -1),
            () => TradeIdentity.Create(0, TradeIdentity.MaxWideOffset + 1, first),
            () => TradeIdentity.Create(TradeIdentity.MaxPartitions, 0, first), () => TradeIdentity.Create(0, -1, 0)
        ];
        foreach (var overflow in overflows) overflow.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void EncodedTrade_ShouldBeIdenticalToTheOfficialBytes()
    {
        var random = new Random(7);
        for (var i = 0; i < 20_000; i++)
        {
            var expected = RandomTrade(random);
            var bytes = expected.ToByteArray();
            var symbol = System.Text.Encoding.UTF8.GetBytes(expected.Symbol);
            var buffer = new byte[TradeMessage.MaxEncodedSize(symbol.Length)];

            var length = TradeMessage.Decode(bytes, Symbols).Encode(buffer, symbol);

            Assert.True(buffer.AsSpan(0, length).SequenceEqual(bytes), expected.ToString());
        }
    }

    [Fact]
    public void EncodedOrder_ShouldBeIdenticalToTheOfficialBytes()
    {
        var random = new Random(8);
        for (var i = 0; i < 20_000; i++)
        {
            var expected = RandomOrder(random);
            var bytes = expected.ToByteArray();
            var symbol = System.Text.Encoding.UTF8.GetBytes(expected.Symbol);
            var buffer = new byte[OrderMessage.MaxEncodedSize(symbol.Length)];

            var length = OrderMessage.Encode(expected, (long)expected.CorrelationId, symbol, buffer);

            Assert.True(buffer.AsSpan(0, length).SequenceEqual(bytes), expected.ToString());
        }
    }

    [Fact]
    public void LargestTrade_ShouldFitIntoTheAnnouncedSize()
    {
        var symbol = new byte[64];
        var trade = new TradeMessage
        {
            Id = -1, LogId = -1, MakerOrderId = -1, TakerOrderId = -1, MakerAccountId = -1, TakerAccountId = -1,
            Price = -1, Quantity = -1, Timestamp = -1, Symbol = ""
        };

        trade.Encode(new byte[TradeMessage.MaxEncodedSize(symbol.Length)], symbol).Should().BePositive();
    }
}
