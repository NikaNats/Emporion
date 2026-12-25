using FalconFX.MatchingEngine.Models;
using FluentAssertions;

namespace FalconFX.MatchingEngine.Tests.Unit;

/// <summary>
///     Compares the optimised book with the rules of an exchange, written down as simply as possible:
///     the best price trades first, at one price the oldest order trades first, and a trade happens at
///     the resting order's price.
/// </summary>
public class OrderBookReferenceModelTests
{
    private sealed record Resting(long Id, long Account, OrderSide Side, long Price, long Sequence)
    {
        public long Quantity { get; set; }
    }

    private readonly record struct Fill(
        long Price, long Quantity, long Maker, long Taker, long MakerAccount, long TakerAccount);

    private sealed class ReferenceBook(long minPrice, long maxPrice)
    {
        private readonly HashSet<(long, long)> _known = [];
        private long _sequence;

        public List<Resting> Orders { get; } = [];

        public IEnumerable<Resting> ByPriority(OrderSide side) => Orders
            .Where(o => o.Side == side)
            .OrderBy(o => side == OrderSide.Buy ? -o.Price : o.Price)
            .ThenBy(o => o.Sequence);

        public OrderResult Process(Order order, List<Fill> fills, List<long> selfTradeCancels)
        {
            var isMarket = order.ExecutionType == OrderExecutionType.Market;
            if (_known.Contains((order.Id, order.AccountId))) return OrderResult.Rejected_DuplicateOrderId;
            if (!isMarket && (order.Price < minPrice || order.Price > maxPrice))
                return OrderResult.Rejected_PriceOutOfRange;

            _known.Add((order.Id, order.AccountId));
            var isBuy = order.Side == OrderSide.Buy;
            var remaining = order.OriginalQuantity;
            foreach (var maker in ByPriority(isBuy ? OrderSide.Sell : OrderSide.Buy).ToList())
            {
                if (remaining == 0) break;
                if (!isMarket && (isBuy ? maker.Price > order.Price : maker.Price < order.Price)) break;
                if (maker.Account != 0 && maker.Account == order.AccountId)
                {
                    Orders.Remove(maker);
                    selfTradeCancels.Add(maker.Id);
                    continue;
                }

                var quantity = Math.Min(remaining, maker.Quantity);
                fills.Add(new Fill(maker.Price, quantity, maker.Id, order.Id, maker.Account, order.AccountId));
                remaining -= quantity;
                maker.Quantity -= quantity;
                if (maker.Quantity == 0) Orders.Remove(maker);
            }

            if (remaining > 0 && order.ExecutionType == OrderExecutionType.Limit)
                Orders.Add(new Resting(order.Id, order.AccountId, order.Side, order.Price, ++_sequence)
                {
                    Quantity = remaining
                });
            return OrderResult.Success;
        }

        public bool Cancel(long id, long account) => Orders.RemoveAll(o => o.Id == id && o.Account == account) == 1;
    }

    [Theory]
    [InlineData(90, 110, 10)]
    [InlineData(1, 262_200, 2)] // too many levels for the bitset, so searches are slow
    public void RandomOrders_ShouldTradeExactlyLikeTheReference(long minPrice, long maxPrice, int seeds)
    {
        for (var seed = 1; seed <= seeds; seed++)
        {
            var random = new Random(seed);
            var reference = new ReferenceBook(minPrice, maxPrice);
            var book = new OrderBook(minPrice, maxPrice, poolSize: 5_000, completedOrderWindow: 10_000);
            var middle = (minPrice + maxPrice) / 2;
            var levels = new BookLevel[10];

            for (var id = 1; id <= 4_000; id++)
            {
                if (random.Next(3) == 0)
                {
                    var target = random.Next(Math.Max(1, id - 200), id + 1);
                    var owner = target % 6;
                    book.CancelOrder(target, owner).Should().Be(reference.Cancel(target, owner));
                }

                var type = random.Next(10) switch
                {
                    0 => OrderExecutionType.Market,
                    1 => OrderExecutionType.ImmediateOrCancel,
                    _ => OrderExecutionType.Limit
                };
                // Now and then an ID is sent again or the price is outside the accepted range.
                var orderId = random.Next(50) == 0 ? random.Next(1, id + 1) : id;
                var price = type == OrderExecutionType.Market ? 0 : middle + random.Next(-12, 13);
                var order = new Order(orderId, random.Next(2) == 0 ? OrderSide.Buy : OrderSide.Sell, price,
                    random.Next(1, 40), orderId % 6, executionType: type);

                List<Fill> expected = [], actual = [];
                List<long> expectedCancels = [], actualCancels = [];
                var expectedResult = reference.Process(order, expected, expectedCancels);
                var result = book.ProcessOrder(order, t => actual.Add(new Fill(
                    t.Price, t.Quantity, t.MakerOrderId, t.TakerOrderId, t.MakerAccountId, t.TakerAccountId)),
                    1, actualCancels.Add);

                result.Should().Be(expectedResult);
                actual.Should().Equal(expected);
                actualCancels.Should().Equal(expectedCancels);
                book.GetBestBidPrice().Should().Be(reference.ByPriority(OrderSide.Buy).FirstOrDefault()?.Price ?? -1);
                book.GetBestAskPrice().Should().Be(reference.ByPriority(OrderSide.Sell).FirstOrDefault()?.Price ?? -1);
                foreach (var side in (OrderSide[])[OrderSide.Buy, OrderSide.Sell])
                    levels[..book.CopyDepth(side, levels)].Should().Equal(reference.ByPriority(side)
                        .GroupBy(o => o.Price)
                        .Select(g => new BookLevel(g.Key, g.Sum(o => o.Quantity)))
                        .Take(levels.Length));
            }

            reference.Orders.Should().NotBeEmpty();

            // A restored book shows the same depth.
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            book.WriteSnapshot(writer);
            writer.Flush();
            stream.Position = 0;
            var restored = new OrderBook(minPrice, maxPrice, poolSize: 5_000);
            using var reader = new BinaryReader(stream);
            restored.LoadSnapshot(reader);
            var restoredLevels = new BookLevel[10];
            foreach (var side in (OrderSide[])[OrderSide.Buy, OrderSide.Sell])
                restoredLevels[..restored.CopyDepth(side, restoredLevels)].Should()
                    .Equal(levels[..book.CopyDepth(side, levels)]);
        }
    }
}
