using Emporion.MatchingEngine.Models;
using FluentAssertions;

namespace Emporion.MatchingEngine.Tests.Unit;

/// <summary>Order IDs: unique per account, and remembered for a while after the order is finished.</summary>
public class OrderBookIdentityTests
{
    private static readonly TradeCallback Ignore = _ => { };

    private static Order Sell(long id, long account, long price = 100) => new(id, OrderSide.Sell, price, 10, account);
    private static Order Buy(long id, long account, long price = 100) => new(id, OrderSide.Buy, price, 10, account);

    [Fact]
    public void ResentOrder_AfterItWasFilled_ShouldNotTradeAgain()
    {
        var book = new OrderBook();
        book.ProcessOrder(Sell(1, 1), Ignore);
        book.ProcessOrder(Buy(2, 2), Ignore);
        book.ProcessOrder(Sell(3, 1), Ignore);
        var trades = 0;

        book.ProcessOrder(Buy(2, 2), _ => trades++).Should().Be(OrderResult.Rejected_DuplicateOrderId);
        book.ProcessOrder(Sell(1, 1), _ => trades++).Should().Be(OrderResult.Rejected_DuplicateOrderId);

        trades.Should().Be(0);
    }

    [Fact]
    public void ResentOrder_AfterItWasCancelled_ShouldBeRejected()
    {
        var book = new OrderBook();
        book.ProcessOrder(Sell(1, 1), Ignore);
        book.CancelOrder(1, 1).Should().BeTrue();

        book.CancelOrder(1, 1).Should().BeFalse();
        book.ProcessOrder(Sell(1, 1), Ignore).Should().Be(OrderResult.Rejected_DuplicateOrderId);
    }

    [Fact]
    public void CompletedOrders_ShouldBeRememberedForOneToTwoWindows()
    {
        var book = new OrderBook(poolSize: 10, completedOrderWindow: 2);
        void Finish(long id)
        {
            book.ProcessOrder(Sell(id, 1), Ignore).Should().Be(OrderResult.Success);
            book.CancelOrder(id, 1).Should().BeTrue();
        }

        for (var id = 1; id <= 4; id++) Finish(id);
        for (var id = 1; id <= 4; id++)
            book.ProcessOrder(Sell(id, 1), Ignore).Should().Be(OrderResult.Rejected_DuplicateOrderId);

        Finish(5);

        Finish(1); // the oldest two are forgotten
        book.ProcessOrder(Sell(3, 1), Ignore).Should().Be(OrderResult.Rejected_DuplicateOrderId);
    }

    [Fact]
    public void CompletedOrders_ShouldKnowExactlyTheLastOnes()
    {
        const int window = 1_000;
        var completed = new CompletedOrders(window);

        for (var id = 0; id < 10 * window; id++)
        {
            completed.Add(PrimitiveOrderMap.Hash(id, 1), id, 1);

            // The generation before the current one is known completely, older ones not at all.
            var oldest = Math.Max(0, (id / window - 1) * window);
            foreach (var probe in new[] { id, oldest, (oldest + id) / 2 })
                if (!completed.Contains(PrimitiveOrderMap.Hash(probe, 1), probe, 1))
                    Assert.Fail($"{probe} is not known after {id}.");
            foreach (var probe in new[] { id + 1, oldest - 1 })
                if (completed.Contains(PrimitiveOrderMap.Hash(probe, 1), probe, 1))
                    Assert.Fail($"{probe} is known after {id}.");
            if (completed.Contains(PrimitiveOrderMap.Hash(id, 2), id, 2))
                Assert.Fail($"{id} is known for an account that did not send it.");
        }
    }

    [Fact]
    public void RestoredBook_ShouldForgetAtTheSameMomentAsTheOriginal()
    {
        // Otherwise replaying the log after a crash could accept an order the first run rejected.
        for (var finished = 0; finished <= 12; finished++)
        {
            var original = new OrderBook(poolSize: 10, completedOrderWindow: 4);
            for (var id = 1; id <= finished; id++)
            {
                original.ProcessOrder(Sell(id, 1), Ignore);
                original.CancelOrder(id, 1);
            }

            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            original.WriteSnapshot(writer);
            original.WriteCompletedOrders(writer);
            writer.Flush();
            stream.Position = 0;
            var restored = new OrderBook(poolSize: 10, completedOrderWindow: 4);
            using var reader = new BinaryReader(stream);
            restored.LoadSnapshot(reader);
            restored.LoadCompletedOrders(reader);

            var random = new Random(finished);
            for (var i = 0; i < 200; i++)
            {
                var order = Sell(random.Next(1, 25), 1);
                restored.ProcessOrder(order, Ignore).Should().Be(original.ProcessOrder(order, Ignore));
                restored.CancelOrder(order.Id, 1).Should().Be(original.CancelOrder(order.Id, 1));
            }
        }
    }

    [Fact]
    public void Capture_ShouldHoldTheStateItBeganWith_WhileTheBookChanges()
    {
        for (var seed = 1; seed <= 30; seed++)
        {
            var random = new Random(seed);
            var book = new OrderBook(poolSize: 2_000, completedOrderWindow: 50);
            var nextId = 0;

            void Change(int orders)
            {
                for (var i = 0; i < orders; i++)
                {
                    if (random.Next(3) == 0)
                        book.CancelOrder(random.Next(Math.Max(1, nextId - 1_500), nextId + 1), 1);
                    var side = random.Next(2) == 0 ? OrderSide.Buy : OrderSide.Sell;
                    var price = side == OrderSide.Buy ? random.Next(95, 101) : random.Next(100, 106);
                    book.ProcessOrder(new Order(++nextId, side, price, random.Next(1, 20), 1 + nextId % 2), Ignore);
                }
            }

            for (var round = 0; round < 5; round++)
            {
                Change(random.Next(0, 1_500));
                book.BeginCapture();
                while (!book.ContinueCapture(int.MaxValue)) { }

                var expected = Written(book);

                book.BeginCapture();
                Change(random.Next(0, 5));
                while (!book.ContinueCapture(1)) Change(random.Next(0, 60));
                Change(100);

                Written(book).Should().Equal(expected);
            }
        }

        static byte[] Written(OrderBook book)
        {
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            book.WriteCapture(writer);
            writer.Flush();
            return stream.ToArray();
        }
    }

    [Fact]
    public void SameId_OfDifferentAccounts_ShouldBeIndependent()
    {
        var book = new OrderBook();
        book.ProcessOrder(Sell(1, account: 1), Ignore).Should().Be(OrderResult.Success);
        book.ProcessOrder(Sell(1, account: 2, price: 101), Ignore).Should().Be(OrderResult.Success);

        book.CancelOrder(1, accountId: 3).Should().BeFalse("the account owns no such order");
        book.CancelOrder(1, accountId: 1).Should().BeTrue();

        Trade? trade = null;
        book.ProcessOrder(Buy(9, account: 3, price: 101), t => trade = t);
        trade!.Value.MakerAccountId.Should().Be(2);
        trade.Value.TakerAccountId.Should().Be(3);
    }

    [Fact]
    public void SelfTradePrevention_ShouldReportTheCancelledOrder()
    {
        var book = new OrderBook();
        book.ProcessOrder(Sell(1, account: 7), Ignore);
        var cancelled = new List<long>();

        book.ProcessOrder(Buy(2, account: 7), Ignore, onSelfTradeCancel: cancelled.Add);

        cancelled.Should().Equal(1);
    }

    [Fact]
    public void LongRandomRun_ShouldAgreeWithASimpleModel()
    {
        // Small window and pool, so slots of the order index are reused constantly.
        const int window = 50;
        var book = new OrderBook(90, 110, poolSize: 200, completedOrderWindow: window);
        var resting = new HashSet<(long, long)>();
        var completed = new HashSet<(long, long)>();
        var previous = new HashSet<(long, long)>();
        var random = new Random(3);

        void Finish((long, long) key)
        {
            if (completed.Count == window) (previous, completed) = (completed, []);
            completed.Add(key);
        }

        for (var i = 0; i < 100_000; i++)
        {
            var key = ((long)random.Next(1, 300), (long)random.Next(1, 3));
            if (random.Next(2) == 0)
            {
                var wasResting = resting.Remove(key);
                book.CancelOrder(key.Item1, key.Item2).Should().Be(wasResting);
                if (wasResting) Finish(key);
                continue;
            }

            var known = resting.Contains(key) || completed.Contains(key) || previous.Contains(key);
            var result = book.ProcessOrder(Sell(key.Item1, key.Item2), Ignore);
            if (known)
                result.Should().Be(OrderResult.Rejected_DuplicateOrderId);
            else if (resting.Count < 200)
            {
                result.Should().Be(OrderResult.Success);
                resting.Add(key);
            }
            else
                result.Should().Be(OrderResult.Rejected_PoolExhausted);
        }
    }
}
