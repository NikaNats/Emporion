using FalconFX.MatchingEngine.Models;
using FalconFX.MatchingEngine.Services;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using static FalconFX.MatchingEngine.Tests.EngineTestHelpers;

namespace FalconFX.MatchingEngine.Tests.Unit;

public class EngineSafetyTests
{
    [Fact]
    public async Task Cancel_ShouldOnlySucceedForTheOwningAccount()
    {
        var producer = new FakeTradeProducer();
        using var engine = CreateEngine(producer);
        await engine.StartAsync(CancellationToken.None);
        await engine.SubmitAsync(new Order(1, OrderSide.Sell, 100, 10, accountId: 7, symbol: "EURUSD"));

        var intruder = await engine.SubmitAsync(OrderEnvelope.Cancel(1, accountId: 8, symbol: "EURUSD"));
        var owner = await engine.SubmitAsync(OrderEnvelope.Cancel(1, accountId: 7));

        intruder.Accepted.Should().BeFalse();
        owner.Accepted.Should().BeTrue();
        await engine.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task RiskRejection_ShouldUseItsOwnReasonRange()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        await engine.StartAsync(CancellationToken.None);

        var ack = await engine.SubmitAsync(new Order(1, OrderSide.Buy, 100, 1_000_000, symbol: "EURUSD"));

        ack.Accepted.Should().BeFalse();
        ack.RejectReason.Should().BeGreaterThan(OrderAck.RiskRejectReasonBase);
        await engine.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task TinyFarAwayOrder_ShouldNotBlockOtherTraders()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        await engine.StartAsync(CancellationToken.None);
        Task<OrderAck> Submit(long id, OrderSide side, long price, long account)
            => engine.SubmitAsync(new Order(id, side, price, 1, account, "USDJPY"));

        await Submit(1, OrderSide.Sell, 12_000, account: 1);
        await Submit(2, OrderSide.Buy, 12_000, account: 2); // the market is at 12,000
        await Submit(3, OrderSide.Buy, 11_500, account: 3); // now the best bid

        (await Submit(4, OrderSide.Buy, 12_400, account: 2)).Accepted.Should().BeTrue();
        await engine.StopAsync(CancellationToken.None);
    }

    [Theory]
    [InlineData(100 + (1L << 32))] // would truncate to a valid 32-bit level
    [InlineData(long.MaxValue)]
    [InlineData(long.MinValue)]
    public void OrderBook_ShouldRejectPricesOutsideTheLadderWithoutTruncating(long price)
    {
        var book = new OrderBook(90, 110, 100);

        var result = book.ProcessOrder(new Order(1, OrderSide.Buy, price, 10), _ => { });

        result.Should().NotBe(OrderResult.Success);
        book.GetBestBidPrice().Should().Be(-1);
    }

    [Fact]
    public void ShardedMatchingWithSnapshots_ShouldRequireAnExplicitOptIn()
    {
        Assert.SkipWhen(Environment.ProcessorCount < 2, "Sharding needs two processors.");

        var create = () => new EngineWorker(NullLogger<EngineWorker>.Instance, new FakeTradeProducer(),
            shardCount: 2, options: new EngineOptions { OrderPoolSize = 100 });

        create.Should().Throw<InvalidOperationException>().WithMessage("*AllowVolatileSharding*");
    }

    [Theory]
    [InlineData("Engine:ShardCount", "many")]
    [InlineData("Engine:QueueCapacity", "-1")]
    [InlineData("Engine:MissingSnapshot", "maybe")]
    [InlineData("Engine:MissingSnapshot", "7")]
    [InlineData("Engine:CompletedOrderWindow", "-1")]
    public void InvalidEngineSettings_ShouldFailAtStartup(string key, string value)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { [key] = value })
            .Build();

        var read = () => EngineOptions.FromConfiguration(configuration);

        read.Should().Throw<Exception>().WithMessage($"*{key}*");
    }

    [Fact]
    public async Task RateLimiter_ShouldDelayOnlyTheClientThatExceedsItsRate()
    {
        using var limiter = new OrderRateLimiter(ordersPerSecond: 10);
        var token = TestContext.Current.CancellationToken;

        for (var i = 0; i < 10; i++)
        {
            var burst = limiter.AcquireAsync("noisy", token);
            burst.IsCompletedSuccessfully.Should().BeTrue();
            (await burst).Should().BeTrue();
        }

        var throttled = limiter.AcquireAsync("noisy", token);
        throttled.IsCompleted.Should().BeFalse();
        limiter.AcquireAsync("quiet", token).IsCompletedSuccessfully.Should().BeTrue();
        (await throttled.AsTask().WaitAsync(WaitLimit, token)).Should().BeTrue();
    }

    [Fact]
    public void RateLimiter_WithZeroRate_ShouldBeDisabled()
    {
        using var limiter = new OrderRateLimiter(0);

        for (var i = 0; i < 100_000; i++)
            Assert.True(limiter.AcquireAsync("client", TestContext.Current.CancellationToken)
                .IsCompletedSuccessfully);
    }

    /// <summary>
    ///     Covers the matching thread only (ticket, risk check, book, trade publication), with a
    ///     producer that does no serialization. Kafka and gRPC allocations are not included.
    /// </summary>
    [Fact]
    public async Task MatchingThread_ShouldNotAllocatePerOrderInSteadyState()
    {
        const int warmup = 20_000;
        const int total = 60_000;
        var producer = new FakeTradeProducer();
        using var engine = CreateEngine(producer);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        long processed = 0, startBytes = 0, allocated = -1;

        Action<OrderAck> measure = _ =>
        {
            processed++;
            if (processed == warmup)
            {
                startBytes = GC.GetAllocatedBytesForCurrentThread();
            }
            else if (processed == total)
            {
                allocated = GC.GetAllocatedBytesForCurrentThread() - startBytes;
                done.SetResult();
            }
        };

        // Queued up front so the thread never parks. Cycle: rest, cancel, rest, trade.
        for (var i = 0; i < total; i += 4)
        {
            var sell = new Order(i + 1, OrderSide.Sell, 100, 10, accountId: 7, symbol: "EURUSD");
            var second = new Order(i + 2, OrderSide.Sell, 100, 10, accountId: 7, symbol: "EURUSD");
            var buy = new Order(i + 3, OrderSide.Buy, 100, 10, accountId: 8, symbol: "EURUSD");

            Assert.True(engine.TryEnqueueOrder(new OrderEnvelope(sell, OnProcessed: measure)));
            Assert.True(engine.TryEnqueueOrder(OrderEnvelope.Cancel(i + 1, 7, "EURUSD", onProcessed: measure)));
            Assert.True(engine.TryEnqueueOrder(new OrderEnvelope(second, OnProcessed: measure)));
            Assert.True(engine.TryEnqueueOrder(new OrderEnvelope(buy, OnProcessed: measure)));
        }

        await engine.StartAsync(CancellationToken.None);
        await done.Task.WaitAsync(WaitLimit, TestContext.Current.CancellationToken);
        await engine.StopAsync(CancellationToken.None);

        producer.ProducedCount.Should().Be(total / 4);
        allocated.Should().Be(0);
    }
}
