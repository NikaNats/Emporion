using FalconFX.MatchingEngine.Models;
using FalconFX.MatchingEngine.Services;
using FalconFX.Protos;
using FluentAssertions;
using Grpc.Core;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using static FalconFX.MatchingEngine.Tests.EngineTestHelpers;

namespace FalconFX.MatchingEngine.Tests.Services;

public class GrpcOrderStreamTests
{
    /// <summary>Mirrors the service's per-stream in-flight limit.</summary>
    private const int MaxInFlight = 16_384;

    private sealed class RequestStream(IReadOnlyList<SubmitOrderRequest> requests)
        : IAsyncStreamReader<SubmitOrderRequest>
    {
        private int _read;

        public int Read => Volatile.Read(ref _read);
        public SubmitOrderRequest Current { get; private set; } = new();

        public Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            if (_read == requests.Count) return Task.FromResult(false);

            Current = requests[_read];
            Volatile.Write(ref _read, _read + 1);
            return Task.FromResult(true);
        }
    }

    private sealed class ResponseStream(Task ready) : IServerStreamWriter<OrderExecutionAck>
    {
        public List<OrderExecutionAck> Acks { get; } = [];
        public WriteOptions? WriteOptions { get; set; }

        public Task WriteAsync(OrderExecutionAck message) => WriteAsync(message, CancellationToken.None);

        public async Task WriteAsync(OrderExecutionAck message, CancellationToken cancellationToken)
        {
            await ready.WaitAsync(cancellationToken);
            Acks.Add(message.Clone()); // the service reuses the message
        }
    }

    private static SubmitOrderRequest Sell(long id) => new()
    {
        Id = id, Side = 2, Price = 100, Quantity = 1, Symbol = "EURUSD"
    };

    [Fact]
    public async Task SlowReader_ShouldBeThrottledAndStillReceiveEveryAck()
    {
        const int count = 40_000;
        using var engine = CreateEngine(new FakeTradeProducer());
        await engine.StartAsync(CancellationToken.None);
        var service = new GrpcOrderService(new InProcessOrderLog(engine), NullLogger<GrpcOrderService>.Instance);
        var requests = new RequestStream(Enumerable.Range(1, count).Select(i => Sell(i)).ToList());
        var clientReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var responses = new ResponseStream(clientReady.Task);

        var call = service.StreamOrders(requests, responses, Substitute.For<ServerCallContext>());

        // One request beyond the limit is read and then waits for a free slot.
        await WaitUntilAsync(() => requests.Read > MaxInFlight, "stream back-pressure");
        await Task.Delay(200, TestContext.Current.CancellationToken);
        requests.Read.Should().Be(MaxInFlight + 1);

        clientReady.SetResult();
        await call.WaitAsync(WaitLimit, TestContext.Current.CancellationToken);
        await engine.StopAsync(CancellationToken.None);

        responses.Acks.Select(a => a.OrderId).Should().OnlyHaveUniqueItems().And.HaveCount(count);
    }

    [Fact]
    public async Task InvalidRequests_ShouldBeRejectedWithoutReachingTheBook()
    {
        using var engine = CreateEngine(new FakeTradeProducer());
        await engine.StartAsync(CancellationToken.None);
        var service = new GrpcOrderService(new InProcessOrderLog(engine), NullLogger<GrpcOrderService>.Instance);

        var noSide = Sell(1);
        noSide.Side = 0;
        var noSymbol = Sell(2);
        noSymbol.Symbol = "";
        var badType = Sell(3);
        badType.OrderType = (OrderType)42;
        var badAction = Sell(4);
        badAction.Action = (OrderAction)42;
        var unknownSymbol = Sell(5);
        unknownSymbol.Symbol = "NOPE";
        var cancelWithoutSymbol = new SubmitOrderRequest { Id = 6, Action = OrderAction.Cancel };
        var responses = new ResponseStream(Task.CompletedTask);

        await service.StreamOrders(
            new RequestStream([noSide, noSymbol, badType, badAction, unknownSymbol, cancelWithoutSymbol]), responses,
            Substitute.For<ServerCallContext>());
        await engine.StopAsync(CancellationToken.None);

        responses.Acks.Should().HaveCount(6).And.OnlyContain(a =>
            !a.Accepted && a.RejectReason == (int)OrderResult.Rejected_InvalidOrder);
        engine.OrdersProcessed.Should().Be(0);
    }
}
