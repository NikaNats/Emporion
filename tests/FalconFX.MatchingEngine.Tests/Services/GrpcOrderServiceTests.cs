using Confluent.Kafka;
using FalconFX.MatchingEngine.Models;
using FalconFX.MatchingEngine.Services;
using FalconFX.Protos;
using FluentAssertions;
using Grpc.Core;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace FalconFX.MatchingEngine.Tests.Services;

public class GrpcOrderServiceTests
{
    [Fact]
    public async Task StreamOrders_ShouldAcknowledgeEveryAcceptedOrder()
    {
        // Arrange: Mock the typed Kafka producer required by EngineWorker
        var kafkaProducer = Substitute.For<IProducer<long, TradeExecuted>>();
        var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, enableSnapshot: false);
        var service = new GrpcOrderService(new InProcessOrderLog(engineWorker), NullLogger<GrpcOrderService>.Instance);

        var tradeProduced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        kafkaProducer
            .When(p => p.Produce(
                Arg.Any<TopicPartition>(),
                Arg.Any<Message<long, TradeExecuted>>(),
                Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()))
            .Do(call =>
            {
                call.Arg<Action<DeliveryReport<long, TradeExecuted>>>()?.Invoke(DeliveryReportFactory.Success());
                tradeProduced.TrySetResult();
            });

        var requestStream = Substitute.For<IAsyncStreamReader<SubmitOrderRequest>>();
        var serverCallContext = Substitute.For<ServerCallContext>();

        var ordersToStream = new List<SubmitOrderRequest>
        {
            new() { Id = 1, Side = 1, Price = 100, Quantity = 10, Symbol = "EURUSD" },
            new() { Id = 2, Side = 2, Price = 100, Quantity = 10, Symbol = "EURUSD" }
        };

        var acks = new List<OrderExecutionAck>();
        var twoAcks = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var index = -1;
        // Keep the request stream open until BOTH acknowledgements have been written, so the
        // response pump cannot be completed before the matching thread emits them.
        requestStream.MoveNext(Arg.Any<CancellationToken>()).Returns(async _ =>
        {
            index++;
            if (index < ordersToStream.Count)
            {
                requestStream.Current.Returns(ordersToStream[index]);
                return true;
            }

            await twoAcks.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            return false;
        });

        var responseStream = Substitute.For<IServerStreamWriter<OrderExecutionAck>>();
        responseStream
            .WriteAsync(Arg.Any<OrderExecutionAck>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                lock (acks)
                {
                    acks.Add(call.Arg<OrderExecutionAck>().Clone());
                    if (acks.Count == 2) twoAcks.TrySetResult();
                }

                return Task.CompletedTask;
            });

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);

        // Act
        await service.StreamOrders(requestStream, responseStream, serverCallContext);
        await engineWorker.StopAsync(cts.Token);

        // Assert: both orders accepted with real per-order feedback on the response stream.
        acks.Should().HaveCount(2);
        acks.Should().OnlyContain(a => a.Accepted);

        kafkaProducer.Received(1).Produce(
            Arg.Is<TopicPartition>(p => p.Topic == "trades"),
            Arg.Any<Message<long, TradeExecuted>>(),
            Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()
        );
    }

    [Fact]
    public async Task StreamOrders_ClientHalfClosesImmediately_ShouldStillDeliverAllAcks()
    {
        var kafkaProducer = Substitute.For<IProducer<long, TradeExecuted>>();
        using var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, enableSnapshot: false);
        var service = new GrpcOrderService(new InProcessOrderLog(engineWorker), NullLogger<GrpcOrderService>.Instance);

        kafkaProducer
            .When(p => p.Produce(
                Arg.Any<TopicPartition>(),
                Arg.Any<Message<long, TradeExecuted>>(),
                Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()))
            .Do(call => call.Arg<Action<DeliveryReport<long, TradeExecuted>>>()
                ?.Invoke(DeliveryReportFactory.Success()));

        var requestStream = Substitute.For<IAsyncStreamReader<SubmitOrderRequest>>();
        var serverCallContext = Substitute.For<ServerCallContext>();

        var orders = new List<SubmitOrderRequest>
        {
            new() { Id = 1, Side = 1, Price = 100, Quantity = 10, Symbol = "EURUSD" },
            new() { Id = 2, Side = 2, Price = 100, Quantity = 10, Symbol = "EURUSD" }
        };

        var index = -1;
        // Half-close immediately after the last order: no artificial wait for acks.
        requestStream.MoveNext(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            index++;
            if (index < orders.Count)
            {
                requestStream.Current.Returns(orders[index]);
                return Task.FromResult(true);
            }

            return Task.FromResult(false);
        });

        var acks = new List<OrderExecutionAck>();
        var responseStream = Substitute.For<IServerStreamWriter<OrderExecutionAck>>();
        responseStream
            .WriteAsync(Arg.Any<OrderExecutionAck>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                lock (acks) acks.Add(call.Arg<OrderExecutionAck>().Clone());
                return Task.CompletedTask;
            });

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);

        await service.StreamOrders(requestStream, responseStream, serverCallContext);
        await engineWorker.StopAsync(cts.Token);

        acks.Should().HaveCount(2);
        acks.Should().OnlyContain(a => a.Accepted);
    }

    [Fact]
    public async Task StreamOrders_ClientDisconnectWithInFlightOrder_ShouldNotDisposeGateEarly()
    {
        var kafkaProducer = Substitute.For<IProducer<long, TradeExecuted>>();
        using var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, initialTradeId: 0, enableSnapshot: false);
        var service = new GrpcOrderService(new InProcessOrderLog(engineWorker), NullLogger<GrpcOrderService>.Instance);

        // Capture the delivery callback instead of invoking it: it fires AFTER the client
        // disconnects, which is exactly when a prematurely disposed gate used to throw.
        var callbacks = new List<Action<DeliveryReport<long, TradeExecuted>>>();
        kafkaProducer
            .When(p => p.Produce(
                Arg.Any<TopicPartition>(),
                Arg.Any<Message<long, TradeExecuted>>(),
                Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()))
            .Do(call =>
            {
                lock (callbacks) callbacks.Add(call.Arg<Action<DeliveryReport<long, TradeExecuted>>>());
            });

        var requestStream = Substitute.For<IAsyncStreamReader<SubmitOrderRequest>>();
        var serverCallContext = Substitute.For<ServerCallContext>();
        using var disconnect = new CancellationTokenSource();
        serverCallContext.CancellationToken.Returns(disconnect.Token);

        var index = -1;
        requestStream.MoveNext(Arg.Any<CancellationToken>()).Returns(async _ =>
        {
            index++;
            if (index == 0)
            {
                requestStream.Current.Returns(new SubmitOrderRequest
                {
                    Id = 2, Side = 1, Price = 100, Quantity = 10, Symbol = "EURUSD"
                });
                return true;
            }

            await Task.Delay(Timeout.Infinite, disconnect.Token);
            return false;
        });

        var responseStream = Substitute.For<IServerStreamWriter<OrderExecutionAck>>();
        responseStream.WriteAsync(Arg.Any<OrderExecutionAck>(), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token);
        engineWorker.EnqueueOrder(new Order(1, OrderSide.Sell, 100, 10));

        var streamTask = service.StreamOrders(requestStream, responseStream, serverCallContext);
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            lock (callbacks)
                if (callbacks.Count > 0) break;
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        // Simulate an immediate client disconnect while the order is still in the engine.
        disconnect.Cancel();
        await streamTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Action lateAck = () =>
        {
            Action<DeliveryReport<long, TradeExecuted>> callback;
            lock (callbacks) callback = callbacks[0];
            callback(DeliveryReportFactory.Success());
        };

        lateAck.Should().NotThrow("the in-flight gate must outlive pending orders");
        await engineWorker.StopAsync(cts.Token);
        engineWorker.MatchingCompletion.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public async Task StreamOrders_ClientAbortsWhileOrdersQueued_ShouldNotCrashMatchingEngine()
    {
        var producer = Substitute.For<IProducer<long, TradeExecuted>>();
        using var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, producer, initialTradeId: 0, enableSnapshot: false);
        var service = new GrpcOrderService(new InProcessOrderLog(engineWorker), NullLogger<GrpcOrderService>.Instance);

        producer
            .When(p => p.Produce(
                Arg.Any<TopicPartition>(),
                Arg.Any<Message<long, TradeExecuted>>(),
                Arg.Any<Action<DeliveryReport<long, TradeExecuted>>>()))
            .Do(call => call.Arg<Action<DeliveryReport<long, TradeExecuted>>>()
                ?.Invoke(DeliveryReportFactory.Success()));

        using var clientCts = new CancellationTokenSource();
        var context = Substitute.For<ServerCallContext>();
        context.CancellationToken.Returns(clientCts.Token);

        var stream = Substitute.For<IAsyncStreamReader<SubmitOrderRequest>>();
        var step = 0;
        stream.MoveNext(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            step++;
            if (step <= 5)
            {
                stream.Current.Returns(new SubmitOrderRequest
                {
                    Id = step, Side = 1, Price = 100, Quantity = 10, Symbol = "EURUSD"
                });
                if (step == 5) clientCts.Cancel(); // abort while orders are in-flight
                return Task.FromResult(true);
            }

            return Task.FromCanceled<bool>(clientCts.Token);
        });

        var response = Substitute.For<IServerStreamWriter<OrderExecutionAck>>();
        using var hostCts = new CancellationTokenSource();
        await engineWorker.StartAsync(hostCts.Token);

        // Resting sells so each gRPC buy produces a trade (and therefore a late ack).
        for (var i = 1; i <= 5; i++)
            engineWorker.EnqueueOrder(new Order(100 + i, OrderSide.Sell, 100, 10, symbol: "EURUSD"));

        await service.StreamOrders(stream, response, context);
        await Task.Delay(50, TestContext.Current.CancellationToken);

        await engineWorker.StopAsync(hostCts.Token);
        engineWorker.MatchingCompletion.IsCompletedSuccessfully.Should().BeTrue();
    }
}
