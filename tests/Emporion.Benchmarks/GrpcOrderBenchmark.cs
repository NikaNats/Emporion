using System.Diagnostics;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using Emporion.AppHost;
using Emporion.Protos;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;

namespace Emporion.Benchmarks;

/// <summary>
///     Measures orders that arrive through gRPC, from the client's request to its acknowledgement. The
///     acknowledgement follows only after the order was written to Kafka, read back and executed, so
///     the round trip contains two passes through the broker.
/// </summary>
public static class GrpcOrderBenchmark
{
    private const int ThroughputOrders = 1_000_000;
    private const int BatchedOrders = 4_000_000;
    private const int Streams = 4;
    private const int Window = 8_192;

    // Raw bytes on both sides keep the client cheap, because it shares the machine with the server.
    private static readonly Marshaller<byte[]> Bytes = Marshallers.Create(static b => b, static b => b);

    private static readonly Method<byte[], byte[]> StreamOrders = new(
        MethodType.DuplexStreaming, "trading.OrderService", "StreamOrders", Bytes, Bytes);

    private static readonly Method<SubmitOrderBatch, OrderExecutionAckBatch> StreamOrderBatches = new(
        MethodType.DuplexStreaming, "trading.OrderService", "StreamOrderBatches",
        Marshallers.Create(static b => b.ToByteArray(), SubmitOrderBatch.Parser.ParseFrom),
        Marshallers.Create(static b => b.ToByteArray(), OrderExecutionAckBatch.Parser.ParseFrom));

    private const int BatchSize = 100;

    private static long _nextId = Stopwatch.GetTimestamp();

    /// <param name="address">A running engine, or null to start the whole system.</param>
    public static async Task RunAsync(string? address)
    {
        if (address is not null)
        {
            await MeasureAsync(address).ConfigureAwait(false);
            return;
        }

        Environment.SetEnvironmentVariable("BENCHMARK_MODE", "true");
        var appHost = await DistributedApplicationTestingBuilder.CreateAsync<AppHostProgram>().ConfigureAwait(false);

        // In development every order would be traced. Production traces 1% of the streams.
        appHost.CreateResourceBuilder<IResourceWithEnvironment>("matching-engine")
            .WithEnvironment("OTEL_EXPORTER_OTLP_ENDPOINT", "");

        await using var app = await appHost.BuildAsync().ConfigureAwait(false);
        await app.StartAsync().ConfigureAwait(false);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("matching-engine")
            .WaitAsync(TimeSpan.FromMinutes(2)).ConfigureAwait(false);
        await MeasureAsync(app.GetEndpoint("matching-engine", "https").ToString()).ConfigureAwait(false);
    }

    private static async Task MeasureAsync(string address)
    {
        using var channel = GrpcChannel.ForAddress(address, new GrpcChannelOptions
        {
            HttpHandler = new SocketsHttpHandler
            {
                EnableMultipleHttp2Connections = true,
                SslOptions = { RemoteCertificateValidationCallback = static (_, _, _, _) => true } // local only
            }
        });
        var invoker = channel.CreateCallInvoker();

        await RunStreamsAsync(invoker, 200_000).ConfigureAwait(false); // warm-up

        var elapsed = await RunStreamsAsync(invoker, ThroughputOrders).ConfigureAwait(false);
        Console.WriteLine($"gRPC throughput:          {ThroughputOrders / elapsed.TotalSeconds:N0} orders/sec " +
                          $"({Streams} streams, {Window:N0} orders in flight each)");

        Print("one at a time", await MeasureLatencyAsync(invoker, 3_000, ordersPerMs: 0).ConfigureAwait(false));
        Print("10,000 orders/s", await MeasureLatencyAsync(invoker, 50_000, ordersPerMs: 10).ConfigureAwait(false));

        await RunBatchStreamsAsync(invoker, 400_000).ConfigureAwait(false); // warm-up
        elapsed = await RunBatchStreamsAsync(invoker, BatchedOrders).ConfigureAwait(false);
        Console.WriteLine($"gRPC batch throughput:    {BatchedOrders / elapsed.TotalSeconds:N0} orders/sec " +
                          $"({Streams} streams, {BatchSize} orders per message)");
    }

    private static async Task<TimeSpan> RunStreamsAsync(CallInvoker invoker, int orders)
    {
        var start = Stopwatch.GetTimestamp();
        await Task.WhenAll(Enumerable.Range(0, Streams)
            .Select(_ => Task.Run(() => RunStreamAsync(invoker, orders / Streams, Window, null, 0)))).ConfigureAwait(false);
        return Stopwatch.GetElapsedTime(start);
    }

    private static async Task<TimeSpan> RunBatchStreamsAsync(CallInvoker invoker, int orders)
    {
        var start = Stopwatch.GetTimestamp();
        await Task.WhenAll(Enumerable.Range(0, Streams)
            .Select(_ => Task.Run(() => RunBatchStreamAsync(invoker, orders / Streams)))).ConfigureAwait(false);
        return Stopwatch.GetElapsedTime(start);
    }

    private static async Task RunBatchStreamAsync(CallInvoker invoker, int orders)
    {
        using var call = invoker.AsyncDuplexStreamingCall(StreamOrderBatches, null, default);
        using var inFlight = new SemaphoreSlim(Window / BatchSize, Window / BatchSize);

        var acks = Task.Run(async () =>
        {
            for (var received = 0; received < orders;)
            {
                if (!await call.ResponseStream.MoveNext(CancellationToken.None).ConfigureAwait(false))
                    throw new InvalidOperationException(
                        $"The stream ended after {received:N0} of {orders:N0} acknowledgements.");

                var batch = call.ResponseStream.Current.Acks;
                foreach (var ack in batch) EnsureAccepted(ack);

                var finished = (received + batch.Count) / BatchSize - received / BatchSize;
                if (finished > 0) inFlight.Release(finished);
                received += batch.Count;
            }
        });

        var message = new SubmitOrderBatch();
        for (var i = 0; i < BatchSize; i++)
            message.Orders.Add(new SubmitOrderRequest
            {
                Price = 100, Quantity = 10, Symbol = "EURUSD", Side = 1 + (i & 1) // every second order trades
            });

        for (var sent = 0; sent < orders; sent += BatchSize)
        {
            var slot = inFlight.WaitAsync();
            if (acks.IsFaulted) await acks.ConfigureAwait(false);
            await slot.ConfigureAwait(false);

            foreach (var order in message.Orders) order.Id = Interlocked.Increment(ref _nextId);
            await call.RequestStream.WriteAsync(message).ConfigureAwait(false);
        }

        await call.RequestStream.CompleteAsync().ConfigureAwait(false);
        await acks.ConfigureAwait(false);
    }

    private static async Task<double[]> MeasureLatencyAsync(CallInvoker invoker, int orders, int ordersPerMs)
    {
        var latencies = new double[orders];
        await RunStreamAsync(invoker, orders, ordersPerMs == 0 ? 1 : Window, latencies, ordersPerMs).ConfigureAwait(false);
        return latencies[(orders / 10)..];
    }

    /// <summary>Orders of one symbol are acknowledged in the order in which they were sent.</summary>
    private static async Task RunStreamAsync(
        CallInvoker invoker, int orders, int window, double[]? latencies, int ordersPerMs)
    {
        using var call = invoker.AsyncDuplexStreamingCall(StreamOrders, null, default);
        using var inFlight = new SemaphoreSlim(window, window);
        var sentAt = new long[orders];

        var acks = Task.Run(async () =>
        {
            for (var i = 0; i < orders; i++)
            {
                if (!await call.ResponseStream.MoveNext(CancellationToken.None).ConfigureAwait(false))
                    throw new InvalidOperationException($"The stream ended after {i:N0} of {orders:N0} acknowledgements.");

                if (latencies is not null)
                    latencies[i] = Stopwatch.GetElapsedTime(sentAt[i]).TotalMicroseconds;
                else if (i == orders - 1)
                    EnsureAccepted(OrderExecutionAck.Parser.ParseFrom(call.ResponseStream.Current));
                inFlight.Release();
            }
        });

        var order = new SubmitOrderRequest { Price = 100, Quantity = 10, Symbol = "EURUSD" };
        var start = Stopwatch.GetTimestamp();
        for (var i = 0; i < orders; i++)
        {
            if (ordersPerMs > 0 && i % ordersPerMs == 0)
                while (Stopwatch.GetElapsedTime(start).TotalMilliseconds < i / ordersPerMs)
                    await Task.Delay(1).ConfigureAwait(false);

            var slot = inFlight.WaitAsync();
            if (acks.IsFaulted) await acks.ConfigureAwait(false);
            await slot.ConfigureAwait(false);

            order.Id = Interlocked.Increment(ref _nextId);
            order.Side = 1 + (i & 1); // every second order trades
            sentAt[i] = Stopwatch.GetTimestamp();
            await call.RequestStream.WriteAsync(order.ToByteArray()).ConfigureAwait(false);
        }

        await call.RequestStream.CompleteAsync().ConfigureAwait(false);
        await acks.ConfigureAwait(false);
    }

    private static void EnsureAccepted(OrderExecutionAck ack)
    {
        if (!ack.Accepted) throw new InvalidOperationException($"Order rejected: {ack.RejectReason} {ack.Message}");
    }

    private static void Print(string label, double[] microseconds)
    {
        Array.Sort(microseconds);
        double At(double p) => microseconds[(int)((microseconds.Length - 1) * p)] / 1000;
        Console.WriteLine($"gRPC round trip, {label}: p50 {At(0.50):F2} ms | p95 {At(0.95):F2} ms | p99 {At(0.99):F2} ms");
    }
}
