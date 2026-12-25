using System.Diagnostics;
using Emporion.MatchingEngine;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;
using Google.Protobuf;
using Microsoft.Extensions.Logging.Abstractions;

namespace Emporion.Benchmarks.Benchmarks;

/// <summary>
///     In-memory async pipeline benchmark measuring end-to-end execution speed:
///     Protobuf decoding -> order queue -> matching thread -> trade publication (counted, not sent).
/// </summary>
public class RealPipelineBenchmark
{
    public static async Task RunAsync(int totalOrders = 500_000)
    {
        Console.WriteLine("\n=================================================");
        Console.WriteLine($"Starting Internal Async Pipeline Benchmark ({totalOrders:N0} orders)...");
        Console.WriteLine("=================================================");

        // Arrange a lightweight counting producer and the core Matching Engine worker
        var expectedTrades = totalOrders / 2; // alternating buy/sell @ same price
        long observedTrades = 0;
        var allTradesProduced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var kafkaProducer = new CountingProducer(() =>
        {
            if (Interlocked.Increment(ref observedTrades) >= expectedTrades)
                allTradesProduced.TrySetResult();
        });
        // Snapshots off: the benchmark must neither load nor leave behind order book state.
        var engineWorker = new EngineWorker(
            NullLogger<EngineWorker>.Instance, kafkaProducer, enableSnapshot: false);

        using var cts = new CancellationTokenSource();
        await engineWorker.StartAsync(cts.Token).ConfigureAwait(false);

        // Prepare the payload bytes: every order needs its own ID, a repeated one is rejected
        var payloads = new byte[totalOrders / 2 * 2][];
        for (var i = 0; i < payloads.Length; i++)
            payloads[i] = new SubmitOrderRequest
            {
                Id = i + 1, Side = i % 2 + 1, Price = 100, Quantity = 10, Symbol = "EURUSD"
            }.ToByteArray();
        var symbols = new SymbolCache("EURUSD");

        var sw = Stopwatch.StartNew();

        // Act: Protobuf decode -> bounded queue -> matching thread
        foreach (var payload in payloads)
        {
            var message = OrderMessage.Decode(payload, symbols);
            var envelope = new OrderEnvelope(new Order(
                message.Id, (OrderSide)message.Side, message.Price, message.Quantity, symbol: message.Symbol));

            // The async enqueue applies back-pressure when the bounded queue is full.
            if (!engineWorker.TryEnqueueOrder(in envelope))
                await engineWorker.EnqueueOrderAsync(envelope).ConfigureAwait(false);
        }

        // The producer callback completes the benchmark: this measures real work only.
        await allTradesProduced.Task.WaitAsync(TimeSpan.FromSeconds(30)).ConfigureAwait(false);
        sw.Stop();

        await engineWorker.StopAsync(cts.Token).ConfigureAwait(false);

        var elapsedSeconds = sw.Elapsed.TotalSeconds;
        var throughput = totalOrders / elapsedSeconds;
        var amortizedMicrosPerOrder = elapsedSeconds * 1_000_000 / totalOrders;

        Console.WriteLine("\nInternal Async Pipeline Benchmark Results:");
        Console.WriteLine($"Total Elapsed Execution Time: {elapsedSeconds:F3} seconds");
        Console.WriteLine($"Pipeline Throughput: {throughput:N0} orders/sec");
        Console.WriteLine($"Amortized Time / Order: {amortizedMicrosPerOrder:F3} microseconds/order");
        Console.WriteLine("=================================================\n");
    }
}
