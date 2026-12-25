using System.Diagnostics;
using Confluent.Kafka;
using Emporion.MatchingEngine;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;
using Microsoft.Extensions.Logging.Abstractions;

namespace Emporion.Benchmarks;

/// <summary>
///     The order books and the matching thread under the flow of the simulated participants, without
///     Kafka. Unlike the other in-memory benchmarks this has all instruments, order types and cancels.
/// </summary>
internal static class FlowBenchmark
{
    private const int MessageCount = 2_000_000;
    private const int Rounds = 11;

    public static async Task RunAsync()
    {
        Console.WriteLine($"Recording {MessageCount:N0} messages of the simulated participants...");
        var flow = SimulatedFlow.Record(MessageCount);
        PrintMix(flow);

        // The first round only gets the code compiled.
        var books = new double[Rounds];
        var engine = new (double Rate, double Bytes)[Rounds];
        for (var round = -1; round < Rounds; round++)
        {
            var bookRate = MeasureBooks(flow);
            var engineResult = await MeasureEngineAsync(flow).ConfigureAwait(false);
            if (round < 0) continue;

            books[round] = bookRate;
            engine[round] = engineResult;
        }

        Print("Order books", books);
        Print("Matching thread", [.. engine.Select(e => e.Rate)]);
        Console.WriteLine($"{"  allocated",-24}{Median([.. engine.Select(e => e.Bytes)]):F3} bytes/message");
        PrintLatencies(flow);
    }

    private static void PrintMix(FlowMessage[] flow)
    {
        var books = CreateBooks();
        long trades = 0, cancelled = 0;
        foreach (ref readonly var message in flow.AsSpan())
            if (message.Action == OrderAction.Cancel)
                cancelled += books[message.Symbol].CancelOrder(message.Id, message.AccountId) ? 1 : 0;
            else
                books[message.Symbol].ProcessOrder(message.ToOrder(), _ => trades++, 1);

        var cancels = flow.Count(m => m.Action == OrderAction.Cancel);
        Console.WriteLine($"  {cancels:N0} cancels ({cancelled:N0} still in the book), " +
                          $"{flow.Count(m => m.Action == OrderAction.New && m.ExecutionType == OrderExecutionType.Limit):N0} limit, " +
                          $"{flow.Count(m => m.ExecutionType == OrderExecutionType.Market):N0} market, " +
                          $"{flow.Count(m => m.ExecutionType == OrderExecutionType.ImmediateOrCancel):N0} IOC, {trades:N0} trades");
    }

    private static Dictionary<string, OrderBook> CreateBooks()
        => InstrumentCatalog.All.ToDictionary(
            i => i.Symbol, i => new OrderBook(i.MinPrice, i.MaxPrice, i.PoolSize), StringComparer.Ordinal);

    private static double MeasureBooks(FlowMessage[] flow)
    {
        var bySymbol = CreateBooks();
        var symbols = InstrumentCatalog.All.Select(i => i.Symbol).ToArray();
        var books = symbols.Select(s => bySymbol[s]).ToArray();
        var target = Array.ConvertAll(flow, m => (byte)Array.IndexOf(symbols, m.Symbol));
        long trades = 0;
        TradeCallback onTrade = _ => trades++;

        var start = Stopwatch.GetTimestamp();
        for (var i = 0; i < flow.Length; i++) Execute(books[target[i]], in flow[i], onTrade);
        return flow.Length / Stopwatch.GetElapsedTime(start).TotalSeconds;
    }

    private static void Execute(OrderBook book, in FlowMessage message, TradeCallback onTrade)
    {
        if (message.Action == OrderAction.Cancel) book.CancelOrder(message.Id, message.AccountId);
        else book.ProcessOrder(message.ToOrder(), onTrade, 1);
    }

    private static async Task<(double Rate, double Bytes)> MeasureEngineAsync(FlowMessage[] flow)
    {
        using var engine = new EngineWorker(
            NullLogger<EngineWorker>.Instance, new NullPublisher(), initialTradeId: 0, enableSnapshot: false,
            options: new EngineOptions());
        await engine.StartAsync(CancellationToken.None).ConfigureAwait(false);

        var orders = Array.ConvertAll(flow, m => new QueuedOrder
        {
            Action = m.Action == OrderAction.Cancel ? QueuedAction.Cancel : QueuedAction.New,
            OrderId = m.Id, AccountId = m.AccountId, Price = m.Price, Quantity = m.Quantity,
            Side = m.Side, ExecutionType = m.ExecutionType, Symbol = m.Symbol
        });
        // Like the consumer of the order log: a partition per instrument and a ticket per order.
        var windows = InstrumentCatalog.All.Index().ToDictionary(
            i => i.Item.Symbol, i => engine.WatermarkTracker.WindowFor(new TopicPartition("orders", i.Index)));
        var partitions = Array.ConvertAll(flow, m => windows[m.Symbol]);
        GC.Collect();
        var allocated = GC.GetTotalAllocatedBytes(true);
        var start = Stopwatch.GetTimestamp();
        for (var i = 0; i < orders.Length; i++)
        {
            ref var order = ref orders[i];
            order.Ticket = partitions[i].Enqueue(i);
            while (!engine.TryEnqueue(in order)) Thread.SpinWait(20);
        }

        engine.CompleteInput();
        engine.MatchingCompletion.GetAwaiter().GetResult();
        var rate = flow.Length / Stopwatch.GetElapsedTime(start).TotalSeconds;
        var bytes = (GC.GetTotalAllocatedBytes(true) - allocated) / (double)flow.Length;
        await engine.StopAsync(CancellationToken.None).ConfigureAwait(false);
        return (rate, bytes);
    }

    /// <summary>Every single message is timed, so reading the clock is part of each value.</summary>
    private static void PrintLatencies(FlowMessage[] flow)
    {
        var books = CreateBooks();
        TradeCallback onTrade = _ => { };
        var latencies = new Dictionary<string, List<double>>();
        var clock = new List<double>(flow.Length);
        var nsPerTick = 1e9 / Stopwatch.Frequency;

        for (var i = 0; i < flow.Length; i++)
        {
            ref readonly var message = ref flow[i];
            var book = books[message.Symbol];
            var start = Stopwatch.GetTimestamp();
            Execute(book, in message, onTrade);
            var end = Stopwatch.GetTimestamp();
            clock.Add((Stopwatch.GetTimestamp() - end) * nsPerTick);

            var kind = message.Action == OrderAction.Cancel ? "Cancel" : message.ExecutionType.ToString();
            if (!latencies.TryGetValue(kind, out var list)) latencies[kind] = list = new(flow.Length);
            list.Add((end - start) * nsPerTick);
        }

        Console.WriteLine($"{"One message, ns",-24}{"p50",8}{"p99",8}{"p99.9",8}{"p99.99",10}");
        foreach (var (kind, values) in latencies.Append(new("(reading the clock)", clock)))
        {
            values.Sort();
            Console.WriteLine($"  {kind,-22}{At(values, 0.5),8:F0}{At(values, 0.99),8:F0}{At(values, 0.999),8:F0}{At(values, 0.9999),10:F0}");
        }

        static double At(List<double> sorted, double quantile) => sorted[(int)(quantile * (sorted.Count - 1))];
    }

    private static void Print(string name, double[] rates)
        => Console.WriteLine($"{name,-24}{Median(rates):N0} messages/s ({rates.Min():N0}-{rates.Max():N0}), " +
                             $"{1e9 / Median(rates):F1} ns/message");

    private static double Median(double[] values)
    {
        double[] sorted = [.. values.Order()];
        return sorted[sorted.Length / 2];
    }

    /// <summary>Confirms every trade at once, so that only the engine is measured.</summary>
    private sealed class NullPublisher : ITradePublisher, ITradeWriter
    {
        public ITradeWriter CreateWriter() => this;

        public void WaitForDelivery(TimeSpan timeout)
        {
        }

        public void Write(in TradeMessage trade, TradeRoute route,
            in DeliveryWatermarkTracker.OrderAckTicket ticket, Activity? activity)
            => ticket.MarkTradeDelivered(false);

        public void Flush()
        {
        }
    }
}
