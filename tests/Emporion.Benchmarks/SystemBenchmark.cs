using System.Diagnostics;
using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Emporion.MarketMaker;
using Emporion.Protos;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Emporion.ServiceDefaults;
using Npgsql;

namespace Emporion.Benchmarks;

/// <summary>
///     Runs the real services, as built, against a Kafka broker, a PostgreSQL server and a Redis that
///     are already running, with the flow of the simulated participants.
/// </summary>
/// <remarks>
///     It creates and deletes the topics and a database of its own. So that nobody loses orders, it
///     refuses a broker on which the topics already exist.
/// </remarks>
internal sealed class SystemBenchmark : IDisposable
{
    private const string Database = "emporion_benchmark";
    private static readonly string[] Topics = ["orders", "trades"];

    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(3);

    private readonly string _kafka;
    private readonly string _postgres;
    private readonly string _redis;
    private readonly string _services;
    private readonly IAdminClient _admin;
    private readonly IConsumer<Ignore, byte[]> _consumer;
    private readonly string _snapshots = Directory.CreateTempSubdirectory("emporion-benchmark-").FullName;

    private SystemBenchmark(string kafka, string postgres, string redis)
    {
        _kafka = kafka;
        _redis = redis;
        _postgres = postgres;
        _services = Environment.GetEnvironmentVariable("EMPORION_SERVICES") ??
                    Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../../../src"));
        _admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka }).Build();
        _consumer = new ConsumerBuilder<Ignore, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka, GroupId = "benchmark"
        }).Build();
    }

    /// <param name="args">Kafka, PostgreSQL (without a database), Redis, then what to measure and how often.</param>
    public static async Task RunAsync(string[] args)
    {
        if (args.Length < 3)
        {
            Console.WriteLine("""
                              Usage: --system <kafka> <postgres> <redis> [load|latency|all] [runs] [messages]
                                e.g. --system localhost:9092 "Host=localhost;Username=postgres;Password=..." localhost:6379
                              Needs a Release build. EMPORION_SERVICES names another 'src' folder to compare versions.
                              """);
            return;
        }

        var what = args.ElementAtOrDefault(3) ?? "all";
        var runs = int.Parse(args.ElementAtOrDefault(4) ?? "3", CultureInfo.InvariantCulture);
        var messages = int.Parse(args.ElementAtOrDefault(5) ?? "4000000", CultureInfo.InvariantCulture);

        using var benchmark = new SystemBenchmark(args[0], args[1], args[2]);
        if (benchmark.ExistingTopics() is { Count: > 0 } existing)
            throw new InvalidOperationException(
                $"The broker already has the topics {string.Join(", ", existing)}. Use an empty one: they would be deleted.");

        if (what is "load" or "all")
        {
            var flow = SimulatedFlow.Record(messages, out var trades);
            Console.WriteLine($"{messages:N0} messages, {trades:N0} trades");
            for (var run = 0; run < runs; run++) await benchmark.MeasureLoadAsync(flow, trades).ConfigureAwait(false);
        }

        if (what is "latency" or "all")
            foreach (var rate in (int[])[10_000, 100_000])
                for (var run = 0; run < runs; run++)
                    await benchmark.MeasureLatencyAsync(rate).ConfigureAwait(false);
    }

    /// <summary>The services work off a waiting topic, first one after the other and then together.</summary>
    private async Task MeasureLoadAsync(FlowMessage[] flow, long trades)
    {
        await ResetAsync().ConfigureAwait(false);
        var produced = await ProduceAsync(flow).ConfigureAwait(false);
        Report("Orders to Kafka", produced, "messages/s");

        using (var engine = StartEngine())
        {
            var rate = MeasureEngine(flow.Length);
            Report("Engine, Kafka to Kafka", rate, "messages/s", engine);
            Report("Trades per Kafka message", (double)trades / CountMessages("trades"), "trades");
        }

        using (var processor = StartTradeProcessor())
        {
            await WaitForTradesAsync(trades).ConfigureAwait(false);
            var seconds = await QueryAsync("""
                SELECT EXTRACT(EPOCH FROM max("InsertedAt") - min("InsertedAt"))::float8 FROM "Trades"
                """).ConfigureAwait(false);
            Report("Kafka to PostgreSQL", trades / seconds, "trades/s", processor);
        }

        await ResetAsync().ConfigureAwait(false);
        await ProduceAsync(flow).ConfigureAwait(false);
        using (var processor = StartTradeProcessor())
        {
            await WaitForTableAsync().ConfigureAwait(false);
            using var engine = StartEngine();
            await WaitForTradesAsync(trades).ConfigureAwait(false);
            var seconds = await QueryAsync("""
                SELECT EXTRACT(EPOCH FROM max("InsertedAt") -
                    to_timestamp((min("Timestamp") - 621355968000000000) / 10000000.0))::float8 FROM "Trades"
                """).ConfigureAwait(false);
            Report("Whole system", flow.Length / seconds, "messages/s");
        }

        await CleanUpAsync().ConfigureAwait(false);
    }

    /// <summary>From creating an order, whose ID carries the time, to the row of its trade.</summary>
    private async Task MeasureLatencyAsync(int messagesPerSecond)
    {
        const int warmUpSeconds = 15;
        const int seconds = 20;

        await ResetAsync().ConfigureAwait(false);
        using var processor = StartTradeProcessor();
        await WaitForTableAsync().ConfigureAwait(false);
        using var engine = StartEngine();
        using var maker = Start("MarketMaker", ("MarketMaker__BatchIntervalMs", "1"),
            ("MarketMaker__BatchSize", (messagesPerSecond / 1000).ToString(CultureInfo.InvariantCulture)));

        while (await QueryAsync("""SELECT EXISTS (SELECT FROM "Trades")::int::float8""").ConfigureAwait(false) == 0)
            await Task.Delay(100).ConfigureAwait(false);
        await Task.Delay(TimeSpan.FromSeconds(warmUpSeconds)).ConfigureAwait(false);
        Service[] services = [maker, engine, processor];
        foreach (var service in services) service.Mark();
        var before = HighWatermarks("orders");
        await Task.Delay(TimeSpan.FromSeconds(seconds)).ConfigureAwait(false);
        var after = HighWatermarks("orders");
        var usage = string.Join(", ", services.Select(s => s.UsageSinceMark(seconds)));

        const string window = $"""
                               FROM "Trades" WHERE "InsertedAt" > (SELECT max("InsertedAt") FROM "Trades") - interval '20 seconds'
                               """;
        var latencies = new List<string>();
        foreach (var (name, expression) in ((string, string)[])
                 [
                     // Snowflake IDs: milliseconds since 2025 above 22 other bits
                     ("order to DB", """ "InsertedAt" - to_timestamp((("TakerOrderId" >> 22) + 1735689600000) / 1000.0) """),
                     ("match to DB", """ "InsertedAt" - to_timestamp(("Timestamp" - 621355968000000000) / 10000000.0) """)
                 ])
        {
            var values = new List<double>();
            foreach (var quantile in (string[])["0.5", "0.99", "0.999"])
                values.Add(1000 * await QueryAsync(
                    $"SELECT percentile_cont({quantile}) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM {expression})::float8) {window}")
                    .ConfigureAwait(false));
            latencies.Add($"{name} p50/p99/p99.9 {values[0]:F2} / {values[1]:F2} / {values[2]:F2} ms");
        }

        var sent = CountOrders(before, after) / seconds;
        var trades = await QueryAsync($"SELECT count(*)::float8 {window}").ConfigureAwait(false) / seconds;
        Console.WriteLine($"{sent,9:N0} messages/s: {string.Join(", ", latencies)}, {trades:N0} trades/s; {usage}");
        foreach (var service in services) service.Dispose(); // while they still have their database
        await CleanUpAsync().ConfigureAwait(false);
    }

    private async Task<double> ProduceAsync(FlowMessage[] flow)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection([new("ConnectionStrings:kafka", _kafka)]).Build();
        await KafkaUtils.EnsureTopicExistsAsync(configuration, NullLogger.Instance, "orders").ConfigureAwait(false);
        await KafkaUtils.EnsureTopicExistsAsync(configuration, NullLogger.Instance, "trades").ConfigureAwait(false);
        await Task.Delay(1000).ConfigureAwait(false);

        using var feed = new OrderFeed(new ProducerConfig
        {
            BootstrapServers = _kafka, Acks = Acks.All, EnableIdempotence = true, LingerMs = 1,
            BatchSize = 512 * 1024, BatchNumMessages = 10_000, CompressionType = CompressionType.Lz4,
            QueueBufferingMaxMessages = 1_000_000, QueueBufferingMaxKbytes = 512_000
        }, SimulatedInstrument.All.Select(i => i.Symbol), NullLogger.Instance);

        var request = new SubmitOrderRequest();
        var start = Stopwatch.GetTimestamp();
        foreach (var message in flow)
        {
            request.Id = message.Id;
            request.AccountId = message.AccountId;
            request.Price = message.Price;
            request.Quantity = message.Quantity;
            request.Symbol = message.Symbol;
            request.Action = message.Action;
            request.Side = (int)message.Side;
            request.OrderType = (OrderType)message.ExecutionType;
            feed.Add(request, null);
        }

        feed.Flush();
        if (!feed.WaitForDelivery(TimeSpan.FromMinutes(1))) throw new TimeoutException("Kafka did not confirm all orders.");
        return flow.Length / Stopwatch.GetElapsedTime(start).TotalSeconds;
    }

    /// <summary>Counts from the first tenth of the trades on, so that the start of the service is left out.</summary>
    private double MeasureEngine(int messages)
    {
        // A message can hold several trades, so their number does not tell when the engine is done.
        // That is when nothing has been added for a while; what counts is the time of the last growth.
        var samples = new List<(long At, long Count)>();
        var started = Stopwatch.GetTimestamp();
        while (samples.Count == 0 || Stopwatch.GetElapsedTime(samples[^1].At) < TimeSpan.FromSeconds(3))
        {
            var count = CountMessages("trades");
            if (count > (samples.Count == 0 ? 0 : samples[^1].Count)) samples.Add((Stopwatch.GetTimestamp(), count));
            if (Stopwatch.GetElapsedTime(started) > Limit) throw new TimeoutException("The engine does not finish.");
            Thread.Sleep(2);
        }

        var (end, total) = samples[^1];
        var (start, first) = samples.First(s => s.Count >= total / 10);
        return messages * ((double)(total - first) / total) / Stopwatch.GetElapsedTime(start, end).TotalSeconds;
    }

    private long CountMessages(string topic) => HighWatermarks(topic).Sum();

    private long[] HighWatermarks(string topic)
        => [.. Enumerable.Range(0, 6).Select(p =>
            _consumer.QueryWatermarkOffsets(new TopicPartition(topic, p), TimeSpan.FromSeconds(10)).High.Value)];

    /// <summary>A message can hold several orders, so they are read once nothing is measured any more.</summary>
    private long CountOrders(long[] from, long[] to)
    {
        var entry = new OrderLogEntry();
        var symbols = new SymbolCache();
        var orders = 0L;
        for (var partition = 0; partition < from.Length; partition++)
        {
            if (from[partition] == to[partition]) continue;

            _consumer.Assign(new TopicPartitionOffset("orders", partition, from[partition]));
            long next;
            do
            {
                var message = _consumer.Consume(TimeSpan.FromSeconds(10)) ?? throw new TimeoutException("Orders cannot be read.");
                entry.Decode(message.Message.Value, symbols);
                orders += entry.Orders.Length;
                next = message.Offset.Value + 1;
            } while (next < to[partition]);
        }

        _consumer.Unassign();
        return orders;
    }

    private Service StartEngine() => Start("MatchingEngine", ("Engine__SnapshotDirectory", _snapshots));

    private Service StartTradeProcessor() => Start("TradeProcessor");

    private Service Start(string name, params (string Key, string Value)[] settings)
        => new(name, Path.Combine(_services, $"Emporion.{name}/bin/Release/net11.0/Emporion.{name}.dll"),
        [
            .. settings,
            ("ConnectionStrings__kafka", _kafka),
            ("ConnectionStrings__trade-db", $"{_postgres};Database={Database}"),
            ("ConnectionStrings__redis", _redis),
            ("ASPNETCORE_URLS", "http://127.0.0.1:0"),
            ("ASPNETCORE_ENVIRONMENT", "Development"),
            ("DOTNET_ENVIRONMENT", "Development")
        ]);

    private async Task WaitForTableAsync()
    {
        for (var i = 0; i < 300; i++)
        {
            if (await QueryAsync("""SELECT (to_regclass('"Trades"') IS NOT NULL)::int::float8""").ConfigureAwait(false) > 0)
            {
                // The service subscribes after its warm-up.
                await Task.Delay(2000).ConfigureAwait(false);
                return;
            }

            await Task.Delay(100).ConfigureAwait(false);
        }

        throw new TimeoutException("TradeProcessor did not create its table.");
    }

    private async Task WaitForTradesAsync(long expected)
    {
        await WaitForTableAsync().ConfigureAwait(false);
        var started = Stopwatch.GetTimestamp();
        var size = -1.0;
        while (true)
        {
            // Counting reads the whole table, which would take processor time from what is measured. So it
            // waits until the table has stopped growing. The rate comes from the rows, not from this clock.
            var sizeBefore = size;
            size = await QueryAsync("""SELECT pg_relation_size('"Trades"')::float8""").ConfigureAwait(false);
            var count = size > 0 && size == sizeBefore
                ? await QueryAsync("""SELECT count(*)::float8 FROM "Trades" """).ConfigureAwait(false)
                : 0;
            if (count >= expected) return;
            if (Stopwatch.GetElapsedTime(started) > Limit)
                throw new TimeoutException($"Only {count:N0} of {expected:N0} trades were stored.");
            await Task.Delay(1000).ConfigureAwait(false);
        }
    }

    private async Task<double> QueryAsync(string sql, string database = Database)
    {
        await using var connection = new NpgsqlConnection($"{_postgres};Database={database};Pooling=false;Command Timeout=120");
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync().ConfigureAwait(false) is double value ? value : 0;
    }

    private List<string> ExistingTopics()
        => [.. _admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics.Select(t => t.Topic).Intersect(Topics)];

    private async Task ResetAsync()
    {
        await CleanUpAsync().ConfigureAwait(false);
        await QueryAsync($"CREATE DATABASE {Database}", "postgres").ConfigureAwait(false);
        await QueryAsync("CHECKPOINT").ConfigureAwait(false);
    }

    private async Task CleanUpAsync()
    {
        await QueryAsync($"DROP DATABASE IF EXISTS {Database} WITH (FORCE)", "postgres").ConfigureAwait(false);
        foreach (var file in Directory.GetFiles(_snapshots)) File.Delete(file);

        if (ExistingTopics() is { Count: > 0 } existing)
            await _admin.DeleteTopicsAsync(existing).ConfigureAwait(false);
        try
        {
            await _admin.DeleteGroupsAsync(["trade-processor-group", "matching-engine"]).ConfigureAwait(false);
        }
        catch (DeleteGroupsException)
        {
            // They do not exist yet.
        }

        await Task.Delay(1000).ConfigureAwait(false);
    }

    private static void Report(string name, double value, string unit, Service? service = null)
        => Console.WriteLine($"  {name,-24}{value,12:N0} {unit}{(service is null ? "" : $"; {service.Usage()}")}");

    public void Dispose()
    {
        _consumer.Dispose();
        _admin.Dispose();
        Directory.Delete(_snapshots, recursive: true);
    }

    /// <summary>One of the services in its own process. Stopped when disposed.</summary>
    private sealed class Service : IDisposable
    {
        private readonly string _name;
        private readonly Process _process;
        private TimeSpan _markedCpu;
        private bool _disposed;

        public Service(string name, string path, IEnumerable<(string Key, string Value)> environment)
        {
            _name = name;
            if (!File.Exists(path)) throw new FileNotFoundException("Build the services in Release first.", path);

            var start = new ProcessStartInfo("dotnet", [path])
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                WorkingDirectory = Path.GetDirectoryName(path)!
            };
            foreach (var (key, value) in environment) start.Environment[key] = value;
            start.Environment.Remove("BENCHMARK_MODE"); // snapshots stay on, as in production
            _process = Process.Start(start)!;

            // Unread output would stop the service once the pipe is full.
            var log = Environment.GetEnvironmentVariable("EMPORION_BENCHMARK_LOG") is not null;
            _process.OutputDataReceived += (_, line) => { if (log) Console.Error.WriteLine($"[{name}] {line.Data}"); };
            _process.ErrorDataReceived += (_, line) => { if (line.Data is not null) Console.Error.WriteLine($"[{name}] {line.Data}"); };
            _process.BeginOutputReadLine();
            _process.BeginErrorReadLine();
        }

        public void Mark()
        {
            _process.Refresh();
            _markedCpu = _process.TotalProcessorTime;
        }

        public string UsageSinceMark(int seconds)
        {
            _process.Refresh();
            var cpu = (_process.TotalProcessorTime - _markedCpu).TotalSeconds / seconds;
            return $"{_name} {cpu:P1} CPU, {_process.WorkingSet64 >> 20} MB";
        }

        public string Usage()
        {
            _process.Refresh();
            return $"CPU {_process.TotalProcessorTime.TotalSeconds:F1} s, peak {_process.PeakWorkingSet64 >> 20} MB";
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;

            // SIGTERM, so that the service finishes its work and commits its offsets.
            if (!OperatingSystem.IsWindows() && !_process.HasExited)
                using (var kill = Process.Start("kill", _process.Id.ToString(CultureInfo.InvariantCulture)))
                    kill.WaitForExit();
            if (OperatingSystem.IsWindows() || !_process.WaitForExit(TimeSpan.FromSeconds(30))) _process.Kill();
            _process.WaitForExit();
            _process.Dispose();
        }
    }
}
