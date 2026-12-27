using System.Diagnostics;
using System.Diagnostics.Metrics;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;

namespace Emporion.MarketMaker;

/// <summary>
///     Sends the orders of all simulated participants to the engine and tells them about the trades.
///     What the participants do is decided in <see cref="SimulatedMarket" />.
/// </summary>
public sealed class Worker(ILogger<Worker> logger, IConfiguration config) : BackgroundService
{
    private const string ServiceName = "MarketMaker";
    private const string TopicName = "orders";
    private const int DefaultBatchSize = 100;
    private const int DefaultBatchIntervalMs = 10;
    private const int StatsReportInterval = 50_000;

    private static readonly Meter MarketMakerMeter = new("Emporion.MarketMaker");
    private static readonly ActivitySource ActivitySource = new("Emporion.MarketMaker");

    private static readonly Counter<long> OrdersProducedCounter =
        MarketMakerMeter.CreateCounter<long>("marketmaker.orders.produced", "orders",
            "Total synthetic orders produced");

    private readonly IConfiguration _config = config ?? throw new ArgumentNullException(nameof(config));
    private readonly ILogger<Worker> _logger = logger ?? throw new ArgumentNullException(nameof(logger));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (string.Equals(
                Environment.GetEnvironmentVariable("BENCHMARK_MODE"),
                "true",
                StringComparison.OrdinalIgnoreCase))
        {
            _logger.LogInformation("BENCHMARK_MODE=true → MarketMaker staying idle.");
            await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
            return;
        }

        _logger.LogServiceStarting(ServiceName);

        // 1. Infrastructure Readiness Probes
        await KafkaUtils.WaitForBrokerReady(_config, _logger, stoppingToken).ConfigureAwait(false);
        await KafkaUtils.EnsureTopicExistsAsync(_config, _logger, TopicName).ConfigureAwait(false);

        _logger.LogWaitingLeaderElection();
        await Task.Delay(3000, stoppingToken).ConfigureAwait(false);

        // 2. Build Security-Hardened & HFT-Tuned Kafka Producer Configuration
        var producerConfig = BuildProducerConfig(_config);

        using var feed = new OrderFeed(producerConfig, SimulatedInstrument.All.Select(i => i.Symbol), _logger);
        var trades = new TradeFeed(_config, _logger);
        var tradesTask = trades.RunAsync(stoppingToken);
        await trades.Started.ConfigureAwait(false);

        _logger.LogProducerStarted();

        // Snowflake IDs are unique across nodes and monotonic across restarts/NTP drift,
        // so they never collide with orders already persisted in PostgreSQL.
        var nodeId = _config.GetValue<int?>("MarketMaker:NodeId") ?? 0;
        var idGenerator = new SnowflakeIdGenerator(nodeId);

        long ordersSent = 0;
        var sink = new CountingSink(feed);
        // A fixed seed makes the participants' decisions repeatable, apart from when trades arrive.
        var seed = _config.GetValue<ulong?>("MarketMaker:Seed") ?? (ulong)DateTime.UtcNow.Ticks;
        var markets = SimulatedInstrument.All
            .Select((instrument, i) => new SimulatedMarket(instrument, sink, idGenerator.NextId, seed + (ulong)i * 7919))
            .ToArray();
        var bySymbol = markets.Zip(SimulatedInstrument.All).ToDictionary(m => m.Second.Symbol, m => m.First);

        // Offered load is about BatchSize / BatchIntervalMs orders and cancels per millisecond
        // (10,000/s by default). An interval of 0 removes the pacing and produces as fast as Kafka accepts.
        var batchSize = _config.GetValue<int?>("MarketMaker:BatchSize") ?? DefaultBatchSize;
        var batchIntervalMs = _config.GetValue<int?>("MarketMaker:BatchIntervalMs") ?? DefaultBatchIntervalMs;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentOutOfRangeException.ThrowIfNegative(batchIntervalMs);
        using var batchTimer = batchIntervalMs > 0
            ? new PeriodicTimer(TimeSpan.FromMilliseconds(batchIntervalMs))
            : null;
        var pacer = new BatchPacer(TimeSpan.FromMilliseconds(batchIntervalMs));
        var started = Stopwatch.GetTimestamp();

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                // PeriodicTimer wakes up more regularly than Task.Delay, and the pacer makes up for the
                // ticks it leaves out.
                if (batchTimer is null)
                    await Task.Yield();
                else
                    while (!pacer.TryStartBatch(Stopwatch.GetElapsedTime(started)))
                        await batchTimer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false);

                var sentBefore = ordersSent;
                while (trades.TryRead(out var trade))
                    if (bySymbol.TryGetValue(trade.Symbol, out var market))
                        market.OnTrade(in trade);

                sink.Count = 0;
                // The timer often leaves several batches due at once. They are sent together: with idempotence
                // the client sends nothing more for a partition while five messages are unconfirmed, however
                // small they are, so batches sent one by one would wait for the broker's answer.
                do
                {
                    var target = sink.Count + batchSize;
                    while (sink.Count < target)
                        foreach (var market in markets)
                            market.Step();
                } while (batchTimer is not null && pacer.TryStartBatch(Stopwatch.GetElapsedTime(started)));

                feed.Flush();
                ordersSent += sink.Count;
                OrdersProducedCounter.Add(sink.Count);

                if (ordersSent / StatsReportInterval != sentBefore / StatsReportInterval)
                    _logger.LogOrdersSent(ordersSent);
            }
        }
        catch (OperationCanceledException)
        {
            // Graceful shutdown
        }
        catch (Exception ex)
        {
            _logger.LogFatalError(ex);
            throw;
        }
        finally
        {
            _logger.LogFlushingProducer();
            try
            {
                // Nobody would look after these orders any more.
                foreach (var market in markets) market.CancelAll();
                feed.Flush();
                if (!feed.WaitForDelivery(TimeSpan.FromSeconds(5)))
                    _logger.LogFlushError("some orders were not confirmed within 5 s");
            }
            catch (Exception ex)
            {
                _logger.LogFlushError(ex.Message);
            }

            await tradesTask.ConfigureAwait(false);
            _logger.LogServiceStopped(ServiceName);
        }
    }

    private sealed class CountingSink(OrderFeed feed) : IOrderSink
    {
        public int Count;

        public void Submit(SubmitOrderRequest order)
        {
            // Zero overhead when nobody is listening: 1% sampling in production.
            using var activity = ActivitySource.HasListeners()
                ? ActivitySource.StartActivity("MarketMaker.ProduceOrder", ActivityKind.Producer)
                : null;

            feed.Add(order, activity);
            Count++;
        }
    }

    private ProducerConfig BuildProducerConfig(IConfiguration config)
    {
        var bootstrapServers = config.GetConnectionString("kafka");
        if (string.IsNullOrWhiteSpace(bootstrapServers))
        {
            _logger.LogMissingConnectionString();
            throw new InvalidOperationException("Kafka connection string 'kafka' is missing or invalid.");
        }

        var producerConfig = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            LingerMs = 0, // orders are handed over in whole batches, so there is nothing to wait for
            BatchSize = 512 * 1024,
            MessageMaxBytes = 900_000,
            BatchNumMessages = 10_000,
            QueueBufferingMaxMessages = 1_000_000,
            QueueBufferingMaxKbytes = 512_000,
            CompressionType = CompressionType.Lz4,
            // Keeps the sequence when a request is repeated: a cancel that overtakes its order would
            // miss it, and the order would stay in the book for good.
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 5000,
            SocketTimeoutMs = 5000
        };

        return producerConfig.ApplyKafkaSecurity(config);
    }
}
