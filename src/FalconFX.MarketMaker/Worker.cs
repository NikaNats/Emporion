using System.Diagnostics;
using System.Diagnostics.Metrics;
using Confluent.Kafka;
using FalconFX.Protos;
using FalconFX.ServiceDefaults;

namespace FalconFX.MarketMaker;

/// <summary>
///     Ultra-low latency, high-throughput Market Maker worker node.
///     Generates high-frequency synthetic order streams using buffer-reusing
///     serialization and deterministic Kafka key partitioning.
/// </summary>
public sealed class Worker(ILogger<Worker> logger, IConfiguration config) : BackgroundService
{
    private const string ServiceName = "MarketMaker";
    private const string TopicName = "orders";
    private static readonly TopicPartition OrdersPartition = new(TopicName, Partition.Any);

    /// <summary>Shared and never modified; the client would otherwise allocate one per message.</summary>
    private static readonly Headers NoHeaders = new();
    private const int DefaultBatchSize = 100;
    private const int DefaultBatchIntervalMs = 10;
    private const int StatsReportInterval = 50_000;

    private static readonly Meter MarketMakerMeter = new("FalconFX.MarketMaker");
    private static readonly ActivitySource ActivitySource = new("FalconFX.MarketMaker");

    private static readonly Counter<long> OrdersProducedCounter =
        MarketMakerMeter.CreateCounter<long>("marketmaker.orders.produced", "orders",
            "Total synthetic orders produced");

    private readonly IConfiguration _config = config ?? throw new ArgumentNullException(nameof(config));
    private readonly ILogger<Worker> _logger = logger ?? throw new ArgumentNullException(nameof(logger));

    // Cached delegate: one allocation instead of one closure per produced message
    private readonly Action<DeliveryReport<long, SubmitOrderRequest>> _deliveryHandler = report =>
    {
        if (report.Error.IsError)
            logger.LogProduceError(report.Error.Reason);
    };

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

        // 3. Construct Producer using Custom Fast Protobuf Serializer and Long Keys
        using var producer = new ProducerBuilder<long, SubmitOrderRequest>(producerConfig)
            .SetKeySerializer(ReusingInt64Serializer.Instance)
            .SetValueSerializer(ReusingProtobufSerializer<SubmitOrderRequest>.Instance)
            .Build();

        _logger.LogProducerStarted();

        // Snowflake IDs are unique across nodes and monotonic across restarts/NTP drift,
        // so they never collide with orders already persisted in PostgreSQL.
        var nodeId = _config.GetValue<int?>("MarketMaker:NodeId") ?? 0;
        var idGenerator = new SnowflakeIdGenerator(nodeId);

        // Deterministic symbol key: all EURUSD orders share one partition, preserving
        // strict price/time (FIFO) priority even with a multi-partition orders topic.
        const string defaultSymbol = "EURUSD";
        var symbolPartitionKey = KafkaPartitioning.GetSymbolKey(defaultSymbol);
        long ordersSent = 0;
        var rng = new XorShift64((ulong)DateTime.UtcNow.Ticks);
        var request = new SubmitOrderRequest();
        var message = new Message<long, SubmitOrderRequest>();
        // Offered load is about BatchSize / BatchIntervalMs orders per millisecond (10,000/s by
        // default). An interval of 0 removes the pacing and produces as fast as Kafka accepts.
        var batchSize = _config.GetValue<int?>("MarketMaker:BatchSize") ?? DefaultBatchSize;
        var batchIntervalMs = _config.GetValue<int?>("MarketMaker:BatchIntervalMs") ?? DefaultBatchIntervalMs;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentOutOfRangeException.ThrowIfNegative(batchIntervalMs);
        using var batchTimer = batchIntervalMs > 0
            ? new PeriodicTimer(TimeSpan.FromMilliseconds(batchIntervalMs))
            : null;

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var sentBefore = ordersSent;
                for (var i = 0; i < batchSize; i++)
                {
                    // Zero overhead when nobody is listening: 1% sampling in production.
                    using var activity = ActivitySource.HasListeners()
                        ? ActivitySource.StartActivity("MarketMaker.ProduceOrder", ActivityKind.Producer)
                        : null;

                    var orderId = idGenerator.NextId();

                    request.Id = orderId;
                    request.Side = rng.Next(1, 3); // 1 = Buy, 2 = Sell
                    request.Price = rng.Next(99, 102); // Tight spread
                    request.Quantity = 10;
                    request.Symbol = defaultSymbol;
                    request.AccountId = 0;

                    message.Key = symbolPartitionKey;
                    message.Value = request;
                    // Headers allocate, so only sampled orders carry a trace context.
                    if (activity is { Recorded: true })
                    {
                        message.Headers = new Headers();
                        KafkaTracing.Inject(activity, message.Headers);
                    }
                    else
                    {
                        message.Headers = NoHeaders;
                    }

                    // Never block shutdown forever when Kafka is unavailable and the buffer is full.
                    while (!stoppingToken.IsCancellationRequested)
                        try
                        {
                            producer.Produce(OrdersPartition, message, _deliveryHandler);
                            ordersSent++;
                            break;
                        }
                        catch (ProduceException<long, SubmitOrderRequest> ex)
                            when (ex.Error.Code == ErrorCode.Local_QueueFull)
                        {
                            // Back-pressure, not an error: service the delivery queue and retry
                            // the SAME order instead of silently skipping it.
                            producer.Poll(TimeSpan.FromMilliseconds(10));
                        }
                        catch (ProduceException<long, SubmitOrderRequest> ex)
                        {
                            _logger.LogProduceError(ex.Error.Reason);
                            break;
                        }
                }

                producer.Poll(TimeSpan.Zero);
                OrdersProducedCounter.Add(ordersSent - sentBefore);

                if (ordersSent / StatsReportInterval != sentBefore / StatsReportInterval)
                    _logger.LogOrdersSent(ordersSent);

                // PeriodicTimer paces batches accurately; Task.Delay(1) snaps to ~15.6ms on
                // Windows and would throttle the synthetic feed.
                if (batchTimer is not null)
                    await batchTimer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false);
                else
                    await Task.Yield();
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
                producer.Flush(TimeSpan.FromSeconds(5));
            }
            catch (Exception ex)
            {
                _logger.LogFlushError(ex.Message);
            }

            _logger.LogServiceStopped(ServiceName);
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
            LingerMs = 5,
            BatchSize = 512 * 1024,
            MessageMaxBytes = 900_000,
            BatchNumMessages = 10_000,
            QueueBufferingMaxMessages = 1_000_000,
            QueueBufferingMaxKbytes = 512_000,
            CompressionType = CompressionType.Lz4,
            Acks = Acks.Leader,
            EnableDeliveryReports = true,
            DeliveryReportFields = "none", // only the error is used
            MessageTimeoutMs = 5000,
            SocketTimeoutMs = 5000
        };

        return producerConfig.ApplyKafkaSecurity(config);
    }
}
