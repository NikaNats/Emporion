using System.Runtime;
using System.Text;
using Confluent.Kafka;
using Emporion.MatchingEngine;
using Emporion.MatchingEngine.Services;
using Emporion.Protos;
using Emporion.ServiceDefaults;

Console.OutputEncoding = Encoding.UTF8;
GCSettings.LatencyMode = GCLatencyMode.SustainedLowLatency;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
var authEnabled = builder.AddEmporionJwtAuthentication();
builder.AddEmporionRateLimiting();

// 1. Order log consumer. KafkaWorker assigns the partitions and start offsets itself.
builder.AddKafkaConsumer<Ignore, OrderLogEntry>("kafka", settings =>
{
    // It builds a producer from these consumer settings, which Kafka rejects. See AddEmporionKafkaCheck.
    settings.DisableHealthChecks = true;
    settings.Config.GroupId = "matching-engine";
    // The engine knows exactly where to continue. If that offset is gone it must stop, not skip orders.
    settings.Config.AutoOffsetReset = AutoOffsetReset.Error;
    settings.Config.EnableAutoCommit = true;
    settings.Config.AutoCommitIntervalMs = 1000;
    settings.Config.EnableAutoOffsetStore = false; // store only after the engine processed the order
    settings.Config.ConsumeResultFields = KafkaTracing.IsEnabled(builder.Configuration) ? "headers" : "none";
    settings.Config.ApplyHighThroughputFetch();
    settings.Config.SocketTimeoutMs = 60000;
    settings.Config.ApiVersionRequestTimeoutMs = 10000;
    settings.Config.ApplyKafkaSecurity(builder.Configuration);
}, consumerBuilder => consumerBuilder.SetValueDeserializer(
    new OrderLogEntryDeserializer(new SymbolCache([.. InstrumentCatalog.All.Select(i => i.Symbol)]))));

// 2. Executed trades
builder.Services.AddSingleton(sp => new KafkaTradePublisher(
    new ProducerConfig
    {
        BootstrapServers = builder.Configuration.GetConnectionString("kafka"),
        LingerMs = 0, // trades leave at once; under load they are handed over in large batches
        BatchSize = 512 * 1024, // 512KB
        MessageMaxBytes = 5_242_880, // 5MB limit
        BatchNumMessages = 10_000,

        QueueBufferingMaxMessages = 1_000_000,
        QueueBufferingMaxKbytes = 512_000,

        // A trade is acknowledged only once all in-sync replicas have it, and broker retries
        // cannot duplicate or reorder it.
        Acks = Acks.All,
        EnableIdempotence = true,
        CompressionType = CompressionType.Lz4
    }.ApplyKafkaSecurity(builder.Configuration),
    sp.GetRequiredService<ILogger<KafkaTradePublisher>>()));

// 3. Orders from gRPC. No linger: requests in flight already form batches under load.
builder.Services.AddSingleton<IOrderProducer>(sp => new KafkaOrderProducer(
    new ProducerConfig
    {
        BootstrapServers = builder.Configuration.GetConnectionString("kafka"),
        LingerMs = 0,
        Acks = Acks.All,
        EnableIdempotence = true,
        MessageTimeoutMs = 10_000, // then the client is told that the outcome is unknown
        CompressionType = CompressionType.Lz4,
        QueueBufferingMaxMessages = 1_000_000 // far more than PendingAcks admits, so it never fills up
    }.ApplyKafkaSecurity(builder.Configuration),
    sp.GetRequiredService<ILogger<KafkaOrderProducer>>(),
    KafkaTracing.IsEnabled(builder.Configuration)));

// Room for a batch of several hundred orders; the 4 MB gRPC default only helps an attacker.
builder.Services.AddGrpc(options => options.MaxReceiveMessageSize = 32 * 1024);

builder.Services.AddSingleton(_ => EngineOptions.FromConfiguration(builder.Configuration) with
{
    // Do not match until KafkaWorker has checked the snapshot against the live order log.
    RequireSnapshotVerification = true
});
builder.Services.AddSingleton(sp => new EngineWorker(
    sp.GetRequiredService<ILogger<EngineWorker>>(),
    sp.GetRequiredService<KafkaTradePublisher>(),
    options: sp.GetRequiredService<EngineOptions>()));
builder.Services.AddSingleton<IOrderLog, KafkaOrderLog>();
builder.Services.AddSingleton(sp =>
    new OrderRateLimiter(sp.GetRequiredService<EngineOptions>().MaxOrdersPerSecondPerClient));

// Registration order is intentional: the host stops hosted services in reverse order.
// KafkaWorker MUST stop first so it completes the channel before EngineWorker drains and
// flushes its final in-flight orders.
builder.Services.AddHostedService(sp => sp.GetRequiredService<EngineWorker>());
builder.Services.AddHostedService<KafkaWorker>();

// Market data for the Gateway. Optional: matching does not depend on Redis, so it has no health check.
if (!string.IsNullOrWhiteSpace(builder.Configuration.GetConnectionString("redis")))
{
    builder.AddRedisClient("redis", settings =>
    {
        settings.DisableHealthChecks = true;
        settings.DisableTracing = true;
    }, options => options.AbortOnConnectFail = false);
    builder.Services.AddHostedService<DepthPublisher>();
}

// Real readiness probe: Kafka admin metadata must report at least one broker.
builder.Services.AddHealthChecks().AddEmporionKafkaCheck();

var app = builder.Build();

// Wire up OpenTelemetry observable counters once the EngineWorker is constructed
var engine = app.Services.GetRequiredService<EngineWorker>();
Instrumentation.RegisterObservableMetrics(
    () => engine.OrdersProcessed,
    () => engine.TradesMatched,
    () => engine.OrdersRejectedByRisk,
    () => engine.OrdersRejectedByBook,
    () => engine.SelfTradeCancels);

// Must run first so that authentication and rate limiting see the real client address.
app.UseEmporionForwardedHeaders();

if (authEnabled)
{
    app.UseAuthentication();
    app.UseAuthorization();
}
else
{
    app.Logger.LogWarning(
        "Auth:Authority is not configured (Development mode) -> gRPC endpoint authentication disabled.");
}

app.UseRateLimiter();

app.MapDefaultEndpoints();

var grpcEndpoint = app.MapGrpcService<GrpcOrderService>()
    .RequireRateLimiting(RateLimitingExtensions.EdgePolicyName);
if (authEnabled)
    grpcEndpoint.RequireAuthorization();
app.MapGet("/", () => "Emporion Matching Engine active (gRPC & Kafka)");

await app.RunAsync();
