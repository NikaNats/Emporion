using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using Emporion.TradeProcessor.Data;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;

namespace Emporion.TradeProcessor;

/// <summary>
///     Registers the TradeProcessor service graph. Kept separate from top-level
///     <c>Program</c> so the DI composition can be asserted by tests without starting the host.
/// </summary>
internal static class TradeProcessorRegistration
{
    internal static IHostApplicationBuilder AddTradeProcessorServices(this IHostApplicationBuilder builder)
    {
        builder.AddServiceDefaults();
        var tracing = KafkaTracing.IsEnabled(builder.Configuration);

        // 1. Configure High-Throughput Kafka Consumer
        builder.AddKafkaConsumer<Ignore, TradeLogEntry>("kafka", settings =>
        {
            // This check builds a producer from the consumer's settings, which Kafka rejects, so it
            // always reported Unhealthy. AddEmporionKafkaCheck below asks the broker instead.
            settings.DisableHealthChecks = true;
            settings.Config.GroupId = "trade-processor-group";
            settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
            settings.Config.EnableAutoCommit = true;
            settings.Config.AutoCommitIntervalMs = 1000;
            settings.Config.EnableAutoOffsetStore = false;
            settings.Config.FetchMinBytes = 1; // Zero fetch delay
            settings.Config.ApplyHighThroughputFetch();
            settings.Config.SessionTimeoutMs = 10_000; // a crashed instance's partitions move after 10 s
            settings.Config.HeartbeatIntervalMs = 3_000;
            settings.Config.ConsumeResultFields = tracing ? "topic,headers" : "topic";
            settings.Config.MaxPollIntervalMs = 300000;
            settings.Config.SocketTimeoutMs = 30000;
            settings.Config.ApplyKafkaSecurity(builder.Configuration);
        }, consumerBuilder => consumerBuilder.SetValueDeserializer(new TradeLogEntryDeserializer(new SymbolCache())));

        // 2. Configure PostgreSQL
        var tradeDbConnectionString = builder.Configuration.GetConnectionString("trade-db")
                                      ?? throw new InvalidOperationException(
                                          "PostgreSQL connection string 'trade-db' is missing.");

        // Local Aspire containers do not offer TLS/GSSAPI; disabling them is only safe in Development.
        if (builder.Environment.IsDevelopment())
        {
            var csBuilder = new NpgsqlConnectionStringBuilder(tradeDbConnectionString)
            {
                GssEncryptionMode = GssEncryptionMode.Disable,
                SslMode = SslMode.Disable
            };
            tradeDbConnectionString = csBuilder.ConnectionString;
        }

        builder.AddNpgsqlDbContext<TradeDbContext>("trade-db", settings =>
        {
            settings.ConnectionString = tradeDbConnectionString;
            settings.DisableTracing = !tracing;
        });

        // AddNpgsqlDbContext only registers the DbContext. The binary COPY hot path needs the
        // underlying data source, so register it explicitly against the same connection string.
        // The Worker leaves nothing behind in a session that DISCARD ALL would have to clear before each
        // batch. Without it a connection also keeps its block of row IDs.
        var workerConnectionString = new NpgsqlConnectionStringBuilder(tradeDbConnectionString)
        {
            NoResetOnClose = true
        }.ConnectionString;
        var waitForDisk = Worker.WaitsForDisk(builder.Configuration);
        builder.Services.AddSingleton(_ => CreateWorkerDataSource(workerConnectionString, waitForDisk));

        builder.AddRedisClient("redis", settings => settings.DisableTracing = !tracing);
        builder.Services.AddHostedService<Worker>();

        // 3. Real readiness checks (PostgreSQL, Kafka, Redis) alongside the "self" liveness check.
        builder.Services.AddHealthChecks()
            .AddCheck<PostgresHealthCheck>("postgres", tags: ["ready"])
            .AddEmporionKafkaCheck()
            .AddCheck<RedisHealthCheck>("redis", tags: ["ready"]);
        builder.Services.AddSingleton<IHealthCheckPublisher, LoggingHealthCheckPublisher>();

        return builder;
    }

    private static NpgsqlDataSource CreateWorkerDataSource(string connectionString, bool waitForDisk)
    {
        var dataSource = new NpgsqlDataSourceBuilder(connectionString);
        // A commit then returns before it is on disk. DiskConfirmation makes up for that.
        const string doNotWait = "SET synchronous_commit = off";
        if (!waitForDisk)
            dataSource.UsePhysicalConnectionInitializer(
                static connection =>
                {
                    using var command = new NpgsqlCommand(doNotWait, connection);
                    command.ExecuteNonQuery();
                },
                static async connection =>
                {
                    await using var command = new NpgsqlCommand(doNotWait, connection);
                    await command.ExecuteNonQueryAsync().ConfigureAwait(false);
                });
        return dataSource.Build();
    }
}
