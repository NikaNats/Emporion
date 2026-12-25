using System.Text;

namespace Emporion.AppHost;

public class AppHostProgram
{
    public static void Main(string[] args)
    {
        Console.OutputEncoding = Encoding.UTF8;

        var builder = DistributedApplication.CreateBuilder(args);

        var benchmarkMode = string.Equals(
            Environment.GetEnvironmentVariable("BENCHMARK_MODE"),
            "true",
            StringComparison.OrdinalIgnoreCase);

        // 1. Kafka + Kafka UI. Development keeps the log on a volume: the engine's order book
        //    snapshot refers to Kafka offsets and is only usable while that log survives.
        var kafka = builder.AddKafka("kafka")
            .WithEnvironment("KAFKA_HEAP_OPTS", "-Xms512m -Xmx1024m")
            .WithEnvironment("KAFKA_LOG4J_LOGGERS",
                "kafka.controller=WARN,state.change.logger=WARN,kafka.log.LogLoader=WARN,kafka.coordinator.group=WARN");
        if (!benchmarkMode)
            kafka = kafka.WithDataVolume();
        kafka = kafka.WithKafkaUI();

        // 2. Postgres + PgAdmin. Benchmarks must run against an ephemeral database so
        //    TRUNCATE can never touch developer data; development keeps a durable volume.
        //    The defaults suit a very small server: with them, parallel batches of trades wait for
        //    log buffers, and frequent checkpoints make PostgreSQL log whole pages. None of these
        //    settings weakens durability, but recovery after a crash can take longer.
        var postgres = builder.AddPostgres("postgres")
            .WithArgs("-c", "shared_buffers=512MB", "-c", "wal_buffers=64MB", "-c", "max_wal_size=4GB");
        if (!benchmarkMode)
            postgres = postgres.WithDataVolume();
        postgres = postgres.WithPgAdmin();

        var tradeDb = postgres.AddDatabase("trade-db");

        // 3. Redis + Redis Commander
        var redis = builder.AddRedis("redis")
            .WithRedisCommander();

        // 4. Matching Engine. In benchmark/E2E runs Kafka and PostgreSQL are ephemeral, so
        //    a snapshot left in the service's bin folder would seek past fresh offsets on the
        //    next run. Disable snapshots for those runs via the same BENCHMARK_MODE flag.
        var matchingEngine = builder.AddDotnetProject("matching-engine",
                "../Emporion.MatchingEngine/Emporion.MatchingEngine.csproj")
            .WithReference(kafka)
            .WithReference(redis) // order book depth for the Gateway
            .WaitFor(kafka);

        // Snapshots live in the build output, so a clean build deletes them. The order flow here is
        // synthetic: continue with empty books instead of stopping as a real deployment would.
        matchingEngine = benchmarkMode
            ? matchingEngine.WithEnvironment("BENCHMARK_MODE", "true")
            : matchingEngine.WithEnvironment("Engine__MissingSnapshot",
                Environment.GetEnvironmentVariable("Engine__MissingSnapshot") ?? "StartEmpty");

        // 5. Market Maker
        var marketMaker = builder.AddDotnetProject("market-maker",
                "../Emporion.MarketMaker/Emporion.MarketMaker.csproj")
            .WithReference(kafka)
            .WaitFor(kafka)
            .WaitFor(matchingEngine);

        // Only force idle mode when the clean E2E benchmark is running
        if (benchmarkMode)
            marketMaker = marketMaker.WithEnvironment("BENCHMARK_MODE", "true");

        // 6. Trade Processor
        var tradeProcessor = builder.AddDotnetProject("trade-processor",
                "../Emporion.TradeProcessor/Emporion.TradeProcessor.csproj")
            .WithReference(kafka)
            .WithReference(tradeDb)
            .WithReference(redis)
            .WaitFor(kafka)
            .WaitFor(tradeDb)
            .WaitFor(redis);

        // 7. Gateway
        var gateway = builder.AddDotnetProject("gateway",
                "../Emporion.Gateway/Emporion.Gateway.csproj")
            .WithReference(redis)
            .WaitFor(redis)
            .WithExternalHttpEndpoints(); // Serves wwwroot/index.html & SignalR

        builder.Build().Run();
    }
}