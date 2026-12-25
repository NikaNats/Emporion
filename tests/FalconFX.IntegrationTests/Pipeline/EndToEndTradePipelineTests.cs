using System.Net;
using Aspire.Hosting.Testing;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using FalconFX.AppHost;
using FalconFX.Protos;
using FalconFX.ServiceDefaults;
using FluentAssertions;
using Google.Protobuf;
using Microsoft.AspNetCore.SignalR.Client;
using Npgsql;
using StackExchange.Redis;

namespace FalconFX.IntegrationTests.Pipeline;

public class EndToEndTradePipelineTests
{
    [Fact]
    public async Task Gateway_ShouldServeWebIndexHtml_AndExposeMarketHubEndpoint()
    {
        // Arrange
        var cancellationToken = TestContext.Current.CancellationToken;
        var appHost = await DistributedApplicationTestingBuilder
            .CreateAsync<AppHostProgram>(cancellationToken);

        await using var app = await appHost.BuildAsync(cancellationToken);
        await app.StartAsync(cancellationToken);

        var httpClient = app.CreateHttpClient("gateway");

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        // Act 1: Get Index Page
        var indexResponse = await httpClient.GetAsync("/", cts.Token);

        // Assert 1
        indexResponse.StatusCode.Should().Be(HttpStatusCode.OK);
        var content = await indexResponse.Content.ReadAsStringAsync(cts.Token);
        content.Should().Contain("<h1>FalconFX</h1>");

        // Act 2: Check SignalR Hub endpoint availability
        var hubNegotiateResponse =
            await httpClient.PostAsync("/markethub/negotiate?negotiateVersion=1", null, cts.Token);

        // Assert 2: SignalR Negotiate should return 200 OK or 400 (if version missing), but not 404
        hubNegotiateResponse.StatusCode.Should().NotBe(HttpStatusCode.NotFound);
    }

    [Fact]
    public async Task FullTradePipeline_MatchingOrders_ShouldPersistToPostgres_AndBroadcastViaSignalR()
    {
        var ct = TestContext.Current.CancellationToken;
        var previousBenchmarkMode = Environment.GetEnvironmentVariable("BENCHMARK_MODE");
        Environment.SetEnvironmentVariable("BENCHMARK_MODE", "true");

        try
        {
            var appHost = await DistributedApplicationTestingBuilder
                .CreateAsync<AppHostProgram>(ct);
            await using var app = await appHost.BuildAsync(ct);
            await app.StartAsync(ct);

            var kafkaBootstrap = await GetConnectionStringAsync("kafka");
            var pgConnection = await GetConnectionStringAsync("trade-db");
            var redisConnection = await GetConnectionStringAsync("redis");

            async Task<string> GetConnectionStringAsync(string resource) =>
                await app.GetConnectionStringAsync(resource, ct)
                ?? throw new InvalidOperationException($"AppHost has no connection string for '{resource}'.");

            var gatewayEndpoint = app.GetEndpoint("gateway");

            // 1. Connect a real SignalR client. Development without Auth:Authority leaves the
            //    hub anonymous, so no token is required here.
            var receivedTick = new TaskCompletionSource<(string Symbol, long Price)>(
                TaskCreationOptions.RunContinuationsAsynchronously);

            await using var hub = new HubConnectionBuilder()
                .WithUrl(new Uri(gatewayEndpoint, "/markethub"))
                .Build();

            hub.On<string, long>("ReceiveMarketUpdate",
                (symbol, price) => receivedTick.TrySetResult((symbol, price)));
            await hub.StartAsync(ct);

            // 2. Make sure the orders topic exists before producing (the engine may not have
            //    started its EnsureTopicExistsAsync path yet).
            await EnsureTopicAsync(kafkaBootstrap, "orders");

            using var producer = new ProducerBuilder<long, byte[]>(
                new ProducerConfig { BootstrapServers = kafkaBootstrap }).Build();

            var sell = new SubmitOrderRequest
            {
                Id = 1001, Side = 2, Price = 100, Quantity = 10, Symbol = "EURUSD"
            };
            var buy = new SubmitOrderRequest
            {
                Id = 1002, Side = 1, Price = 100, Quantity = 10, Symbol = "EURUSD"
            };

            // Same symbol key => same partition => 1001 is processed before 1002.
            var symbolKey = KafkaPartitioning.GetSymbolKey("EURUSD");
            await producer.ProduceAsync("orders",
                new Message<long, byte[]> { Key = symbolKey, Value = sell.ToByteArray() }, ct);
            await producer.ProduceAsync("orders",
                new Message<long, byte[]> { Key = symbolKey, Value = buy.ToByteArray() }, ct);

            // 3. Assert SignalR receives the executed trade price.
            var (symbol, price) = await receivedTick.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            symbol.Should().Be("EURUSD");
            price.Should().Be(100);

            // 4. Assert PostgreSQL persisted the trade.
            var builder = new NpgsqlConnectionStringBuilder(pgConnection)
            {
                GssEncryptionMode = GssEncryptionMode.Disable,
                SslMode = SslMode.Disable
            };
            await using var connection = new NpgsqlConnection(builder.ConnectionString);
            await connection.OpenAsync(ct);
            await using var command = new NpgsqlCommand(
                """
                SELECT COUNT(*) FROM "Trades"
                WHERE "MakerOrderId" = 1001 AND "TakerOrderId" = 1002
                """, connection);
            var count = Convert.ToInt64(await command.ExecuteScalarAsync(ct));
            count.Should().Be(1);

            // 5. The committed trade must also have published a Redis ticker update.
            using var redis = await ConnectionMultiplexer.ConnectAsync(redisConnection);
            (await redis.GetDatabase().StringGetAsync("ticker:EURUSD")).HasValue.Should().BeTrue();
        }
        finally
        {
            Environment.SetEnvironmentVariable("BENCHMARK_MODE", previousBenchmarkMode);
        }
    }

    private static async Task EnsureTopicAsync(string bootstrapServers, string topic)
    {
        var config = new AdminClientConfig { BootstrapServers = bootstrapServers };
        using var admin = new AdminClientBuilder(config).Build();
        try
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = topic,
                    NumPartitions = 6,
                    ReplicationFactor = 1
                }
            ]);
        }
        catch (CreateTopicsException ex) when (ex.Results[0].Error.Code == ErrorCode.TopicAlreadyExists)
        {
            // Expected on a warm broker.
        }
    }
}
