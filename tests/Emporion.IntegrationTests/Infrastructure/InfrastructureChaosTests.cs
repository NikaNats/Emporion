using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.TradeProcessor;
using Emporion.TradeProcessor.Data;
using FluentAssertions;
using Google.Protobuf;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NSubstitute;
using StackExchange.Redis;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace Emporion.IntegrationTests.Infrastructure;

public class InfrastructureChaosTests : IAsyncLifetime
{
    private readonly KafkaContainer _kafkaContainer = new KafkaBuilder("confluentinc/cp-kafka:8.4.1")
        .Build();

    private readonly PostgreSqlContainer _postgresContainer = new PostgreSqlBuilder("postgres:18.6")
        .WithDatabase("trade-db")
        .WithUsername("postgres")
        .WithPassword("postgres")
        .Build();

    public async ValueTask InitializeAsync()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await _kafkaContainer.StartAsync(cancellationToken);
        await _postgresContainer.StartAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        await _kafkaContainer.DisposeAsync();
        await _postgresContainer.DisposeAsync();
    }

    [Fact]
    public async Task KafkaBroker_TransientDisconnect_ShouldRecoverAndProcessAllMessagesWithoutLoss()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var bootstrapServers = _kafkaContainer.GetBootstrapAddress();

        var producerConfig = new ProducerConfig { BootstrapServers = bootstrapServers };
        using var producer = new ProducerBuilder<long, SubmitOrderRequest>(producerConfig)
            .SetKeySerializer(Serializers.Int64)
            .SetValueSerializer(TestProtobufSubmitOrderSerializer.Instance)
            .Build();

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = "chaos-verification-group",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<Ignore, byte[]>(consumerConfig).Build();

        for (long i = 1; i <= 5; i++)
            await producer.ProduceAsync("orders", new Message<long, SubmitOrderRequest>
            {
                Key = i,
                Value = new SubmitOrderRequest { Id = i, Price = 100, Quantity = 10, Side = 1 }
            }, cancellationToken);

        // Subscribe once the topic exists; earlier, the consumer can queue an "unknown topic"
        // error that a later Consume call throws.
        consumer.Subscribe("orders");

        await _kafkaContainer.PauseAsync(cancellationToken);

        var backgroundProduceTask = Task.Run(async () =>
        {
            try
            {
                await producer.ProduceAsync("orders", new Message<long, SubmitOrderRequest>
                {
                    Key = 6,
                    Value = new SubmitOrderRequest { Id = 6, Price = 100, Quantity = 10, Side = 1 }
                }, cancellationToken);
                return true;
            }
            catch
            {
                return false;
            }
        }, cancellationToken);

        await Task.Delay(2000, cancellationToken);

        await _kafkaContainer.UnpauseAsync(cancellationToken);

        var produceSuccess = await backgroundProduceTask;
        produceSuccess.Should().BeTrue("the producer must buffer the message through the outage and deliver it on recovery");

        var consumedCount = 0;
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(10));

        while (!timeoutCts.Token.IsCancellationRequested && consumedCount < 6)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (result != null) consumedCount++;
        }

        consumedCount.Should().Be(6);
    }

    [Fact]
    public async Task Postgres_ConnectionDropDuringBulkCopy_ShouldRetryAndPersistWhenDbComesBackOnline()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var rawConnString = _postgresContainer.GetConnectionString();
        var kafkaBootstrap = _kafkaContainer.GetBootstrapAddress();

        var npgsqlBuilder = new NpgsqlConnectionStringBuilder(rawConnString)
        {
            Timeout = 2,
            CommandTimeout = 2
        };
        var resilientConnString = npgsqlBuilder.ConnectionString;

        var services = new ServiceCollection();
        services.AddDbContext<TradeDbContext>(options => options.UseNpgsql(resilientConnString));
        services.AddSingleton(_ => NpgsqlDataSource.Create(resilientConnString));

        var serviceProvider = services.BuildServiceProvider();

        using (var scope = serviceProvider.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<TradeDbContext>();
            await db.Database.ExecuteSqlRawAsync("""
                                                     CREATE TABLE IF NOT EXISTS "Trades" (
                                                         "Id" bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                                                         "TradeId" bigint NOT NULL,
                                                         "MakerOrderId" bigint NOT NULL,
                                                         "TakerOrderId" bigint NOT NULL,
                                                         "Price" bigint NOT NULL,
                                                         "Quantity" bigint NOT NULL,
                                                         "Symbol" text NOT NULL,
                                                         "Timestamp" bigint NOT NULL,
                                                         "InsertedAt" timestamp with time zone NOT NULL
                                                     );
                                                     CREATE UNIQUE INDEX IF NOT EXISTS "IX_Trades_TradeId" ON "Trades" ("TradeId");
                                                 """, cancellationToken);
        }

        var mockConsumer = Substitute.For<IConsumer<Ignore, TradeLogEntry>>();
        var mockRedis = Substitute.For<IConnectionMultiplexer>();
        var mockRedisDb = Substitute.For<IDatabase>();
        mockRedis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(mockRedisDb);

        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:kafka"] = kafkaBootstrap,
                ["ConnectionStrings:trade-db"] = resilientConnString
            })
            .Build();

        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var retryObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new Worker(
            new WorkerSpyLogger(subscribed, retryObserved),
            serviceProvider,
            mockConsumer,
            mockRedis,
            config
        );

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var workerTask = worker.StartAsync(cts.Token);

        // Deterministic startup barrier: Kafka metadata, topic and schema are ready and the
        // consumer has subscribed (EventId 302) before we pause PostgreSQL.
        await subscribed.Task.WaitAsync(TimeSpan.FromSeconds(15), cancellationToken);

        var record = Trade(1) with { LogId = 0 };

        await _postgresContainer.PauseAsync(cancellationToken);

        // No reflection: feed the real batch pipeline through its test seam.
        await worker.AddMessageForTest([record], 0, 1);

        // Deterministic proof the worker actually hit a transient failure and entered
        // retry backoff before the database is brought back online.
        await retryObserved.Task.WaitAsync(TimeSpan.FromSeconds(15), cancellationToken);

        await _postgresContainer.UnpauseAsync(cancellationToken);

        // Deterministic polling instead of an arbitrary 4-second sleep.
        await WaitUntilAsync(async () =>
        {
            using var scope = serviceProvider.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<TradeDbContext>();
            return await db.Trades.CountAsync(cancellationToken) == 1;
        }, TimeSpan.FromSeconds(15), cancellationToken);

        // The table was created by an older version, so this also covers the schema upgrade: a repeat
        // of the same trade is dropped, the same ID in another order log is a different trade.
        await worker.AddMessageForTest([record], 0, 2);
        await worker.AddMessageForTest(
            [record with { LogId = 5, MakerAccountId = 7, TakerAccountId = 8 }], 0, 3);
        await WaitUntilAsync(async () =>
        {
            using var scope = serviceProvider.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<TradeDbContext>();
            var stored = await db.Trades.OrderBy(t => t.LogId).ToListAsync(cancellationToken);
            return stored is [{ LogId: 0 }, { LogId: 5, MakerAccountId: 7, TakerAccountId: 8 }];
        }, TimeSpan.FromSeconds(15), cancellationToken);

        await cts.CancelAsync();
        try
        {
            await workerTask;
        }
        catch (OperationCanceledException)
        {
        }
    }

    [Fact]
    public async Task OverlappingBatches_WithRepeatsAndUnreadableTrades_ShouldStoreEachTradeOnceAndReleaseOffsetsInOrder()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        const int trades = 45_000, repeated = 15_000, unreadableAt = 12_345;

        await using var services = CreateStorageServices();
        var (worker, storedOffsets, subscribed) = CreateWorker(services);
        await worker.StartAsync(cancellationToken);
        await subscribed.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);

        long offset = 0;
        for (var id = 1; id <= trades; id++)
        {
            if (id == unreadableAt) await worker.AddMessageForTest([], 0, offset++);
            await worker.AddMessageForTest([Trade(id)], 0, offset++);
        }

        // An engine that restarts after a crash writes its latest trades again, then new ones.
        for (var id = trades - repeated + 1; id <= trades + 100; id++)
            await worker.AddMessageForTest([Trade(id)], 0, offset++);

        await WaitUntilAsync(
            () => Task.FromResult(storedOffsets.LastOrDefault() == offset),
            TimeSpan.FromSeconds(60), cancellationToken);
        await worker.StopAsync(cancellationToken);

        storedOffsets.Should().BeInAscendingOrder();
        (await CountTradesAsync(services, cancellationToken)).Should().Be((trades + 100, trades + 100));
    }

    [Fact]
    public async Task OverlappingBatches_WhenOneFailsForGood_ShouldNotReleaseLaterOffsetsAndReplayShouldLoseNothing()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        const int trades = 60_000, rejected = 25_000;

        await using var services = CreateStorageServices();
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        var (worker, storedOffsets, subscribed) = CreateWorker(services);
        await worker.StartAsync(cancellationToken);
        await subscribed.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);

        await using (var reject = dataSource.CreateCommand(
                         $"""ALTER TABLE "Trades" ADD CONSTRAINT "Reject" CHECK ("TradeId" <> {rejected})"""))
        {
            await reject.ExecuteNonQueryAsync(cancellationToken);
        }

        // The worker stops reading once it has failed, so this may not get to the end.
        var feeding = Task.Run(async () =>
        {
            for (var id = 1; id <= trades; id++)
                await worker.AddMessageForTest([Trade(id)], 0, id);
        }, cancellationToken);

        var run = async () => await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(60), cancellationToken);
        (await run.Should().ThrowAsync<PostgresException>()).Which.SqlState.Should().Be(PostgresErrorCodes.CheckViolation);
        await feeding.ContinueWith(static _ => { }, cancellationToken).WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);

        // A stored offset is the next one to read, so at most the rejected trade itself.
        var resumeAt = storedOffsets.LastOrDefault(1);
        storedOffsets.Should().BeInAscendingOrder();
        resumeAt.Should().BeLessThanOrEqualTo(rejected);

        await using (var accept = dataSource.CreateCommand("""ALTER TABLE "Trades" DROP CONSTRAINT "Reject" """))
        {
            await accept.ExecuteNonQueryAsync(cancellationToken);
        }

        var (restarted, restartedOffsets, resubscribed) = CreateWorker(services);
        await restarted.StartAsync(cancellationToken);
        await resubscribed.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);
        for (var id = resumeAt; id <= trades; id++)
            await restarted.AddMessageForTest([Trade(id)], 0, id);

        await WaitUntilAsync(
            () => Task.FromResult(restartedOffsets.LastOrDefault() == trades + 1),
            TimeSpan.FromSeconds(60), cancellationToken);
        await restarted.StopAsync(cancellationToken);

        (await CountTradesAsync(services, cancellationToken)).Should().Be((trades, trades));
    }

    [Fact]
    public async Task StoredTrades_ShouldHaveEveryValueInItsColumn()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        string[] symbols = ["EURUSD", "", "ლარი", new string('x', 5_000), "BTCUSD"];
        var trades = Enumerable.Range(0, 2_000).Select(i => new TradeMessage
        {
            Id = i, MakerOrderId = -i, TakerOrderId = long.MaxValue - i, Price = long.MinValue + i, Quantity = 10 + i,
            Symbol = symbols[i % symbols.Length], Timestamp = 1_000_000 + i, LogId = 3, MakerAccountId = 20_000 + i,
            TakerAccountId = 40_000 + i
        }).ToList();

        await using var services = CreateStorageServices();
        var (worker, storedOffsets, subscribed) = CreateWorker(services);
        await worker.StartAsync(cancellationToken);
        await subscribed.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);
        for (var i = 0; i < trades.Count; i++)
            await worker.AddMessageForTest([trades[i]], 0, i);
        await WaitUntilAsync(
            () => Task.FromResult(storedOffsets.LastOrDefault() == trades.Count),
            TimeSpan.FromSeconds(60), cancellationToken);
        await worker.StopAsync(cancellationToken);

        using var scope = services.CreateScope();
        var stored = await scope.ServiceProvider.GetRequiredService<TradeDbContext>().Trades
            .OrderBy(t => t.TradeId)
            .Select(t => new TradeMessage
            {
                Id = t.TradeId, MakerOrderId = t.MakerOrderId, TakerOrderId = t.TakerOrderId, Price = t.Price,
                Quantity = t.Quantity, Symbol = t.Symbol, Timestamp = t.Timestamp, LogId = t.LogId,
                MakerAccountId = t.MakerAccountId, TakerAccountId = t.TakerAccountId
            })
            .ToListAsync(cancellationToken);
        Assert.Equal(trades, stored);
    }

    [Theory]
    [InlineData(false, "LogId,TradeId")]
    [InlineData(true, "Id")]
    public async Task OldTable_ShouldGetTheNaturalPrimaryKeyUnlessSomethingDependsOnTheOldOne(
        bool viewNeedsOldKey, string expectedKey)
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var services = CreateStorageServices();
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        await using (var create = dataSource.CreateCommand("""
                                                           CREATE TABLE "Trades" (
                                                               "Id" bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                                                               "TradeId" bigint NOT NULL,
                                                               "MakerOrderId" bigint NOT NULL,
                                                               "TakerOrderId" bigint NOT NULL,
                                                               "Price" bigint NOT NULL,
                                                               "Quantity" bigint NOT NULL,
                                                               "Symbol" text NOT NULL,
                                                               "Timestamp" bigint NOT NULL,
                                                               "InsertedAt" timestamp with time zone NOT NULL
                                                           );
                                                           CREATE INDEX "IX_Trades_Timestamp" ON "Trades" ("Timestamp");
                                                           CREATE INDEX "IX_Trades_Timestamp_Brin" ON "Trades" USING brin ("Timestamp");
                                                           CREATE INDEX "IX_Trades_Symbol_Timestamp" ON "Trades" ("Symbol", "Timestamp");
                                                           INSERT INTO "Trades" VALUES (DEFAULT, 1, 1, 2, 100, 10, 'EURUSD', 1, now());
                                                           """))
        {
            await create.ExecuteNonQueryAsync(cancellationToken);
        }

        if (viewNeedsOldKey)
        {
            // Selecting "Price" is only allowed because "Id" is the primary key.
            await using var view = dataSource.CreateCommand(
                """CREATE VIEW "Prices" AS SELECT "Id", "Price" FROM "Trades" GROUP BY "Id" """);
            await view.ExecuteNonQueryAsync(cancellationToken);
        }

        // The second start finds the table as the first one left it.
        for (var start = 1; start <= 2; start++)
        {
            var (worker, storedOffsets, subscribed) = CreateWorker(services);
            await worker.StartAsync(cancellationToken);
            await subscribed.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);
            await worker.AddMessageForTest([Trade(start)], 0, start);
            await WaitUntilAsync(
                () => Task.FromResult(!storedOffsets.IsEmpty), TimeSpan.FromSeconds(30), cancellationToken);
            await worker.StopAsync(cancellationToken);

            await using var command = dataSource.CreateCommand("""
                                                               SELECT string_agg(a.attname, ',' ORDER BY k.position)
                                                               FROM pg_constraint c
                                                               CROSS JOIN unnest(c.conkey) WITH ORDINALITY AS k(column_number, position)
                                                               JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.column_number
                                                               WHERE c.conrelid = '"Trades"'::regclass AND c.contype = 'p'
                                                               """);
            Assert.Equal(expectedKey, await command.ExecuteScalarAsync(cancellationToken));
            await using var count = dataSource.CreateCommand("""SELECT count(*) FROM "Trades" """);
            Assert.Equal(1L + start, await count.ExecuteScalarAsync(cancellationToken));

            // One index replaces those of earlier versions.
            await using var indexes = dataSource.CreateCommand("""
                                                               SELECT string_agg(indexrelid::regclass::text, ',')
                                                               FROM pg_index
                                                               WHERE indrelid = '"Trades"'::regclass AND NOT indisunique
                                                               """);
            Assert.Equal("\"IX_Trades_Timestamp_Brin\"", await indexes.ExecuteScalarAsync(cancellationToken));

            // With a volatile default COPY would insert row by row. The time must still be that of the
            // row and not, as with now(), that of the transaction.
            await using var time = dataSource.CreateCommand("""
                                                            SELECT bool_and(p.provolatile <> 'v') AND min("InsertedAt") < max("InsertedAt")
                                                            FROM pg_attrdef d
                                                            JOIN pg_depend r ON r.classid = 'pg_attrdef'::regclass AND r.objid = d.oid
                                                                AND r.refclassid = 'pg_proc'::regclass
                                                            JOIN pg_proc p ON p.oid = r.refobjid, "Trades"
                                                            WHERE d.adrelid = '"Trades"'::regclass AND "LogId" = 9
                                                            """);
            Assert.Equal(start > 1, await time.ExecuteScalarAsync(cancellationToken));
        }
    }

    [Fact]
    public async Task TimeIndex_ShouldFollowTheSettingAndFindTradesByTime()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var services = CreateStorageServices();
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();

        // Each start finds the index of the one before.
        var id = 0;
        foreach (var (setting, expected) in ((string?, string)[])
                 [(null, "brin"), ("BTree", "btree"), ("BTree", "btree"), ("Brin", "brin")])
        {
            var (worker, storedOffsets, subscribed) = CreateWorker(services, setting);
            await worker.StartAsync(cancellationToken);
            await subscribed.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);
            var trade = Trade(++id);
            await worker.AddMessageForTest([trade], 0, id);
            await WaitUntilAsync(
                () => Task.FromResult(!storedOffsets.IsEmpty), TimeSpan.FromSeconds(30), cancellationToken);
            if (expected == "brin") await Worker.SummarizeTimeIndexAsync(dataSource, cancellationToken);
            await worker.StopAsync(cancellationToken);

            await using var index = dataSource.CreateCommand("""
                                                             SELECT string_agg(a.amname, ',')
                                                             FROM pg_index i
                                                             JOIN pg_class c ON c.oid = i.indexrelid
                                                             JOIN pg_am a ON a.oid = c.relam
                                                             WHERE i.indrelid = '"Trades"'::regclass AND NOT i.indisunique
                                                             """);
            Assert.Equal(expected, await index.ExecuteScalarAsync(cancellationToken));
            await using var search = dataSource.CreateCommand($"""
                                                               SET enable_seqscan = off;
                                                               SELECT "TradeId" FROM "Trades" WHERE "Timestamp" = {trade.Timestamp}
                                                               """);
            Assert.Equal((long)id, await search.ExecuteScalarAsync(cancellationToken));
        }
    }

    [Fact]
    public async Task StoredTrades_ShouldUseAnImportStartedInAdvanceWithoutLeavingItOpen()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var services = CreateStorageServices();
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        await using (var create = dataSource.CreateCommand(
                         $"""CREATE TABLE "Trades" ({string.Join(", ", TradeCopyBuffer.Columns.Split(", ").Select(c => $"{c} {(c == "\"Symbol\"" ? "text" : "bigint")}"))}, UNIQUE ("LogId", "TradeId"))"""))
        {
            await create.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var imports = new TradeImports(dataSource, maxStarted: 2);

        async Task StoreAsync(params long[] ids)
        {
            var rows = new TradeCopyBuffer(ids.Length);
            foreach (var id in ids) rows.Add(Trade(id));
            await imports.StoreAsync(rows, cancellationToken);
        }

        // Every batch leaves a started import to the next one, and a repeat keeps nothing of its batch.
        await StoreAsync(1, 2);
        await StoreAsync(3);
        Assert.Equal(1, imports.StartedCount);
        var repeat = await Assert.ThrowsAsync<PostgresException>(() => StoreAsync(4, 3));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, repeat.SqlState);
        await StoreAsync(4);
        Assert.Equal((4, 4), await CountTradesAsync(services, cancellationToken));

        // A lost connection fails one batch, which can then be stored on a new one.
        await using (var crash = dataSource.CreateCommand(
                         "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"))
        {
            await crash.ExecuteNonQueryAsync(cancellationToken);
        }

        var lost = await Assert.ThrowsAnyAsync<NpgsqlException>(() => StoreAsync(5));
        Assert.True(lost.IsTransient);
        await StoreAsync(5);

        // Without trades none stays open: it would keep others from changing the table.
        await WaitUntilAsync(() => Task.FromResult(imports.StartedCount == 0), TimeSpan.FromSeconds(30), cancellationToken);
        await using (var alter = dataSource.CreateCommand(
                         """SET lock_timeout = '5s'; ALTER TABLE "Trades" ADD COLUMN "New" int; RESET lock_timeout"""))
        {
            await alter.ExecuteNonQueryAsync(cancellationToken);
        }

        await StoreAsync(6);
        Assert.Equal((6, 6), await CountTradesAsync(services, cancellationToken));
    }

    [Fact]
    public async Task DiskConfirmation_ShouldStoreTradesAgainBeforeReleasingThemWhenTheDatabaseMayHaveCrashed()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        await using var services = CreateStorageServices();
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        var events = new ConcurrentQueue<string>();
        var confirmation = new DiskConfirmation(
            dataSource,
            (rows, _) =>
            {
                events.Enqueue($"stored {rows.Rows} again");
                return Task.FromResult(rows.Rows);
            },
            (partition, offset) => events.Enqueue($"released {partition}:{offset}"),
            NullLogger.Instance);

        async Task StoreAsync(int partition, long offset, int session)
        {
            var batch = new Emporion.TradeProcessor.TradeBatch(2);
            batch.Add([Trade(offset), Trade(offset + 1)], partition, offset, default(ActivityContext));
            batch.Encode();
            await confirmation.AddAsync(batch, session);
        }

        var run = confirmation.RunAsync();
        await WaitUntilAsync(() => Task.FromResult(confirmation.Session == 1), TimeSpan.FromSeconds(30), cancellationToken);
        await StoreAsync(0, 5, session: 1);
        await WaitUntilAsync(() => Task.FromResult(events.Count == 1), TimeSpan.FromSeconds(30), cancellationToken);

        // A crash of the server ends every session.
        await using (var crash = dataSource.CreateCommand(
                         "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"))
        {
            await crash.ExecuteNonQueryAsync(cancellationToken);
        }

        await StoreAsync(1, 8, session: 1);
        await WaitUntilAsync(() => Task.FromResult(events.Count == 3), TimeSpan.FromSeconds(30), cancellationToken);

        // Stored before the new session began, but added after it.
        await StoreAsync(0, 9, session: 1);
        await WaitUntilAsync(() => Task.FromResult(events.Count == 5), TimeSpan.FromSeconds(30), cancellationToken);

        await StoreAsync(0, 11, session: confirmation.Session);
        confirmation.Complete();
        await run.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);

        Assert.Equal(
            ["released 0:5", "stored 2 again", "released 1:8", "stored 2 again", "released 0:9", "released 0:11"], events);
        await Assert.ThrowsAsync<InvalidOperationException>(() => StoreAsync(0, 12, session: 2));
    }

    private static TradeMessage Trade(long id) => new()
    {
        Id = id, MakerOrderId = id * 2, TakerOrderId = id * 2 + 1, Price = 10050, Quantity = 10, Symbol = "EURUSD",
        Timestamp = DateTime.UtcNow.Ticks, LogId = 9
    };

    private ServiceProvider CreateStorageServices()
    {
        var services = new ServiceCollection();
        services.AddDbContext<TradeDbContext>(options => options.UseNpgsql(_postgresContainer.GetConnectionString()));
        services.AddSingleton(_ => NpgsqlDataSource.Create(_postgresContainer.GetConnectionString()));
        return services.BuildServiceProvider();
    }

    /// <summary>A worker without a real consumer; the offsets it would hand to Kafka are recorded.</summary>
    private (Worker Worker, ConcurrentQueue<long> StoredOffsets, Task Subscribed) CreateWorker(
        IServiceProvider services, string? timeIndex = null)
    {
        var storedOffsets = new ConcurrentQueue<long>();
        var consumer = Substitute.For<IConsumer<Ignore, TradeLogEntry>>();
        consumer.When(c => c.StoreOffset(Arg.Any<TopicPartitionOffset>()))
            .Do(call => storedOffsets.Enqueue(call.Arg<TopicPartitionOffset>().Offset.Value));

        var redis = Substitute.For<IConnectionMultiplexer>();
        redis.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(Substitute.For<IDatabase>());

        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:kafka"] = _kafkaContainer.GetBootstrapAddress(),
                ["TradeProcessor:TimeIndex"] = timeIndex
            })
            .Build();

        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new Worker(
            new WorkerSpyLogger(subscribed, new TaskCompletionSource()), services, consumer, redis, config);
        return (worker, storedOffsets, subscribed.Task);
    }

    private static async Task<(long Rows, long Distinct)> CountTradesAsync(
        IServiceProvider services, CancellationToken cancellationToken)
    {
        await using var command = services.GetRequiredService<NpgsqlDataSource>()
            .CreateCommand("""SELECT count(*), count(DISTINCT "TradeId") FROM "Trades" """);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private sealed class WorkerSpyLogger(
        TaskCompletionSource subscribed,
        TaskCompletionSource retryObserved) : ILogger<Worker>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var msg = formatter(state, exception);
            if (eventId.Id == 302 || msg.Contains("Listening to topic", StringComparison.Ordinal))
                subscribed.TrySetResult();
            else if (logLevel == LogLevel.Warning &&
                     msg.Contains("Database write failed", StringComparison.Ordinal))
                retryObserved.TrySetResult();
        }
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> predicate,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(timeout);

        while (!timeoutCts.IsCancellationRequested)
        {
            if (await predicate()) return;
            try
            {
                await Task.Delay(100, timeoutCts.Token);
            }
            catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested)
            {
                break;
            }
        }

        throw new TimeoutException($"Condition was not met within {timeout}.");
    }

    private sealed class TestProtobufSubmitOrderSerializer : ISerializer<SubmitOrderRequest>
    {
        public static readonly TestProtobufSubmitOrderSerializer Instance = new();

        public byte[] Serialize(SubmitOrderRequest data, SerializationContext context)
        {
            var size = data.CalculateSize();
            var buffer = GC.AllocateUninitializedArray<byte>(size);
            data.WriteTo(buffer);
            return buffer;
        }
    }
}