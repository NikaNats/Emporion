using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace Emporion.ServiceDefaults;

public static class KafkaUtils
{
    public static async Task WaitForBrokerReady(IConfiguration config, ILogger logger, CancellationToken token)
    {
        var connectionString = config.GetConnectionString("kafka");
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException("Kafka connection string 'kafka' is missing or invalid.");

        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = connectionString,
            SocketTimeoutMs = 10_000,
            ApiVersionRequestTimeoutMs = 10_000,
            LogConnectionClose = false
        }.ApplyKafkaSecurity(config);

        logger.LogInformation("⏳ Checking Kafka availability at {ConnectionString}...", connectionString);

        // Build the admin client once: retries only re-issue GetMetadata, they do not
        // recreate connections or leak native handles.
        using var adminClient = new AdminClientBuilder(adminConfig)
            .SetLogHandler((_, msg) =>
            {
                if (msg.Level < SyslogLevel.Info)
                    logger.LogDebug("[Kafka Admin] {Message}", msg.Message);
            })
            .Build();

        while (!token.IsCancellationRequested)
        {
            try
            {
                var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(5));
                if (metadata.Brokers.Count > 0)
                {
                    logger.LogInformation("✅ Kafka is READY. Found {Count} brokers.", metadata.Brokers.Count);
                    return;
                }
            }
            catch (Exception ex) when (!token.IsCancellationRequested)
            {
                logger.LogWarning("Waiting for Kafka... ({Message})", ex.Message);
            }

            await Task.Delay(2000, token).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Fetch settings for consumers that must keep up with a busy topic. By default librdkafka
    ///     pauses fetching for a full second once enough messages are buffered, which caps a fast
    ///     consumer at a fraction of what broker and network deliver. With a pause of 1 ms a buffer of
    ///     100,000 messages is enough; 500,000 took more memory and were not faster. A message can hold
    ///     many orders or trades, so the buffer is also limited in bytes; 48 and 128 MB were not faster.
    /// </summary>
    public static ConsumerConfig ApplyHighThroughputFetch(this ConsumerConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);

        config.QueuedMinMessages = 100_000;
        config.QueuedMaxMessagesKbytes = 16 * 1024; // upper bound of the read-ahead memory
        config.FetchMaxBytes = 64 * 1024 * 1024;
        config.MaxPartitionFetchBytes = 8 * 1024 * 1024;
        config.FetchQueueBackoffMs = 1;
        return config;
    }

    /// <summary>Identity and size of a topic.</summary>
    /// <param name="Id">
    ///     Broker-assigned topic ID, which changes whenever a topic (or the whole log directory) is
    ///     recreated. Offsets are only comparable between two reads of the same ID.
    /// </param>
    /// <param name="PartitionCount">Partitions are numbered from 0 to this number minus one.</param>
    public readonly record struct TopicInfo(string Id, int PartitionCount);

    public static async Task<TopicInfo> DescribeTopicAsync(
        IConfiguration config,
        string topicName,
        CancellationToken ct = default)
    {
        var adminConfig = new AdminClientConfig { BootstrapServers = config.GetConnectionString("kafka") }
            .ApplyKafkaSecurity(config);
        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        var result = await adminClient.DescribeTopicsAsync(
                TopicCollection.OfTopicNames([topicName]),
                new DescribeTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) })
            .WaitAsync(ct)
            .ConfigureAwait(false);

        var topic = result.TopicDescriptions[0];
        return new TopicInfo(topic.TopicId.ToString(), topic.Partitions.Count);
    }

    /// <summary>
    ///     Creates the topic if it does not exist. Unless configured, it gets one replica per broker,
    ///     up to three. With three replicas a write is acknowledged only when two brokers have it, so
    ///     losing one broker loses no acknowledged order or trade.
    /// </summary>
    /// <remarks>
    ///     <c>Kafka:ReplicationFactor</c> and <c>Kafka:MinInSyncReplicas</c> override the defaults. The
    ///     settings of an existing topic are never changed.
    /// </remarks>
    public static async Task EnsureTopicExistsAsync(
        IConfiguration config,
        ILogger logger,
        string topicName,
        int numPartitions = 6,
        CancellationToken ct = default)
    {
        var connectionString = config.GetConnectionString("kafka");
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException("Kafka connection string 'kafka' is missing or invalid.");

        var adminConfig = new AdminClientConfig { BootstrapServers = connectionString }
            .ApplyKafkaSecurity(config);
        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        const int maxAttempts = 5;
        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            try
            {
                var (replicationFactor, minInSyncReplicas) = ResolveReplication(
                    config, adminClient.GetMetadata(TimeSpan.FromSeconds(10)).Brokers.Count);
                var topicSpec = new TopicSpecification
                {
                    Name = topicName,
                    NumPartitions = numPartitions,
                    ReplicationFactor = replicationFactor,
                    Configs = new Dictionary<string, string>
                    {
                        ["max.message.bytes"] = "10485760", // 10 MB
                        ["compression.type"] = "lz4",
                        ["min.insync.replicas"] = minInSyncReplicas.ToString(CultureInfo.InvariantCulture)
                    }
                };

                await adminClient.CreateTopicsAsync(
                        [topicSpec],
                        new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) })
                    .WaitAsync(ct)
                    .ConfigureAwait(false);
                logger.LogInformation(
                    "✅ Topic '{TopicName}' created with {Partitions} partitions, {Replicas} replica(s) and a 10MB payload limit.",
                    topicName, numPartitions, replicationFactor);
                return;
            }
            catch (CreateTopicsException e) when (e.Results[0].Error.Code == ErrorCode.TopicAlreadyExists)
            {
                logger.LogInformation("👌 Topic '{TopicName}' already exists.", topicName);
                return;
            }
            catch (CreateTopicsException e) when (attempt < maxAttempts && IsTransient(e.Results[0].Error.Code))
            {
                logger.LogWarning(
                    "Topic creation retry {Attempt}/{Max} for '{TopicName}': {Reason}",
                    attempt, maxAttempts, topicName, e.Results[0].Error.Reason);
                await Task.Delay(TimeSpan.FromSeconds(attempt), ct).ConfigureAwait(false);
            }
            catch (CreateTopicsException e)
            {
                logger.LogError("❌ Failed to create topic '{TopicName}': {ErrorReason}",
                    topicName, e.Results[0].Error.Reason);
                throw;
            }
        }
    }

    internal static (short ReplicationFactor, int MinInSyncReplicas) ResolveReplication(
        IConfiguration config, int brokerCount)
    {
        var replicas = ReadPositive(config, "Kafka:ReplicationFactor") ?? Math.Clamp(brokerCount, 1, 3);

        // One less than the replicas keeps the topic writable while a broker is down.
        var minInSync = ReadPositive(config, "Kafka:MinInSyncReplicas") ?? Math.Max(1, replicas - 1);
        if (minInSync > replicas)
            throw new InvalidOperationException(
                $"Kafka:MinInSyncReplicas ({minInSync}) must not exceed the replication factor ({replicas}).");

        return (checked((short)replicas), minInSync);
    }

    private static int? ReadPositive(IConfiguration config, string key)
    {
        var value = config[key];
        if (string.IsNullOrWhiteSpace(value)) return null;

        return int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) && parsed > 0
            ? parsed
            : throw new InvalidOperationException($"{key} must be a positive integer, got '{value}'.");
    }

    private static bool IsTransient(ErrorCode code) => code is
        ErrorCode.BrokerNotAvailable or
        ErrorCode.LeaderNotAvailable or
        ErrorCode.GroupCoordinatorNotAvailable or
        ErrorCode.NotCoordinatorForGroup or
        ErrorCode.RequestTimedOut or
        ErrorCode.NetworkException;
}
