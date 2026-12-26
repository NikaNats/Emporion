using System.Threading.Channels;
using Confluent.Kafka;
using Emporion.Protos;
using Emporion.ServiceDefaults;

namespace Emporion.MarketMaker;

/// <summary>
///     Reads the trades the engine publishes, starting with the next one. Participants learn from them
///     where the market is and which of their own orders were filled.
/// </summary>
internal sealed class TradeFeed(IConfiguration config, ILogger logger)
{
    private const string Topic = "trades";
    private const int MaxStartAttempts = 10;

    // When the simulation cannot keep up, the oldest trades are the least interesting.
    private readonly Channel<TradeMessage> _trades = Channel.CreateBounded<TradeMessage>(
        new BoundedChannelOptions(200_000)
        {
            FullMode = BoundedChannelFullMode.DropOldest, SingleReader = true, SingleWriter = true
        });

    private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Completes when no later trade can be missed, or when trades cannot be read at all.</summary>
    public Task Started => _started.Task;

    public bool TryRead(out TradeMessage trade) => _trades.Reader.TryRead(out trade);

    public async Task RunAsync(CancellationToken token)
    {
        try
        {
            await KafkaUtils.EnsureTopicExistsAsync(config, logger, Topic).ConfigureAwait(false);
            for (var attempt = 1;; attempt++)
                try
                {
                    var topic = await KafkaUtils.DescribeTopicAsync(config, Topic, token).ConfigureAwait(false);
                    await Task.Run(() => Read(topic.PartitionCount, token), CancellationToken.None)
                        .ConfigureAwait(false);
                    return;
                }
                catch (KafkaException ex) when (!Started.IsCompleted && attempt < MaxStartAttempts)
                {
                    // A topic that was just created can take a moment until it can be read.
                    logger.LogTradeFeedInterrupted(ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), token).ConfigureAwait(false);
                }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            // The participants then follow the fair value and renew their quotes from time to time.
            logger.LogTradeFeedStopped(ex.Message);
        }
        finally
        {
            _started.TrySetResult();
        }
    }

    private void Read(int partitions, CancellationToken token)
    {
        var symbols = new SymbolCache([.. SimulatedInstrument.All.Select(i => i.Symbol)]);
        var deserializer = new TradeLogEntryDeserializer(symbols);
        using var consumer = new ConsumerBuilder<Ignore, TradeLogEntry>(new ConsumerConfig
        {
            BootstrapServers = config.GetConnectionString("kafka"),
            GroupId = "market-maker", // required by the client; no offsets are stored
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Latest,
            FetchWaitMaxMs = 10
        }.ApplyKafkaSecurity(config)).SetValueDeserializer(deserializer).Build();

        // Offset.End would be looked up later, and trades until then would be missed.
        consumer.Assign(Enumerable.Range(0, partitions)
            .Select(p => new TopicPartition(Topic, p))
            .Select(p => new TopicPartitionOffset(p, consumer.QueryWatermarkOffsets(p, TimeSpan.FromSeconds(10)).High))
            .ToList());
        _started.TrySetResult();
        using var reader = new KafkaLogReader<TradeLogEntry>(consumer, deserializer, readHeaders: false);
        while (!token.IsCancellationRequested)
            try
            {
                if (reader.TryRead(100, out var logged))
                    foreach (ref readonly var trade in logged.Value.Trades)
                        _trades.Writer.TryWrite(trade);
            }
            catch (KafkaException ex) when (!ex.Error.IsFatal)
            {
                logger.LogTradeFeedInterrupted(ex.Error.Reason);
                token.WaitHandle.WaitOne(TimeSpan.FromSeconds(1));
            }
    }
}

internal static partial class TradeFeedLogExtensions
{
    [LoggerMessage(EventId = 510, Level = LogLevel.Warning, Message = "Trades cannot be read at the moment: {Reason}")]
    public static partial void LogTradeFeedInterrupted(this ILogger logger, string reason);

    [LoggerMessage(EventId = 511, Level = LogLevel.Error,
        Message = "Trades are no longer read; participants do not see their fills: {Reason}")]
    public static partial void LogTradeFeedStopped(this ILogger logger, string reason);
}
