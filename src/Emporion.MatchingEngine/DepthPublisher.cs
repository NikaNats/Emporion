using System.Diagnostics;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;
using Google.Protobuf;
using StackExchange.Redis;

namespace Emporion.MatchingEngine;

/// <summary>
///     Shows the order books to the outside, ten times a second. Losing an update is harmless because
///     every message is complete, so problems with Redis never slow down or stop matching.
/// </summary>
internal sealed class DepthPublisher(
    EngineWorker engine,
    IConnectionMultiplexer redis,
    ILogger<DepthPublisher> logger) : BackgroundService
{
    private static readonly RedisChannel Channel = RedisChannel.Literal("book_updates");
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(100);

    /// <summary>Unchanged books are repeated this often, for a Gateway that has just started.</summary>
    private static readonly TimeSpan RepeatInterval = TimeSpan.FromSeconds(1);

    private static readonly Dictionary<string, PriceFormat> PriceFormats = InstrumentCatalog.All.ToDictionary(
        i => i.Symbol,
        i => new PriceFormat
        {
            Offset = i.PriceOffset, Decimals = i.PriceDecimals, MinPrice = i.MinPrice, MaxPrice = i.MaxPrice
        },
        StringComparer.Ordinal);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var subscriber = redis.GetSubscriber();
        var published = new Dictionary<string, (BookDepth Book, long At)>(StringComparer.Ordinal);
        var sequences = InstrumentCatalog.All.ToDictionary(i => i.Symbol, _ => 0L, StringComparer.Ordinal);
        var epoch = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var isFailing = false;
        using var timer = new PeriodicTimer(Interval);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                var books = await engine.CaptureDepthAsync(stoppingToken).ConfigureAwait(false);
                var timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                try
                {
                    foreach (var book in books)
                    {
                        if (published.TryGetValue(book.Symbol, out var last) && book.ShowsTheSameAs(last.Book) &&
                            Stopwatch.GetElapsedTime(last.At) < RepeatInterval)
                            continue;

                        // Counted before publishing: a message may arrive although Redis reported an
                        // error, and two different books must never have the same number.
                        var message = ToMessage(book, epoch, ++sequences[book.Symbol], timestamp);
                        await subscriber.PublishAsync(Channel, message.ToByteArray()).ConfigureAwait(false);
                        published[book.Symbol] = (book, Stopwatch.GetTimestamp());
                    }

                    isFailing = false;
                }
                catch (Exception ex) when (ex is RedisException or TimeoutException)
                {
                    if (!isFailing) logger.LogDepthPublishFailed(ex.Message);
                    isFailing = true;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // The service or the engine is stopping.
        }
    }

    internal static OrderBookDepth ToMessage(BookDepth book, long epoch, long sequence, long timestamp) => new()
    {
        Symbol = book.Symbol,
        LastPrice = book.LastPrice,
        Bids = { book.Bids.Select(ToMessage) },
        Asks = { book.Asks.Select(ToMessage) },
        Epoch = epoch,
        Sequence = sequence,
        Timestamp = timestamp,
        PriceFormat = PriceFormats[book.Symbol]
    };

    private static PriceLevel ToMessage(BookLevel level) => new() { Price = level.Price, Quantity = level.Quantity };
}

internal static partial class DepthPublisherLogExtensions
{
    [LoggerMessage(EventId = 130, Level = LogLevel.Warning,
        Message = "Order books cannot be published to Redis; matching continues: {Reason}")]
    public static partial void LogDepthPublishFailed(this ILogger logger, string reason);
}
