using System.Collections.Concurrent;
using System.Threading.Channels;
using Emporion.Gateway.Hubs;
using Emporion.Protos;
using Google.Protobuf;
using Microsoft.AspNetCore.SignalR;
using StackExchange.Redis;

namespace Emporion.Gateway.Workers;

/// <summary>
///     Passes the order books that the engine publishes on to the browsers. While clients are slow,
///     older books are skipped, because every message replaces the previous one.
/// </summary>
public sealed class BookSubscriber(
    ILogger<BookSubscriber> logger,
    IConnectionMultiplexer redis,
    IHubContext<MarketHub, IMarketClient> hubContext,
    LatestBooks latestBooks) : BackgroundService
{
    private static readonly RedisChannel BookUpdates = RedisChannel.Literal("book_updates");

    private readonly ConcurrentDictionary<string, OrderBookView> _pending = new(StringComparer.Ordinal);
    private readonly Channel<bool> _signal = Channel.CreateBounded<bool>(
        new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var subscriber = redis.GetSubscriber();
        try
        {
            var queue = await subscriber.SubscribeAsync(BookUpdates).WaitAsync(stoppingToken).ConfigureAwait(false);
            queue.OnMessage(message => ProcessMessage(message.Message));

            while (await _signal.Reader.WaitToReadAsync(stoppingToken).ConfigureAwait(false))
            {
                _signal.Reader.TryRead(out _);
                foreach (var symbol in _pending.Keys)
                    if (_pending.TryRemove(symbol, out var book))
                        await BroadcastAsync(book).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            try
            {
                await subscriber.UnsubscribeAsync(BookUpdates).ConfigureAwait(false);
            }
            catch (RedisException)
            {
                // The connection is already gone.
            }
        }
    }

    internal void ProcessMessage(RedisValue message)
    {
        if (message.IsNullOrEmpty) return;

        try
        {
            var book = OrderBookView.From(OrderBookDepth.Parser.ParseFrom((byte[])message!));
            if (book.Symbol.Length == 0) return;

            latestBooks.Update(book);
            _pending[book.Symbol] = book;
            _signal.Writer.TryWrite(true);
        }
        catch (InvalidProtocolBufferException ex)
        {
            logger.LogBadBook(ex.Message);
        }
    }

    private async Task BroadcastAsync(OrderBookView book)
    {
        try
        {
            await hubContext.Clients.All.ReceiveOrderBook(book).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogBroadcastFailure(ex.Message);
        }
    }
}

internal static partial class BookSubscriberLogExtensions
{
    [LoggerMessage(EventId = 415, Level = LogLevel.Warning, Message = "Bad book_updates message: {Reason}")]
    public static partial void LogBadBook(this ILogger logger, string reason);
}
