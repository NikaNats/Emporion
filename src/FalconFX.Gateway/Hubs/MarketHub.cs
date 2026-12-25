using Microsoft.AspNetCore.SignalR;

namespace FalconFX.Gateway.Hubs;

// Strongly typed interface prevents "Magic Strings" in the SendAsync call
public interface IMarketClient
{
    Task ReceiveMarketUpdate(string symbol, long price);

    /// <summary>The complete visible order book of one symbol; replaces the previous one.</summary>
    Task ReceiveOrderBook(OrderBookView book);
}

public sealed class MarketHub : Hub<IMarketClient>
{
    private readonly ILogger<MarketHub> _logger;

    private readonly LatestPrices? _latestPrices;

    private readonly LatestBooks? _latestBooks;

    public MarketHub(
        ILogger<MarketHub> logger, LatestPrices? latestPrices = null, LatestBooks? latestBooks = null)
    {
        _latestBooks = latestBooks;
        _logger = logger;
        _latestPrices = latestPrices;
    }

    public override async Task OnConnectedAsync()
    {
        await base.OnConnectedAsync();
        _logger.LogClientConnected(Context.ConnectionId);

        foreach (var (symbol, price) in _latestPrices?.All ?? [])
            await Clients.Caller.ReceiveMarketUpdate(symbol, price);
        // In a fixed order, so that the page can add one instrument after the other without moving any.
        foreach (var book in (_latestBooks?.All ?? []).OrderBy(b => b.Symbol, StringComparer.Ordinal))
            await Clients.Caller.ReceiveOrderBook(book);
    }

    /// <summary>Unix milliseconds. Browsers compare it with their own clock to tell how old a book is.</summary>
    public long GetServerTime() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    public override async Task OnDisconnectedAsync(Exception? exception)
    {
        _logger.LogClientDisconnected(Context.ConnectionId);
        await base.OnDisconnectedAsync(exception);
    }
}

// ═══════════════════════════════════════════
//  ZERO-ALLOCATION LOGGING EXTENSIONS
// ═══════════════════════════════════════════
internal static partial class MarketHubLogExtensions
{
    [LoggerMessage(EventId = 401, Level = LogLevel.Information, Message = "Client Connected: {ConnectionId}")]
    public static partial void LogClientConnected(this ILogger logger, string connectionId);

    [LoggerMessage(EventId = 402, Level = LogLevel.Information, Message = "Client Disconnected: {ConnectionId}")]
    public static partial void LogClientDisconnected(this ILogger logger, string connectionId);
}