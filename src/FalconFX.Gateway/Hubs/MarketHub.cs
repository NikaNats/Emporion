using Microsoft.AspNetCore.SignalR;

namespace FalconFX.Gateway.Hubs;

// Strongly typed interface prevents "Magic Strings" in the SendAsync call
public interface IMarketClient
{
    Task ReceiveMarketUpdate(string symbol, long price);
}

public sealed class MarketHub : Hub<IMarketClient>
{
    private readonly ILogger<MarketHub> _logger;

    private readonly LatestPrices? _latestPrices;

    public MarketHub(ILogger<MarketHub> logger, LatestPrices? latestPrices = null)
    {
        _logger = logger;
        _latestPrices = latestPrices;
    }

    public override async Task OnConnectedAsync()
    {
        await base.OnConnectedAsync();
        _logger.LogClientConnected(Context.ConnectionId);

        if (_latestPrices is null) return;
        foreach (var (symbol, price) in _latestPrices.All)
            await Clients.Caller.ReceiveMarketUpdate(symbol, price);
    }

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