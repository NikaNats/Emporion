using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text;
using System.Threading.Channels;
using FalconFX.Gateway.Hubs;
using Microsoft.AspNetCore.SignalR;
using StackExchange.Redis;

namespace FalconFX.Gateway.Workers;

/// <summary>
///     High-speed Gateway Redis Subscriber worker node.
///     Consumes market updates from Redis Pub/Sub using UTF-8 zero-allocation parsing
///     and streams live prices to SignalR web clients without ThreadPool starvation.
/// </summary>
public sealed class RedisSubscriber : BackgroundService
{
    private const int MaxPooledSymbols = 10_000;
    private const int MaxSymbolChars = 64;

    // OpenTelemetry Metrics (2026 Observability Standard)
    private static readonly Meter GatewayMeter = new("FalconFX.Gateway");

    private static readonly Counter<long> UpdatesReceivedCounter =
        GatewayMeter.CreateCounter<long>("gateway.updates.received", "updates",
            "Total market updates received from Redis");

    private static readonly Counter<long> UpdatesBroadcastedCounter =
        GatewayMeter.CreateCounter<long>("gateway.updates.broadcasted", "broadcasts",
            "Total updates pushed to SignalR clients");

    // Instance-scoped: no cross-test pollution and no global state shared between hosts.
    private readonly ConcurrentDictionary<string, string> _symbolPool = new();
    private readonly ConcurrentDictionary<string, string>.AlternateLookup<ReadOnlySpan<char>> _symbolLookup;
    private int _pooledSymbolCount;

    private readonly LatestPrices _latestPrices;
    private readonly IConfiguration _config;
    private readonly IHubContext<MarketHub, IMarketClient> _hubContext;
    private readonly ILogger<RedisSubscriber> _logger;

    // Per-symbol coalescing: a burst of 10,000 EURUSD ticks cannot evict a pending GBPUSD
    // update. Only the latest price per symbol is retained until the broadcaster consumes it.
    private readonly ConcurrentDictionary<string, long> _dirtyPrices = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _queuedSymbols = new(StringComparer.Ordinal);
    private readonly Channel<string> _dirtySymbols = Channel.CreateUnbounded<string>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

    private readonly IConnectionMultiplexer _redis;

    public RedisSubscriber(
        ILogger<RedisSubscriber> logger,
        IConnectionMultiplexer redis,
        IHubContext<MarketHub, IMarketClient> hubContext,
        IConfiguration config,
        LatestPrices? latestPrices = null)
    {
        _latestPrices = latestPrices ?? new LatestPrices();
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _redis = redis ?? throw new ArgumentNullException(nameof(redis));
        _hubContext = hubContext ?? throw new ArgumentNullException(nameof(hubContext));
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _symbolLookup = _symbolPool.GetAlternateLookup<ReadOnlySpan<char>>();
    }

    /// <summary>Exposed for tests without reflection.</summary>
    internal IReadOnlyDictionary<string, string> PooledSymbols => _symbolPool;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogRedisSubscriberStarting();

        var subscriber = _redis.GetSubscriber();
        var channel = RedisChannel.Literal("market_updates");
        _logger.LogListeningToRedisChannel("market_updates");

        var broadcastTask = Task.Run(() => SignalRBroadcastLoopAsync(stoppingToken), CancellationToken.None);

        try
        {
            // Plain callbacks may run concurrently, so an older price could overwrite a newer one.
            // A message queue delivers them one at a time in the order Redis sent them.
            var queue = await subscriber.SubscribeAsync(channel).WaitAsync(stoppingToken).ConfigureAwait(false);
            queue.OnMessage(message => ProcessMessage(message.Message));

            // After subscribing, so no update falls between the stored and the live prices.
            await LoadStoredPricesAsync(stoppingToken).ConfigureAwait(false);
            await broadcastTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            await broadcastTask.ConfigureAwait(false);
        }
        finally
        {
            try
            {
                await subscriber.UnsubscribeAsync(channel).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort subscription cleanup during teardown
            }
        }
    }

    /// <summary>Reads the last price of every symbol that TradeProcessor keeps in Redis.</summary>
    private async Task LoadStoredPricesAsync(CancellationToken token)
    {
        const string prefix = "ticker:";
        try
        {
            var database = _redis.GetDatabase();
            foreach (var server in _redis.GetServers())
            {
                if (!server.IsConnected || server.IsReplica) continue;

                await foreach (var key in server.KeysAsync(pattern: prefix + "*")
                                   .WithCancellation(token).ConfigureAwait(false))
                {
                    var value = await database.StringGetAsync(key).ConfigureAwait(false);
                    if (value.TryParse(out long price)) _latestPrices.Add(key.ToString()[prefix.Length..], price);
                }
            }
        }
        catch (RedisException ex)
        {
            // Only the first prices are missing; live updates are unaffected.
            _logger.LogStoredPricesUnavailable(ex.Message);
        }
    }

    internal void ProcessMessage(RedisValue message)
    {
        if (message.IsNullOrEmpty) return;

        try
        {
            ReadOnlyMemory<byte> memory = message;
            var span = memory.Span;

            var colonIdx = span.IndexOf((byte)':');
            if (colonIdx <= 0 || colonIdx == span.Length - 1) return;

            var symbolBytes = span[..colonIdx];
            var priceBytes = span[(colonIdx + 1)..];

            // Require the ENTIRE price slice to be consumed: rejects "10550abc"
            if (!Utf8Parser.TryParse(priceBytes, out long price, out var bytesConsumed) ||
                bytesConsumed != priceBytes.Length)
                return;

            if (Encoding.UTF8.GetMaxCharCount(symbolBytes.Length) > MaxSymbolChars)
            {
                _logger.LogBadMessageFormat("symbol is too long");
                return;
            }

            Span<char> charBuffer = stackalloc char[MaxSymbolChars];
            var charCount = Encoding.UTF8.GetChars(symbolBytes, charBuffer);
            ReadOnlySpan<char> symbolChars = charBuffer[..charCount];

            if (!_symbolLookup.TryGetValue(symbolChars, out var symbol))
            {
                symbol = symbolChars.ToString();
                // Atomic counter avoids acquiring every bucket lock on each lookup miss.
                if (Volatile.Read(ref _pooledSymbolCount) < MaxPooledSymbols &&
                    _symbolPool.TryAdd(symbol, symbol))
                    Interlocked.Increment(ref _pooledSymbolCount);
            }

            UpdatesReceivedCounter.Add(1);

            // Coalesce by symbol: overwrite the pending price, enqueue the key only once.
            _dirtyPrices[symbol] = price;
            if (_queuedSymbols.TryAdd(symbol, 0))
                _dirtySymbols.Writer.TryWrite(symbol);
        }
        catch (Exception ex)
        {
            _logger.LogBadMessageFormat(ex.Message);
        }
    }

    private async Task SignalRBroadcastLoopAsync(CancellationToken token)
    {
        try
        {
            while (await _dirtySymbols.Reader.WaitToReadAsync(token).ConfigureAwait(false))
            while (_dirtySymbols.Reader.TryRead(out var symbol))
            {
                _queuedSymbols.TryRemove(symbol, out _);
                if (!_dirtyPrices.TryRemove(symbol, out var price)) continue;

                _latestPrices.Update(symbol, price);

                try
                {
                    await _hubContext.Clients.All.ReceiveMarketUpdate(symbol, price)
                        .ConfigureAwait(false);

                    UpdatesBroadcastedCounter.Add(1);
                }
                catch (Exception ex)
                {
                    // A disconnected web client must not kill the broadcast loop, but the
                    // failure still needs to be visible in telemetry.
                    _logger.LogBroadcastFailure(ex.Message);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Graceful shutdown
        }
    }
}

internal static partial class RedisSubscriberLogExtensions
{
    [LoggerMessage(EventId = 410, Level = LogLevel.Information, Message = "🚀 Gateway Redis Subscriber starting...")]
    public static partial void LogRedisSubscriberStarting(this ILogger logger);

    [LoggerMessage(EventId = 411, Level = LogLevel.Information,
        Message = "🎧 Gateway listening to Redis channel '{Channel}'...")]
    public static partial void LogListeningToRedisChannel(this ILogger logger, string channel);

    [LoggerMessage(EventId = 412, Level = LogLevel.Warning, Message = "Bad market_updates message format: {Reason}")]
    public static partial void LogBadMessageFormat(this ILogger logger, string reason);

    [LoggerMessage(EventId = 413, Level = LogLevel.Warning, Message = "SignalR broadcast failed: {Message}")]
    public static partial void LogBroadcastFailure(this ILogger logger, string message);

    [LoggerMessage(EventId = 414, Level = LogLevel.Warning, Message = "Stored prices could not be read: {Message}")]
    public static partial void LogStoredPricesUnavailable(this ILogger logger, string message);
}
