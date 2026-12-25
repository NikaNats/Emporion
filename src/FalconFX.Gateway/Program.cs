using System.Text;
using FalconFX.Gateway;
using FalconFX.Gateway.Hubs;
using FalconFX.Gateway.Workers;
using FalconFX.ServiceDefaults;

Console.OutputEncoding = Encoding.UTF8;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
var authEnabled = builder.AddFalconJwtAuthentication();
// A connected browser holds its slot for as long as the page is open, and one office or mobile
// network can share an address, so the concurrency limit is far higher than for plain requests.
builder.AddFalconRateLimiting(maxConcurrentPerIp: 1_000);

// 1. Add Redis Client
if (string.IsNullOrWhiteSpace(builder.Configuration.GetConnectionString("redis")))
    throw new InvalidOperationException("Redis connection string 'redis' is missing.");

builder.AddRedisClient("redis", settings => settings.DisableTracing = !KafkaTracing.IsEnabled(builder.Configuration));

// Real readiness probe: Redis must answer PING within two seconds.
builder.Services.AddHealthChecks()
    .AddCheck<RedisHealthCheck>("redis", tags: ["ready"]);

// 2. Configure SignalR. No Redis backplane: every Gateway instance subscribes to the market
//    data channel itself and serves its own clients, so a backplane would deliver each update
//    once per instance.
builder.Services.AddSignalR()
    .AddMessagePackProtocol(); // binary for .NET/TS clients; JSON stays active for index.html

// 3. Register Background Worker (Redis Listener)
builder.Services.AddSingleton<LatestPrices>();
builder.Services.AddHostedService<RedisSubscriber>();
builder.Services.AddSingleton<LatestBooks>();
builder.Services.AddHostedService<BookSubscriber>();

// 4. CORS Policy for Frontend / React / Web Clients
// Never combine AllowCredentials() with a wildcard/reflected origin: that enables
// Cross-Site WebSocket Hijacking (CSWSH) against the SignalR hub.
var allowedOrigins = builder.Configuration.GetSection("Cors:AllowedOrigins").Get<string[]>();

builder.Services.AddCors(options =>
{
    options.AddPolicy("GatewayCors", policy =>
    {
        if (allowedOrigins is { Length: > 0 })
            policy.WithOrigins(allowedOrigins)
                .AllowAnyMethod()
                .AllowAnyHeader()
                .AllowCredentials();
        else if (builder.Environment.IsDevelopment())
            policy.WithOrigins("http://localhost:5224", "https://localhost:7139")
                .AllowAnyMethod()
                .AllowAnyHeader()
                .AllowCredentials();
        else
            throw new InvalidOperationException(
                "Cors:AllowedOrigins must be configured in non-development environments.");
    });
});

var app = builder.Build();

// Must run first so that rate limiting sees the real client address.
app.UseFalconForwardedHeaders();

app.Use((context, next) =>
{
    var headers = context.Response.Headers;
    headers.XContentTypeOptions = "nosniff";
    headers.ContentSecurityPolicy = "base-uri 'none'; object-src 'none'; frame-ancestors 'none'";
    headers["Referrer-Policy"] = "no-referrer";
    return next(context);
});

app.MapDefaultEndpoints();

// Enable Static Files (Serves index.html from wwwroot)
app.UseDefaultFiles();
app.UseStaticFiles();

app.UseCors("GatewayCors");
app.UseRateLimiter();

if (authEnabled)
{
    app.UseAuthentication();
    app.UseAuthorization();
}
else
{
    app.Logger.LogWarning(
        "Auth:Authority is not configured (Development mode) -> endpoint authentication disabled.");
}

// Authorization is applied by endpoint routing, never by a hardcoded attribute.
var hubEndpoint = app.MapHub<MarketHub>("/markethub")
    .RequireRateLimiting(RateLimitingExtensions.EdgePolicyName);
if (authEnabled)
    hubEndpoint.RequireAuthorization();

// Fallback for SPA (Single Page Application)
app.MapFallbackToFile("index.html");

await app.RunAsync();
