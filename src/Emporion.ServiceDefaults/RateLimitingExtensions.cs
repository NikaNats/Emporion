using System.Net;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.HttpOverrides;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Emporion.ServiceDefaults;

public static class RateLimitingExtensions
{
    public const string EdgePolicyName = "EmporionEdgeLimit";

    private const string KnownProxiesKey = "ForwardedHeaders:KnownProxies";

    /// <summary>
    ///     Per-client-IP edge limits on HTTP requests. A long-lived stream counts as one request,
    ///     so message-level limits must be applied by the stream handler itself.
    ///     <c>RateLimiting:RequestsPerSecondPerIp</c> and <c>RateLimiting:MaxConcurrentPerIp</c>
    ///     override the defaults.
    /// </summary>
    public static WebApplicationBuilder AddEmporionRateLimiting(
        this WebApplicationBuilder builder,
        int permitLimitPerSecond = 200,
        int maxConcurrentPerIp = 64)
    {
        permitLimitPerSecond = ReadPositive(builder.Configuration, "RateLimiting:RequestsPerSecondPerIp")
                               ?? permitLimitPerSecond;
        maxConcurrentPerIp = ReadPositive(builder.Configuration, "RateLimiting:MaxConcurrentPerIp")
                             ?? maxConcurrentPerIp;

        builder.Services.AddRateLimiter(options =>
        {
            options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;

            options.AddPolicy(EdgePolicyName, httpContext =>
            {
                var clientKey = httpContext.Connection.RemoteIpAddress?.ToString() ?? "unknown";
                return RateLimitPartition.GetTokenBucketLimiter(clientKey, _ => new TokenBucketRateLimiterOptions
                {
                    TokenLimit = permitLimitPerSecond,
                    TokensPerPeriod = permitLimitPerSecond,
                    ReplenishmentPeriod = TimeSpan.FromSeconds(1),
                    QueueLimit = 0,
                    AutoReplenishment = true
                });
            });

            options.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(httpContext =>
            {
                // Orchestrator probes must never be starved by client traffic from the same IP.
                if (httpContext.Request.Path.StartsWithSegments(Extensions.HealthEndpointPath) ||
                    httpContext.Request.Path.StartsWithSegments(Extensions.AlivenessEndpointPath))
                    return RateLimitPartition.GetNoLimiter("health");

                var clientKey = httpContext.Connection.RemoteIpAddress?.ToString() ?? "unknown";
                return RateLimitPartition.GetConcurrencyLimiter(clientKey, _ => new ConcurrencyLimiterOptions
                {
                    PermitLimit = maxConcurrentPerIp,
                    QueueLimit = 0
                });
            });
        });

        return builder;
    }

    private static int? ReadPositive(IConfiguration configuration, string key)
        => configuration.GetValue<int?>(key) switch
        {
            null => null,
            <= 0 => throw new InvalidOperationException($"{key} must be positive."),
            { } value => value
        };

    /// <summary>
    ///     Restores the real client IP behind a reverse proxy so every client gets its own limit.
    ///     Opt-in: X-Forwarded-* headers are honoured only from the addresses listed in
    ///     <c>ForwardedHeaders:KnownProxies</c>. Call before <c>UseRateLimiter</c>.
    /// </summary>
    public static WebApplication UseEmporionForwardedHeaders(this WebApplication app)
    {
        var proxies = app.Configuration.GetSection(KnownProxiesKey).Get<string[]>();
        if (proxies is not { Length: > 0 }) return app;

        var options = new ForwardedHeadersOptions
        {
            ForwardedHeaders = ForwardedHeaders.XForwardedFor | ForwardedHeaders.XForwardedProto
        };

        foreach (var proxy in proxies)
        {
            if (!IPAddress.TryParse(proxy, out var address))
                throw new InvalidOperationException($"{KnownProxiesKey} contains an invalid IP address: '{proxy}'.");

            options.KnownProxies.Add(address);
        }

        app.UseForwardedHeaders(options);
        return app;
    }
}
