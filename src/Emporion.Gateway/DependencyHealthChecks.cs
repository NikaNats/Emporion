using Microsoft.Extensions.Diagnostics.HealthChecks;
using StackExchange.Redis;

namespace Emporion.Gateway;

internal sealed class RedisHealthCheck(IConnectionMultiplexer redis) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var latency = await redis.GetDatabase().PingAsync();
            return latency < TimeSpan.FromSeconds(2)
                ? HealthCheckResult.Healthy()
                : HealthCheckResult.Unhealthy($"Redis latency {latency.TotalMilliseconds}ms");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy(ex.Message);
        }
    }
}
