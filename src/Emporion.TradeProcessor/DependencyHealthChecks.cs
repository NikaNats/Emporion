using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;
using StackExchange.Redis;

namespace Emporion.TradeProcessor;

internal sealed class PostgresHealthCheck(NpgsqlDataSource dataSource) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            await using var command = new NpgsqlCommand("SELECT 1", connection);
            var result = await command.ExecuteScalarAsync(cancellationToken);
            return Convert.ToInt32(result) == 1
                ? HealthCheckResult.Healthy()
                : HealthCheckResult.Unhealthy("Unexpected SELECT 1 result");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy(ex.Message);
        }
    }
}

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

/// <summary>
///     This worker has no HTTP endpoint, so readiness is reported through the log: a warning for
///     every failing dependency on each run, and one message when everything has recovered.
/// </summary>
internal sealed partial class LoggingHealthCheckPublisher(ILogger<LoggingHealthCheckPublisher> logger)
    : IHealthCheckPublisher
{
    private bool _degraded;

    public Task PublishAsync(HealthReport report, CancellationToken cancellationToken)
    {
        if (report.Status == HealthStatus.Healthy)
        {
            if (_degraded) LogRecovered(logger);
            _degraded = false;
            return Task.CompletedTask;
        }

        _degraded = true;
        foreach (var (name, entry) in report.Entries)
            if (entry.Status != HealthStatus.Healthy)
                LogUnhealthy(logger, name, entry.Status, entry.Description);

        return Task.CompletedTask;
    }

    [LoggerMessage(EventId = 311, Level = LogLevel.Warning,
        Message = "Dependency '{Name}' is {Status}: {Description}")]
    private static partial void LogUnhealthy(ILogger logger, string name, HealthStatus status, string? description);

    [LoggerMessage(EventId = 312, Level = LogLevel.Information, Message = "All dependencies are healthy again.")]
    private static partial void LogRecovered(ILogger logger);
}
