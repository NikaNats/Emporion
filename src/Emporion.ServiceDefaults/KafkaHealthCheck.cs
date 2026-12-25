using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Emporion.ServiceDefaults;

/// <summary>
///     Readiness probe: Kafka admin metadata must report at least one broker. The admin client is
///     created once and reused, so probing does not churn native handles and broker connections.
/// </summary>
public sealed class KafkaHealthCheck(IConfiguration configuration) : IHealthCheck, IDisposable
{
    private readonly Lazy<IAdminClient> _adminClient = new(() =>
        new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = configuration.GetConnectionString("kafka")
        }.ApplyKafkaSecurity(configuration)).Build());

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var adminClient = _adminClient.Value;
            var metadata = await Task.Run(
                () => adminClient.GetMetadata(TimeSpan.FromSeconds(3)), cancellationToken).ConfigureAwait(false);

            return metadata.Brokers.Count > 0
                ? HealthCheckResult.Healthy($"{metadata.Brokers.Count} broker(s) available")
                : HealthCheckResult.Unhealthy("No brokers available");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy(ex.Message);
        }
    }

    public void Dispose()
    {
        if (_adminClient.IsValueCreated) _adminClient.Value.Dispose();
    }
}

public static class KafkaHealthCheckExtensions
{
    public static IHealthChecksBuilder AddEmporionKafkaCheck(this IHealthChecksBuilder builder)
    {
        builder.Services.TryAddSingleton<KafkaHealthCheck>();
        return builder.AddCheck<KafkaHealthCheck>("kafka", tags: ["ready"]);
    }
}
