using Emporion.TradeProcessor;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace Emporion.TradeProcessor.Tests.Registration;

public class TradeProcessorRegistrationTests
{
    [Fact]
    public void AddTradeProcessorServices_RegistersNpgsqlDataSource_ForBinaryCopyPath()
    {
        // AddNpgsqlDbContext only registers the DbContext; Worker resolves NpgsqlDataSource
        // directly for COPY FROM STDIN, so the registration must exist independently.
        using var provider = BuildServices();

        // Each batch opens a pooled connection, which would otherwise start with DISCARD ALL.
        var settings = new NpgsqlConnectionStringBuilder(
            provider.GetRequiredService<NpgsqlDataSource>().ConnectionString);
        settings.NoResetOnClose.Should().BeTrue();
    }

    [Fact]
    public void AddTradeProcessorServices_ChecksKafkaOnlyWithItsOwnHealthCheck()
    {
        // The check of the Aspire integration builds a producer from the consumer's settings. Kafka
        // rejects one of them, so that check always reported the service as unhealthy.
        using var provider = BuildServices();

        provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value.Registrations
            .Select(r => r.Name)
            .Where(name => name.Contains("kafka", StringComparison.OrdinalIgnoreCase))
            .Should().Equal("kafka");
    }

    private static ServiceProvider BuildServices()
    {
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
        {
            EnvironmentName = Environments.Development
        });

        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:trade-db"] =
                "Host=127.0.0.1;Port=5432;Database=trade-db;Username=postgres;Password=postgres",
            ["ConnectionStrings:kafka"] = "127.0.0.1:9092",
            ["ConnectionStrings:redis"] = "127.0.0.1:6379"
        });

        builder.AddTradeProcessorServices();

        return builder.Services.BuildServiceProvider();
    }
}
