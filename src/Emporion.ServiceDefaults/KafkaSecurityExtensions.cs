using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace Emporion.ServiceDefaults;

/// <summary>
///     Applies the shared Kafka security settings (SASL/SCRAM + TLS) to any client config.
///     Local Aspire development has no security settings configured, so it is a no-op there.
///     Fails closed: a setting that is present but cannot be applied throws instead of silently
///     leaving the client on an unauthenticated plaintext connection.
/// </summary>
public static class KafkaSecurityExtensions
{
    public static TConfig ApplyKafkaSecurity<TConfig>(this TConfig clientConfig, IConfiguration config)
        where TConfig : ClientConfig
    {
        ArgumentNullException.ThrowIfNull(clientConfig);
        ArgumentNullException.ThrowIfNull(config);

        var protocolSetting = config["Kafka:SecurityProtocol"];
        var mechanismSetting = config["Kafka:SaslMechanism"];
        var username = config["Kafka:SaslUsername"];
        var password = config["Kafka:SaslPassword"];
        var caLocation = config["Kafka:SslCaLocation"];

        if (string.IsNullOrWhiteSpace(protocolSetting))
        {
            if (!string.IsNullOrWhiteSpace(mechanismSetting) || !string.IsNullOrWhiteSpace(username) ||
                !string.IsNullOrWhiteSpace(password) || !string.IsNullOrWhiteSpace(caLocation))
                throw new InvalidOperationException(
                    "Kafka security settings are present but Kafka:SecurityProtocol is missing.");

            return clientConfig;
        }

        var protocol = Parse<SecurityProtocol>(protocolSetting, "Kafka:SecurityProtocol");
        clientConfig.SecurityProtocol = protocol;

        if (!string.IsNullOrWhiteSpace(caLocation))
            clientConfig.SslCaLocation = caLocation;

        if (protocol is not (SecurityProtocol.SaslSsl or SecurityProtocol.SaslPlaintext))
            return clientConfig;

        var mechanism = string.IsNullOrWhiteSpace(mechanismSetting)
            ? SaslMechanism.ScramSha512
            : Parse<SaslMechanism>(mechanismSetting, "Kafka:SaslMechanism");
        clientConfig.SaslMechanism = mechanism;

        if (mechanism is SaslMechanism.Plain or SaslMechanism.ScramSha256 or SaslMechanism.ScramSha512 &&
            (string.IsNullOrWhiteSpace(username) || string.IsNullOrWhiteSpace(password)))
            throw new InvalidOperationException(
                $"Kafka:SaslUsername and Kafka:SaslPassword are required for SASL mechanism {mechanism}.");

        clientConfig.SaslUsername = username;
        clientConfig.SaslPassword = password;

        return clientConfig;
    }

    /// <summary>Accepts both .NET names ("SaslSsl") and librdkafka spellings ("SASL_SSL", "SCRAM-SHA-512").</summary>
    private static TEnum Parse<TEnum>(string value, string key) where TEnum : struct, Enum
    {
        var normalized = value.Trim()
            .Replace("_", "", StringComparison.Ordinal)
            .Replace("-", "", StringComparison.Ordinal);

        // Enum.TryParse also accepts raw numbers, so require a defined member name.
        if (normalized.Length > 0 && char.IsLetter(normalized[0]) &&
            Enum.TryParse<TEnum>(normalized, true, out var parsed) && Enum.IsDefined(parsed))
            return parsed;

        throw new InvalidOperationException(
            $"{key} has unsupported value '{value}'. Supported values: {string.Join(", ", Enum.GetNames<TEnum>())}.");
    }
}
