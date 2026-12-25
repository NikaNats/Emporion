using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace Emporion.ServiceDefaults;

/// <summary>
///     Propagates W3C traceparent/tracestate through Kafka message headers, which Kafka
///     does not do automatically. Used only for sampled orders to avoid hot-path overhead.
/// </summary>
public static class KafkaTracing
{
    private static readonly DistributedContextPropagator Propagator = DistributedContextPropagator.Current;

    /// <summary>Trace contexts are only worth reading when this process exports traces.</summary>
    public static bool IsEnabled(IConfiguration configuration)
        => !string.IsNullOrWhiteSpace(configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]);

    public static void Inject(Activity? activity, Headers headers)
    {
        if (activity is null) return;

        Propagator.Inject(activity, headers, static (carrier, key, value) =>
        {
            if (carrier is Headers h && value is not null)
                h.Add(key, Encoding.UTF8.GetBytes(value));
        });
    }

    public static ActivityContext Extract(Headers? headers)
    {
        if (headers is null || headers.Count == 0) return default;

        Propagator.ExtractTraceIdAndState(
            headers,
            static (object? carrier, string fieldName, out string? fieldValue, out IEnumerable<string>? fieldValues) =>
            {
                fieldValues = null;
                if (carrier is Headers h && h.TryGetLastBytes(fieldName, out var bytes))
                {
                    fieldValue = Encoding.UTF8.GetString(bytes);
                    return;
                }

                fieldValue = null;
            },
            out var traceParent,
            out var traceState);

        return ActivityContext.TryParse(traceParent, traceState, out var context) ? context : default;
    }
}
