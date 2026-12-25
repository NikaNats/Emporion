namespace Emporion.ServiceDefaults;

/// <summary>
///     Deterministic, allocation-free partition key hashing so every message for the same
///     trading symbol routes to the same Kafka partition across all processes. Never use
///     string.GetHashCode() here: it is randomized per process.
/// </summary>
public static class KafkaPartitioning
{
    public static long GetSymbolKey(string? symbol)
    {
        ReadOnlySpan<char> span = string.IsNullOrWhiteSpace(symbol) ? "EURUSD" : symbol;

        unchecked
        {
            const ulong fnvOffsetBasis = 14695981039346656037UL;
            const ulong fnvPrime = 1099511628211UL;

            var hash = fnvOffsetBasis;
            foreach (var ch in span)
            {
                hash ^= ch;
                hash *= fnvPrime;
            }

            // Clear the sign bit so the key is always non-negative.
            return (long)(hash & 0x7FFF_FFFF_FFFF_FFFFUL);
        }
    }
}
