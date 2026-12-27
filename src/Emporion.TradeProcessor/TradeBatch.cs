using System.Diagnostics;
using Emporion.Protos;
using Emporion.TradeProcessor.Data;

namespace Emporion.TradeProcessor;

/// <summary>Trades that are stored together, and the last offset of each partition among them.</summary>
internal sealed class TradeBatch(int expectedTrades)
{
    private const int MaxTraceLinks = 16;

    /// <summary>
    ///     Rows that follow each other and have ascending trade IDs. The IDs of another run can lie in between, but
    ///     within a partition they only grow, so this hardly happens.
    /// </summary>
    private readonly record struct Run(long FirstTradeId, int Start, int Length, int Rows);

    private readonly TradeCopyBuffer _received = new(expectedTrades);
    private readonly TradeCopyBuffer _sorted = new(0); // only grows if a batch has to be rearranged
    private readonly List<Run> _runs = [];
    private long _lastTradeId;
    private long _lastLogId;

    public Dictionary<int, long> Offsets { get; } = [];

    /// <summary>The last price of each symbol.</summary>
    public Dictionary<string, long> Prices { get; } = [with(StringComparer.Ordinal)];

    /// <summary>Links to sampled producer traces; bounded, since a batch can hold thousands.</summary>
    public List<ActivityLink> TraceLinks { get; } = [];

    public int Rows => _received.Rows;

    /// <summary>Also true for a batch that only holds the offsets of unreadable messages.</summary>
    public bool HasContent => Offsets.Count > 0;

    /// <summary>What to store, once <see cref="Encode" /> was called.</summary>
    public TradeCopyBuffer CopyData { get; private set; } = new(0);

    /// <summary>
    ///     Adds a whole message, which has no trades if it was unreadable. Messages are never split: once the
    ///     batch is stored, its offsets are finished.
    /// </summary>
    public void Add(ReadOnlySpan<TradeMessage> trades, int partition, long offset, ActivityContext traceContext)
    {
        Offsets[partition] = offset;
        for (var i = 0; i < trades.Length; i++)
        {
            ref readonly var trade = ref trades[i];
            var start = _received.Length;
            _received.Add(in trade);

            if (_runs.Count > 0 && trade.LogId == _lastLogId && trade.Id >= _lastTradeId)
            {
                var run = _runs[^1];
                _runs[^1] = run with { Length = _received.Length - run.Start, Rows = run.Rows + 1 };
            }
            else
            {
                _runs.Add(new Run(trade.Id, start, _received.Length - start, 1));
            }

            _lastLogId = trade.LogId;
            _lastTradeId = trade.Id;

            // A message mostly has a single symbol, as the same string instance.
            if (i == trades.Length - 1 || !ReferenceEquals(trade.Symbol, trades[i + 1].Symbol))
                Prices[trade.Symbol] = trade.Price;
        }

        if (traceContext != default && TraceLinks.Count < MaxTraceLinks) TraceLinks.Add(new ActivityLink(traceContext));
    }

    /// <summary>
    ///     Puts the runs in the order of their trade IDs. They arrive grouped by instrument; PostgreSQL then
    ///     had to split half-filled index pages, and the index grew by a quarter more.
    /// </summary>
    public void Encode()
    {
        CopyData = _received;
        if (_runs.Count < 2) return;

        _runs.Sort(static (a, b) => a.FirstTradeId.CompareTo(b.FirstTradeId));
        _sorted.Clear();
        foreach (var run in _runs) _sorted.Append(_received, run.Start, run.Length, run.Rows);
        CopyData = _sorted;
    }

    public void Clear()
    {
        Offsets.Clear();
        Prices.Clear();
        TraceLinks.Clear();
        _runs.Clear();
        _received.Clear();
        _sorted.Clear();
    }
}
