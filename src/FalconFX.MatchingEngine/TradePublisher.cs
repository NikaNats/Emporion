using System.Diagnostics;
using FalconFX.Protos;

namespace FalconFX.MatchingEngine;

/// <summary>
///     Writes trades to the trade log and reports every confirmed or failed one to the ticket of the
///     order that caused it.
/// </summary>
internal interface ITradePublisher
{
    /// <summary>Every matching thread uses a writer of its own.</summary>
    ITradeWriter CreateWriter();

    /// <summary>Waits until the broker has confirmed everything that the writers have handed over.</summary>
    void WaitForDelivery(TimeSpan timeout);
}

/// <summary>Not thread-safe.</summary>
internal interface ITradeWriter
{
    /// <summary>Accepts a trade. It may be held back until <see cref="Flush" />.</summary>
    void Write(
        in TradeMessage trade,
        TradeRoute route,
        in DeliveryWatermarkTracker.OrderAckTicket ticket,
        Activity? activity);

    /// <summary>Hands over trades that were held back. Called whenever no further order is waiting.</summary>
    void Flush();
}

/// <summary>What all trades of an instrument have in common.</summary>
/// <param name="Key">Kafka message key, which keeps an instrument's trades in one partition.</param>
/// <param name="SymbolUtf8">The symbol as it is sent.</param>
internal sealed record TradeRoute(long Key, byte[] SymbolUtf8);
