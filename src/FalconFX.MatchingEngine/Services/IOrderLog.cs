using FalconFX.MatchingEngine.Models;
using FalconFX.Protos;

namespace FalconFX.MatchingEngine.Services;

/// <summary>Receives the outcome of an order that was appended to the log.</summary>
public interface IOrderAckReceiver
{
    /// <summary>Called once per order from the matching or the Kafka thread, so it must not block.</summary>
    void OnAck(in OrderAck ack);
}

/// <summary>
///     The durable sequence of orders that the engine executes. An order is acknowledged only after
///     it was read back from the log, so an acknowledged order survives a crash of the engine.
/// </summary>
public interface IOrderLog
{
    /// <summary>
    ///     Appends an order. Unless this throws, <paramref name="receiver" /> gets exactly one
    ///     acknowledgement, even when the log or the engine fails.
    /// </summary>
    ValueTask AppendAsync(SubmitOrderRequest order, IOrderAckReceiver receiver, CancellationToken token);
}
