using Emporion.MatchingEngine.Models;
using Emporion.Protos;

namespace Emporion.MatchingEngine.Services;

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
    /// <summary>Every client stream uses a writer of its own.</summary>
    /// <param name="receiver">Gets the outcome of the writer's orders, also after the writer is disposed.</param>
    IOrderWriter CreateWriter(IOrderAckReceiver receiver);
}

/// <summary>Appends orders in the sequence in which they are given. Not thread-safe.</summary>
public interface IOrderWriter : IDisposable
{
    /// <summary>
    ///     Appends an order, which may be held back until <see cref="Flush" /> or
    ///     <see cref="IDisposable.Dispose" />. Unless this throws, the receiver gets exactly one
    ///     acknowledgement, even when the log or the engine fails.
    /// </summary>
    ValueTask AppendAsync(SubmitOrderRequest order, CancellationToken token);

    /// <summary>Sends orders that were held back. To be called before waiting for anything else.</summary>
    void Flush();
}
