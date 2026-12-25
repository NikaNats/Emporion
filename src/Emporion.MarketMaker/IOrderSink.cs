using Emporion.Protos;

namespace Emporion.MarketMaker;

/// <summary>Where the simulated participants send their orders.</summary>
internal interface IOrderSink
{
    /// <param name="order">Reused by the caller, so it must be read before this returns.</param>
    void Submit(SubmitOrderRequest order);
}
