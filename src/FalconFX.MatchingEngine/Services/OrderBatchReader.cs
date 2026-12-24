using FalconFX.Protos;
using Grpc.Core;

namespace FalconFX.MatchingEngine.Services;

/// <summary>Reads a stream of batches as if every order had arrived in a message of its own.</summary>
internal sealed class OrderBatchReader(IAsyncStreamReader<SubmitOrderBatch> batches)
    : IAsyncStreamReader<SubmitOrderRequest>
{
    private static readonly Task<bool> True = Task.FromResult(true);

    private SubmitOrderBatch? _batch;
    private int _next;

    public SubmitOrderRequest Current { get; private set; } = null!;

    /// <summary>Completes synchronously while the current batch has more orders.</summary>
    public Task<bool> MoveNext(CancellationToken cancellationToken)
        => TryTakeNext() ? True : ReadBatchAsync(cancellationToken);

    private bool TryTakeNext()
    {
        if (_batch is null || _next == _batch.Orders.Count) return false;

        Current = _batch.Orders[_next++];
        return true;
    }

    private async Task<bool> ReadBatchAsync(CancellationToken cancellationToken)
    {
        do
        {
            if (!await batches.MoveNext(cancellationToken).ConfigureAwait(false)) return false;

            _batch = batches.Current;
            _next = 0;
        } while (!TryTakeNext()); // a batch may be empty

        return true;
    }
}
