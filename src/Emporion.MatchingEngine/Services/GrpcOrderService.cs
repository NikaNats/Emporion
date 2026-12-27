using System.Security.Claims;
using Emporion.MatchingEngine.Models;
using Emporion.Protos;
using Emporion.ServiceDefaults;
using Microsoft.AspNetCore.Http;
using Grpc.Core;

namespace Emporion.MatchingEngine.Services;

/// <summary>
///     Accepts order streams. Orders are appended to the order log and acknowledged once the engine
///     has executed them from there, so "accepted" also means "survives a crash".
/// </summary>
public sealed class GrpcOrderService(
    IOrderLog orderLog,
    ILogger<GrpcOrderService> logger,
    OrderRateLimiter? rateLimiter = null) : OrderService.OrderServiceBase
{
    private const int MaxInFlightPerStream = 16_384;

    /// <summary>Everything one call shares between its reader, its writer and the matching thread.</summary>
    private sealed class OrderStream : IOrderAckReceiver, IDisposable
    {
        /// <summary>Acks sent per release; releasing may wake the reader, so it is not done for each of them.</summary>
        private const int ReleaseBatch = 64;

        private const int MaxAcksPerMessage = 256;

        private static readonly WriteOptions MoreFollows = new(WriteFlags.BufferHint);
        private static readonly WriteOptions FlushNow = new();

        // A permit is held from the moment an order is read until its ack is on the wire, so the queue
        // is bounded without losing acks, and a client that stops reading throttles only itself.
        private readonly AckQueue _acks = new();
        private readonly AsyncSignal _permitsReturned = new();
        private readonly CancellationTokenSource _cancellation;
        private readonly CancellationTokenRegistration _wakeOnCancel;

        private int _permits = MaxInFlightPerStream; // used by the reader only
        private int _returnedPermits;
        private long _expectedAcks; // used by the reader only

        public OrderStream(CancellationToken callToken)
        {
            _cancellation = CancellationTokenSource.CreateLinkedTokenSource(callToken);
            Token = _cancellation.Token;
            _wakeOnCancel = Token.UnsafeRegister(static state =>
            {
                var stream = (OrderStream)state!;
                stream._acks.Wake();
                stream._permitsReturned.Set();
            }, this);
        }

        public CancellationToken Token { get; }

        /// <summary>Takes the permit for one order. False means that <see cref="WaitForPermitsAsync" /> comes first.</summary>
        public bool TryReserve()
        {
            if (_permits == 0) _permits = Interlocked.Exchange(ref _returnedPermits, 0);
            if (_permits == 0) return false;

            _permits--;
            return true;
        }

        public async ValueTask WaitForPermitsAsync()
        {
            await _permitsReturned.WaitAsync().ConfigureAwait(false);
            Token.ThrowIfCancellationRequested();
        }

        private void ReturnPermits(int count)
        {
            Interlocked.Add(ref _returnedPermits, count);
            _permitsReturned.Set();
        }

        /// <summary>An ack will follow through <see cref="OnAck" />.</summary>
        public void Expect() => _expectedAcks++;

        public void DoNotExpect() => _expectedAcks--;

        public void Reply(in OrderAck ack)
        {
            Expect();
            OnAck(in ack);
        }

        public void OnAck(in OrderAck ack) => _acks.Add(in ack);

        /// <summary>No more orders follow. The writer ends after the last ack that is still expected.</summary>
        public void Complete() => _acks.Complete(_expectedAcks);

        private static void Fill(OrderExecutionAck message, in OrderAck ack)
        {
            message.OrderId = ack.OrderId;
            message.Accepted = ack.Accepted;
            message.RejectReason = ack.RejectReason;
            message.Message = ack.Message;
            message.FilledQuantity = ack.FilledQuantity;
            message.RestingQuantity = ack.RestingQuantity;
            message.SelfTradeCancelledOrderIds.Clear();
            if (ack.SelfTradeCancelledOrderIds is { } cancelled)
                message.SelfTradeCancelledOrderIds.AddRange(cancelled);
        }

        public async Task WriteAcksAsync(IServerStreamWriter<OrderExecutionAckBatch> response)
        {
            // Reuse is safe: gRPC serializes the message before WriteAsync completes.
            var message = new OrderExecutionAckBatch();
            var pool = new List<OrderExecutionAck>();
            try
            {
                while (await _acks.TakeAsync(Token).ConfigureAwait(false) is { Count: > 0 } acks)
                    for (var next = 0; next < acks.Count;)
                    {
                        message.Acks.Clear();
                        for (; next < acks.Count && message.Acks.Count < MaxAcksPerMessage; next++)
                        {
                            if (message.Acks.Count == pool.Count) pool.Add(new OrderExecutionAck());
                            var item = pool[message.Acks.Count];
                            Fill(item, in acks.Array![next]);
                            message.Acks.Add(item);
                        }

                        await response.WriteAsync(message, Token).ConfigureAwait(false);
                        ReturnPermits(message.Acks.Count);
                    }
            }
            catch
            {
                await StopReadingAsync().ConfigureAwait(false);
                throw;
            }
        }

        /// <summary>
        ///     Acks can no longer be delivered: stop reading orders too, otherwise the reader would wait
        ///     for a permit forever.
        /// </summary>
        private Task StopReadingAsync() => _cancellation.CancelAsync();

        public async Task WriteAcksAsync(IServerStreamWriter<OrderExecutionAck> response)
        {
            // Reuse is safe: gRPC serializes the message before WriteAsync completes.
            var message = new OrderExecutionAck();
            var sent = 0;
            try
            {
                while (await _acks.TakeAsync(Token).ConfigureAwait(false) is { Count: > 0 } acks)
                    for (var i = 0; i < acks.Count; i++)
                    {
                        Fill(message, in acks.Array![i]);

                        // One flush per burst instead of one per ack.
                        var moreFollows = i + 1 < acks.Count || !_acks.IsEmpty;
                        response.WriteOptions = moreFollows ? MoreFollows : FlushNow;
                        await response.WriteAsync(message, Token).ConfigureAwait(false);

                        if (++sent < ReleaseBatch && moreFollows) continue;
                        ReturnPermits(sent);
                        sent = 0;
                    }
            }
            catch
            {
                await StopReadingAsync().ConfigureAwait(false);
                throw;
            }
        }

        public void Dispose()
        {
            _wakeOnCancel.Dispose();
            _cancellation.Dispose();
        }
    }

    public override Task StreamOrders(
        IAsyncStreamReader<SubmitOrderRequest> requestStream,
        IServerStreamWriter<OrderExecutionAck> responseStream,
        ServerCallContext context)
        => RunAsync(requestStream, stream => stream.WriteAcksAsync(responseStream), context);

    public override Task StreamOrderBatches(
        IAsyncStreamReader<SubmitOrderBatch> requestStream,
        IServerStreamWriter<OrderExecutionAckBatch> responseStream,
        ServerCallContext context)
        => RunAsync(new OrderBatchReader(requestStream), stream => stream.WriteAcksAsync(responseStream), context);

    private async Task RunAsync(
        IAsyncStreamReader<SubmitOrderRequest> requestStream,
        Func<OrderStream, Task> writeAcks,
        ServerCallContext context)
    {
        var httpContext = TryGetHttpContext(context);
        var authenticatedAccountId = ResolveAuthenticatedAccountId(httpContext);
        var clientKey = authenticatedAccountId is { } id
            ? $"account:{id}"
            : $"address:{httpContext?.Connection.RemoteIpAddress}";

        using var stream = new OrderStream(context.CancellationToken);
        using var orders = orderLog.CreateWriter(stream);
        var writerTask = writeAcks(stream);

        try
        {
            // Orders that already arrived are appended together. Before every wait they are flushed, so
            // none is held back for others that may never come.
            while (true)
            {
                var next = requestStream.MoveNext(stream.Token);
                if (!next.IsCompleted) orders.Flush();
                if (!await next.ConfigureAwait(false)) break;

                var request = requestStream.Current;

                // Prevent IDOR / STP spoofing: the authenticated principal owns the AccountId.
                if (authenticatedAccountId is { } authId)
                {
                    if (request.AccountId != 0 && request.AccountId != authId)
                        throw new RpcException(new Status(
                            StatusCode.PermissionDenied,
                            "Order AccountId does not match authenticated principal."));

                    request.AccountId = authId;
                }

                if (rateLimiter is not null)
                {
                    var permission = rateLimiter.AcquireAsync(clientKey, stream.Token);
                    if (!permission.IsCompleted) orders.Flush();
                    if (!await permission.ConfigureAwait(false))
                        throw new RpcException(new Status(
                            StatusCode.ResourceExhausted, "Order rate limit exceeded."));
                }

                while (!stream.TryReserve())
                {
                    orders.Flush();
                    await stream.WaitForPermitsAsync().ConfigureAwait(false);
                }

                // Checked before the order is written, so garbage never reaches the log.
                if (Validate(request) is { } error)
                {
                    stream.Reply(new OrderAck(request.Id, false, (int)OrderResult.Rejected_InvalidOrder, error));
                    continue;
                }

                stream.Expect();
                try
                {
                    await orders.AppendAsync(request, stream.Token).ConfigureAwait(false);
                }
                catch
                {
                    stream.DoNotExpect();
                    throw;
                }
            }
        }
        catch (RpcException)
        {
            throw;
        }
        catch (IOException)
        {
            logger.LogInformation("Client disconnected stream.");
        }
        catch (OperationCanceledException) when (
            stream.Token.IsCancellationRequested ||
            context.CancellationToken.IsCancellationRequested) // the linked stream token follows a moment later
        {
            // Client went away, or the writer failed (surfaced below).
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Unexpected error in order stream");
            throw new RpcException(new Status(StatusCode.Internal, "Order stream failed."));
        }
        finally
        {
            orders.Flush();
            stream.Complete();

            try
            {
                await writerTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stream.Token.IsCancellationRequested)
            {
            }
            catch (IOException)
            {
                logger.LogInformation("Client disconnected stream.");
            }
        }
    }

    private static string? Validate(SubmitOrderRequest request)
    {
        if (OrderRequestValidator.Validate(request.Action, request.Side, request.OrderType, request.Symbol)
            is { } error)
            return error;

        // The symbol selects the partition. A cancel in another partition than its order could be
        // executed before that order.
        if (string.IsNullOrWhiteSpace(request.Symbol)) return "Symbol is required";
        return InstrumentCatalog.Contains(request.Symbol) ? null : $"Unknown symbol '{request.Symbol}'";
    }

    private static HttpContext? TryGetHttpContext(ServerCallContext context)
    {
        try
        {
            return context.GetHttpContext();
        }
        catch (InvalidOperationException)
        {
            // Non-ASP.NET hosts (unit tests / direct gRPC) have no principal to bind to.
            return null;
        }
    }

    private static long? ResolveAuthenticatedAccountId(HttpContext? httpContext)
    {
        var user = httpContext?.User;
        if (user?.Identity?.IsAuthenticated != true)
            return null;

        var claim = user.FindFirstValue("account_id") ?? user.FindFirstValue(ClaimTypes.NameIdentifier);
        if (!long.TryParse(claim, out var accountId) || accountId <= 0)
            throw new RpcException(new Status(
                StatusCode.PermissionDenied,
                "Authenticated token is missing a valid numeric 'account_id' claim."));

        return accountId;
    }
}
