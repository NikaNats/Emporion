using System.Security.Claims;
using System.Threading.Channels;
using FalconFX.MatchingEngine.Models;
using FalconFX.Protos;
using Microsoft.AspNetCore.Http;
using Grpc.Core;

namespace FalconFX.MatchingEngine.Services;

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
        /// <summary>Acks sent per release; releasing costs a lock, so it is not done for each of them.</summary>
        private const int ReleaseBatch = 64;

        private const int MaxAcksPerMessage = 256;

        private static readonly WriteOptions MoreFollows = new(WriteFlags.BufferHint);
        private static readonly WriteOptions FlushNow = new();

        private readonly Channel<OrderAck> _acks = Channel.CreateBounded<OrderAck>(
            new BoundedChannelOptions(MaxInFlightPerStream) { SingleWriter = false, SingleReader = true });

        // A permit is held from the moment an order is read until its ack is on the wire, so the
        // ack channel can never overflow (no lost acks) and a client that stops reading throttles
        // only itself. The matching thread only ever does a non-blocking TryWrite.
        private readonly SemaphoreSlim _inFlight = new(MaxInFlightPerStream, MaxInFlightPerStream);
        private readonly CancellationTokenSource _cancellation;

        // Open input plus every order without an ack; the channel completes at zero.
        private long _pending = 1;

        public OrderStream(CancellationToken callToken)
        {
            _cancellation = CancellationTokenSource.CreateLinkedTokenSource(callToken);
            Token = _cancellation.Token;
        }

        public CancellationToken Token { get; }

        public Task ReserveAsync() => _inFlight.WaitAsync(Token);

        public void Expect() => Interlocked.Increment(ref _pending);

        public void Reply(in OrderAck ack) => _acks.Writer.TryWrite(ack);

        public void OnAck(in OrderAck ack)
        {
            Reply(in ack);
            Settle();
        }

        public void Settle()
        {
            if (Interlocked.Decrement(ref _pending) == 0) _acks.Writer.TryComplete();
        }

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
            var reader = _acks.Reader;
            try
            {
                while (await reader.WaitToReadAsync(Token).ConfigureAwait(false))
                {
                    message.Acks.Clear();
                    while (message.Acks.Count < MaxAcksPerMessage && reader.TryRead(out var ack))
                    {
                        if (message.Acks.Count == pool.Count) pool.Add(new OrderExecutionAck());
                        var item = pool[message.Acks.Count];
                        Fill(item, in ack);
                        message.Acks.Add(item);
                    }

                    await response.WriteAsync(message, Token).ConfigureAwait(false);
                    _inFlight.Release(message.Acks.Count);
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
            var reader = _acks.Reader;
            var sent = 0;
            try
            {
                while (await reader.WaitToReadAsync(Token).ConfigureAwait(false))
                while (reader.TryRead(out var ack))
                {
                    Fill(message, in ack);

                    // One flush per burst instead of one per ack.
                    var moreFollows = reader.TryPeek(out _);
                    response.WriteOptions = moreFollows ? MoreFollows : FlushNow;
                    await response.WriteAsync(message, Token).ConfigureAwait(false);

                    if (++sent < ReleaseBatch && moreFollows) continue;
                    _inFlight.Release(sent);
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
            _cancellation.Dispose();
            _inFlight.Dispose();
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

                var slot = stream.ReserveAsync();
                if (!slot.IsCompleted) orders.Flush();
                await slot.ConfigureAwait(false);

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
                    stream.Settle();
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
            stream.Settle(); // input is closed; the writer ends after the last pending ack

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
