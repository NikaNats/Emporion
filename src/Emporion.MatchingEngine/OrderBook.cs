using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Emporion.MatchingEngine.Models;

namespace Emporion.MatchingEngine;

public delegate void TradeCallback(Trade trade);

/// <summary>
///     Hears what an incoming order causes. As a struct it is compiled into the matching loop, which
///     saves a call through a delegate and two copies of every trade.
/// </summary>
internal interface IMatchHandler
{
    void OnTrade(in Trade trade);

    /// <summary>A resting order was cancelled because it belongs to the incoming order's account.</summary>
    void OnSelfTradeCancel(long orderId);
}

public enum OrderResult : byte
{
    Success = 0,
    Rejected_PriceOutOfRange = 1,
    Rejected_PoolExhausted = 2,
    Rejected_InvalidOrder = 3,
    Rejected_DuplicateOrderId = 4,
    PartiallyFilled_PoolExhausted = 5
}

/// <summary>All orders that rest at one price.</summary>
public readonly record struct BookLevel(long Price, long Quantity);

/// <summary>
///     Ultra-low latency, zero-allocation L2 Order Book implementation.
///     Uses intrusive doubly-linked list structures embedded in pre-allocated OrderPool arrays,
///     achieving O(1) order insertion, cancellation, and execution without GC pressure.
/// </summary>
public sealed class OrderBook
{
    public const int DefaultCompletedOrderWindow = 32_768;

    /// <summary>First and last order of a price (-1 = none) and the sum of their quantities.</summary>
    private struct PriceLevel
    {
        public int Head;
        public int Tail;
        public long Quantity;
    }

    // Price levels stored in dense arrays for O(1) indexing
    private readonly PriceLevel[] _asks;
    private readonly PriceLevel[] _bids;
    private readonly long _minPrice;

    // Pre-sized at construction: no dictionary growth allocations on the trading path. Holds the
    // pool index of every resting order.
    private readonly PrimitiveOrderMap _orderIndex;

    private readonly CompletedOrders _completed;

    /// <summary>ID, account, price and quantity (8 bytes each) and side (1 byte).</summary>
    private const int SnapshotNodeSize = 33;

    // First order of every populated level when the running or last capture began.
    private readonly List<int> _capturedBids = [];
    private readonly List<int> _capturedAsks = [];
    private long _capturedLastPrice;

    private readonly OrderPool _pool;
    private readonly int _priceLevels;

    // O(1) BBO tracking for ranges up to 262,144 levels; larger ranges keep the linear fallback.
    private readonly PriceLevelBitset? _askBits;
    private readonly PriceLevelBitset? _bidBits;
    private int _askLevelCount;
    private int _bestAskIndex;

    // O(1) Index Trackers for Best Bid and Best Ask
    private int _bestBidIndex;

    // Trackers for active non-empty price level counts
    private int _bidLevelCount;

    /// <summary>
    ///     Initializes an OrderBook supporting price levels from minPrice to maxPrice.
    ///     Default price range supports simulation ticks [90..110].
    /// </summary>
    public OrderBook(int poolSize = 100_000, int completedOrderWindow = DefaultCompletedOrderWindow)
        : this(90, 110, poolSize, completedOrderWindow)
    {
    }

    /// <param name="minPrice">Lowest accepted price.</param>
    /// <param name="maxPrice">Highest accepted price.</param>
    /// <param name="poolSize">Maximum number of resting orders.</param>
    /// <param name="completedOrderWindow">
    ///     How many finished orders are remembered at least (up to twice as many), so that a resent order is rejected as a duplicate
    ///     instead of trading a second time. 0 remembers none.
    /// </param>
    public OrderBook(long minPrice, long maxPrice, int poolSize = 100_000,
        int completedOrderWindow = DefaultCompletedOrderWindow)
    {
        if (minPrice >= maxPrice)
            throw new ArgumentOutOfRangeException(nameof(minPrice), "minPrice must be less than maxPrice.");

        // Guard against silent int32 truncation when the configured range exceeds int.MaxValue.
        long levels = checked(maxPrice - minPrice + 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(levels, int.MaxValue);

        _minPrice = minPrice;
        _priceLevels = (int)levels;

        _asks = new PriceLevel[_priceLevels];
        _bids = new PriceLevel[_priceLevels];
        _orderIndex = new PrimitiveOrderMap(poolSize);
        _completed = new CompletedOrders(completedOrderWindow);

        if (_priceLevels <= PriceLevelBitset.MaxPriceLevels)
        {
            _bidBits = new PriceLevelBitset(_priceLevels);
            _askBits = new PriceLevelBitset(_priceLevels);
        }

        _pool = new OrderPool(poolSize);
        Clear();
    }

    /// <summary>
    ///     Last price at which a trade executed (-1 when no trade has happened yet).
    ///     Kept inside the book so risk checks stay deterministic and allocation-free.
    /// </summary>
    public long LastTradedPrice { get; private set; } = -1;

    /// <summary>
    ///     Processes an incoming order against the order book.
    ///     Matches opposite orders or adds remaining quantity to book. Zero heap allocations.
    ///     <paramref name="timestampTicks" /> is supplied by the caller so the matching core never
    ///     reads the wall clock inside the hot loop (deterministic + faster).
    ///     <paramref name="onSelfTradeCancel" /> receives the ID of every resting order that is
    ///     cancelled because it belongs to the incoming order's account.
    /// </summary>
    public OrderResult ProcessOrder(Order incomingOrder, TradeCallback onTrade, long timestampTicks = 0,
        Action<long>? onSelfTradeCancel = null)
    {
        var handler = new DelegateHandler(onTrade, onSelfTradeCancel);
        return ProcessOrder(in incomingOrder, timestampTicks, ref handler);
    }

    private readonly struct DelegateHandler(TradeCallback onTrade, Action<long>? onSelfTradeCancel) : IMatchHandler
    {
        public void OnTrade(in Trade trade) => onTrade(trade);
        public void OnSelfTradeCancel(long orderId) => onSelfTradeCancel?.Invoke(orderId);
    }

    /// <inheritdoc cref="ProcessOrder(Order, TradeCallback, long, Action{long})" />
    internal OrderResult ProcessOrder<THandler>(in Order incomingOrder, long timestampTicks, ref THandler handler)
        where THandler : struct, IMatchHandler
    {
        var remaining = incomingOrder.RemainingQuantity;
        if (remaining <= 0 ||
            (incomingOrder.Side != OrderSide.Buy && incomingOrder.Side != OrderSide.Sell))
            return OrderResult.Rejected_InvalidOrder;

        var hash = PrimitiveOrderMap.Hash(incomingOrder.Id, incomingOrder.AccountId);
        if (IsKnown(hash, incomingOrder.Id, incomingOrder.AccountId))
            return OrderResult.Rejected_DuplicateOrderId;

        // Only Market bypasses limit-price checks. IOC respects the limit and simply
        // cancels its unfilled remainder instead of resting in the book.
        var isMarket = incomingOrder.ExecutionType == OrderExecutionType.Market;
        var priceOffset = isMarket ? 0 : incomingOrder.Price - _minPrice;

        // Single unsigned range check on the full 64-bit offset: narrowing first would let a
        // price such as minPrice + 2^32 alias back into the book.
        if ((ulong)priceOffset >= (ulong)_priceLevels)
            return OrderResult.Rejected_PriceOutOfRange;

        var priceIndex = (int)priceOffset;

        var isBuy = incomingOrder.Side == OrderSide.Buy;
        var oppositeBook = isBuy ? _asks : _bids;
        var scaledPrice = incomingOrder.Price;
        var matchedAny = false;

        while (remaining > 0 && (isBuy ? _askLevelCount : _bidLevelCount) > 0)
        {
            var bestIndex = isBuy ? _bestAskIndex : _bestBidIndex;
            if (bestIndex == -1) break;

            var bestPrice = bestIndex + _minPrice;

            var canMatch = isMarket || (isBuy
                ? bestPrice <= scaledPrice
                : bestPrice >= scaledPrice);

            if (!canMatch) break;

            // Direct Unsafe array lookup bypasses bounds checks on hot path
            ref var level = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(oppositeBook), bestIndex);
            var headIdx = level.Head;
            ref var makerOrder = ref _pool.Get(headIdx);
            var makerId = makerOrder.Id;
            var makerAccountId = makerOrder.AccountId;

            // Self-Trade Prevention: cancel the resting maker instead of matching it against
            // an order from the same account. AccountId == 0 means STP is disabled.
            if (makerAccountId != 0 && makerAccountId == incomingOrder.AccountId)
            {
                RemoveNode(oppositeBook, bestIndex, headIdx, !isBuy);
                _pool.Return(headIdx);
                Complete(makerId, makerAccountId);
                handler.OnSelfTradeCancel(makerId);
                continue;
            }

            var tradeQuantity = Math.Min(remaining, makerOrder.Quantity);

            // Trigger Trade Execution Callback
            LastTradedPrice = bestPrice;
            matchedAny = true;
            handler.OnTrade(new Trade(bestPrice, tradeQuantity, makerId, incomingOrder.Id, timestampTicks,
                makerAccountId, incomingOrder.AccountId));

            remaining -= tradeQuantity;
            _pool.Guard(headIdx);
            makerOrder.Quantity -= tradeQuantity;
            level.Quantity -= tradeQuantity;

            // If Maker Order fully filled -> Remove node from list and return index to pool
            if (makerOrder.Quantity == 0)
            {
                RemoveNode(oppositeBook, bestIndex, headIdx, !isBuy);
                _pool.Return(headIdx);
                Complete(makerId, makerAccountId);
            }
        }

        // Market and IOC orders never rest: any unfilled remainder is simply cancelled.
        if (remaining > 0 &&
            incomingOrder.ExecutionType == OrderExecutionType.Limit)
        {
            if (AddToBook(in incomingOrder, remaining, hash, priceIndex)) return OrderResult.Success;

            // Nothing happened to an order that could not even trade, so its ID stays usable.
            if (!matchedAny) return OrderResult.Rejected_PoolExhausted;

            _completed.Add(hash, incomingOrder.Id, incomingOrder.AccountId);
            return OrderResult.PartiallyFilled_PoolExhausted;
        }

        _completed.Add(hash, incomingOrder.Id, incomingOrder.AccountId);
        return OrderResult.Success;
    }

    /// <summary>
    ///     O(1) cancellation on behalf of <paramref name="accountId" />: succeeds only when that
    ///     account owns the resting order. A foreign order is reported exactly like a missing one,
    ///     so callers cannot probe for other accounts' order ids.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool CancelOrder(long orderId, long accountId = 0)
    {
        var hash = PrimitiveOrderMap.Hash(orderId, accountId);
        if (!_orderIndex.Remove(hash, orderId, accountId, out var nodeIdx)) return false;

        ref var node = ref _pool.Get(nodeIdx);
        var isBid = node.Side == (byte)OrderSide.Buy;
        RemoveNode(isBid ? _bids : _asks, node.PriceIndex, nodeIdx, isBid);
        _pool.Return(nodeIdx);
        _completed.Add(hash, orderId, accountId);
        return true;
    }

    /// <summary>The order rests in the book, or finished recently. IDs are unique per account.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool IsKnown(int hash, long orderId, long accountId)
        => _orderIndex.ContainsKey(hash, orderId, accountId) || _completed.Contains(hash, orderId, accountId);

    /// <summary>A resting order has left the book.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Complete(long orderId, long accountId)
    {
        var hash = PrimitiveOrderMap.Hash(orderId, accountId);
        _orderIndex.Remove(hash, orderId, accountId, out _);
        _completed.Add(hash, orderId, accountId);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool AddToBook(in Order order, long quantity, int hash, int priceIndex)
    {
        var isBuy = order.Side == OrderSide.Buy;
        var book = isBuy ? _bids : _asks;

        ref var level = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(book), priceIndex);

        var nodeIdx = _pool.Rent();
        if (nodeIdx == -1) return false;

        // Initialize node in struct pool (all fields populated)
        ref var node = ref _pool.Get(nodeIdx);
        node.Id = order.Id;
        node.AccountId = order.AccountId;
        node.Price = order.Price;
        node.Quantity = quantity;
        node.PriceIndex = priceIndex;
        node.Side = (byte)order.Side;
        node.Next = -1;
        node.Prev = -1;

        _orderIndex.Add(hash, order.Id, order.AccountId, nodeIdx);
        level.Quantity += quantity;

        if (level.Head == -1)
        {
            level.Head = level.Tail = nodeIdx;

            if (isBuy)
            {
                _bidBits?.Set(priceIndex);
                _bidLevelCount++;
                if (_bestBidIndex == -1 || priceIndex > _bestBidIndex)
                    _bestBidIndex = priceIndex; // Update highest bid
            }
            else
            {
                _askBits?.Set(priceIndex);
                _askLevelCount++;
                if (_bestAskIndex == -1 || priceIndex < _bestAskIndex)
                    _bestAskIndex = priceIndex; // Update lowest ask
            }
        }
        else
        {
            _pool.Guard(level.Tail);
            _pool.Get(level.Tail).Next = nodeIdx;
            node.Prev = level.Tail;
            level.Tail = nodeIdx;
        }

        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void RemoveNode(PriceLevel[] book, int priceIndex, int nodeIdx, bool isBid)
    {
        ref var level = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(book), priceIndex);
        ref var node = ref _pool.Get(nodeIdx);

        level.Quantity -= node.Quantity; // 0 after a complete fill
        var prev = node.Prev;
        var next = node.Next;

        if (prev != -1)
        {
            _pool.Guard(prev);
            _pool.Get(prev).Next = next;
        }
        else
        {
            level.Head = next;
        }

        if (next != -1) _pool.Get(next).Prev = prev;
        else level.Tail = prev;

        // If price level emptied, update trackers
        if (level.Head == -1)
        {
            if (isBid)
            {
                _bidBits?.Clear(priceIndex);
                _bidLevelCount--;
                if (priceIndex == _bestBidIndex)
                    UpdateBestBidIndex();
            }
            else
            {
                _askBits?.Clear(priceIndex);
                _askLevelCount--;
                if (priceIndex == _bestAskIndex)
                    UpdateBestAskIndex();
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void UpdateBestAskIndex()
    {
        if (_askBits is not null)
        {
            _bestAskIndex = _askBits.FindMin();
            return;
        }

        for (var i = _bestAskIndex + 1; i < _priceLevels; i++)
            if (Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_asks), i).Head != -1)
            {
                _bestAskIndex = i;
                return;
            }

        _bestAskIndex = -1;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void UpdateBestBidIndex()
    {
        if (_bidBits is not null)
        {
            _bestBidIndex = _bidBits.FindMax();
            return;
        }

        for (var i = _bestBidIndex - 1; i >= 0; i--)
            if (Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_bids), i).Head != -1)
            {
                _bestBidIndex = i;
                return;
            }

        _bestBidIndex = -1;
    }

    /// <summary>
    ///     Fixes the current state as the content of the next snapshot. The orders themselves are
    ///     copied by <see cref="ContinueCapture" />, between which the book can be used normally.
    /// </summary>
    internal void BeginCapture()
    {
        _capturedLastPrice = LastTradedPrice;
        CaptureHeads(_bids, _bidBits, _capturedBids);
        CaptureHeads(_asks, _askBits, _capturedAsks);
        _completed.Capture();
        _pool.BeginCopy();
    }

    /// <summary>Copies up to 64 orders per chunk; true when the capture is complete.</summary>
    internal bool ContinueCapture(int maxChunks) => _pool.ContinueCopy(maxChunks);

    /// <summary>
    ///     Writes a complete capture. Only reads the copy, so another thread may do this while orders
    ///     are matched, until the next <see cref="BeginCapture" />.
    /// </summary>
    internal void WriteCapture(BinaryWriter writer)
    {
        WriteCapturedOrders(writer);
        _completed.WriteCaptured(writer);
    }

    /// <summary>
    ///     Writes every resting order in FIFO (head -> tail) order so price/time priority is
    ///     preserved when the snapshot is restored.
    /// </summary>
    public void WriteSnapshot(BinaryWriter writer)
    {
        ArgumentNullException.ThrowIfNull(writer);

        BeginCapture();
        ContinueCapture(int.MaxValue);
        WriteCapturedOrders(writer);
    }

    private void CaptureHeads(PriceLevel[] book, PriceLevelBitset? bits, List<int> heads)
    {
        heads.Clear();
        // Only populated levels are visited: scanning every slot would stall the matching thread.
        for (var level = NextLevel(book, bits, 0); level != -1; level = NextLevel(book, bits, level + 1))
            heads.Add(book[level].Head);
    }

    private void WriteCapturedOrders(BinaryWriter writer)
    {
        writer.Write(_capturedLastPrice);
        WriteSide(_capturedBids, writer);
        WriteSide(_capturedAsks, writer);
    }

    private void WriteSide(List<int> heads, BinaryWriter writer)
    {
        var count = 0;
        foreach (var head in heads)
            for (var index = head; index != -1; index = _pool.GetCopied(index).Next)
                count++;
        writer.Write(count);

        const int nodesPerChunk = 128;
        Span<byte> chunk = stackalloc byte[SnapshotNodeSize * nodesPerChunk];
        var used = 0;

        foreach (var head in heads)
        for (var index = head; index != -1;)
        {
            ref readonly var node = ref _pool.GetCopied(index);
            var target = chunk.Slice(used, SnapshotNodeSize);
            BinaryPrimitives.WriteInt64LittleEndian(target, node.Id);
            BinaryPrimitives.WriteInt64LittleEndian(target[8..], node.AccountId);
            BinaryPrimitives.WriteInt64LittleEndian(target[16..], node.Price);
            BinaryPrimitives.WriteInt64LittleEndian(target[24..], node.Quantity);
            target[32] = node.Side;

            index = node.Next;
            used += SnapshotNodeSize;
            if (used < chunk.Length) continue;

            writer.Write(chunk);
            used = 0;
        }

        writer.Write(chunk[..used]);
    }

    private int NextLevel(PriceLevel[] book, PriceLevelBitset? bits, int from)
    {
        if (bits is not null) return bits.FindNext(from);

        for (var i = from; i < _priceLevels; i++)
            if (book[i].Head != -1)
                return i;

        return -1;
    }

    /// <summary>Writes the remembered finished orders, oldest first.</summary>
    public void WriteCompletedOrders(BinaryWriter writer)
    {
        ArgumentNullException.ThrowIfNull(writer);

        _completed.Capture();
        _completed.WriteCaptured(writer);
    }

    /// <summary>Call after <see cref="LoadSnapshot" />. A smaller window keeps the newest entries.</summary>
    public void LoadCompletedOrders(BinaryReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);

        var count = reader.ReadInt32();
        for (var i = 0; i < count; i++)
        {
            var orderId = reader.ReadInt64();
            var accountId = reader.ReadInt64();
            var hash = PrimitiveOrderMap.Hash(orderId, accountId);
            if (IsKnown(hash, orderId, accountId))
                throw new InvalidDataException($"Snapshot lists order {orderId} twice.");
            _completed.Add(hash, orderId, accountId);
        }
    }

    /// <summary>Restores a previously written snapshot into a cleared book.</summary>
    public void LoadSnapshot(BinaryReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);

        Clear();
        LastTradedPrice = reader.ReadInt64();
        ReadSide(reader);
        ReadSide(reader);
    }

    private void ReadSide(BinaryReader reader)
    {
        var count = reader.ReadInt32();
        for (var i = 0; i < count; i++)
        {
            var id = reader.ReadInt64();
            var accountId = reader.ReadInt64();
            var price = reader.ReadInt64();
            var quantity = reader.ReadInt64();
            var side = (OrderSide)reader.ReadByte();
            var priceOffset = price - _minPrice;
            var hash = PrimitiveOrderMap.Hash(id, accountId);

            // A partial restore would silently drop resting orders, so any bad entry fails the load.
            if ((ulong)priceOffset >= (ulong)_priceLevels || quantity <= 0 ||
                side is not (OrderSide.Buy or OrderSide.Sell) || _orderIndex.ContainsKey(hash, id, accountId) ||
                !AddToBook(new Order(id, side, price, quantity, accountId), quantity, hash, (int)priceOffset))
                throw new InvalidDataException(
                    $"Snapshot order {id} cannot be restored (price {price}, quantity {quantity}).");
        }
    }

    public void Clear()
    {
        _pool.Reset();
        _orderIndex.Clear();
        _completed.Clear();
        _bidBits?.Reset();
        _askBits?.Reset();
        Array.Fill(_bids, new PriceLevel { Head = -1, Tail = -1 });
        Array.Fill(_asks, new PriceLevel { Head = -1, Tail = -1 });
        _bidLevelCount = 0;
        _askLevelCount = 0;
        _bestAskIndex = -1;
        _bestBidIndex = -1;
        LastTradedPrice = -1;
    }

    /// <summary>Returns active price level depths for Bids and Asks.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public (int BidCount, int AskCount) GetDepths()
    {
        return (_bidLevelCount, _askLevelCount);
    }

    /// <summary>Copies the best prices of one side, best first, and returns how many there are.</summary>
    public int CopyDepth(OrderSide side, Span<BookLevel> target)
    {
        var isBid = side == OrderSide.Buy;
        var book = isBid ? _bids : _asks;
        var bits = isBid ? _bidBits : _askBits;
        var index = isBid ? _bestBidIndex : _bestAskIndex;
        var count = 0;
        while (index != -1 && count < target.Length)
        {
            target[count++] = new BookLevel(index + _minPrice, book[index].Quantity);
            index = isBid ? PreviousLevel(book, bits, index - 1) : NextLevel(book, bits, index + 1);
        }

        return count;
    }

    private static int PreviousLevel(PriceLevel[] book, PriceLevelBitset? bits, int from)
    {
        if (bits is not null) return bits.FindPrevious(from);

        for (var i = from; i >= 0; i--)
            if (book[i].Head != -1)
                return i;

        return -1;
    }

    /// <summary>Returns the best Bid price currently in the order book (-1 if empty).</summary>
    public long GetBestBidPrice()
    {
        return _bestBidIndex == -1 ? -1 : _bestBidIndex + _minPrice;
    }

    /// <summary>Returns the best Ask price currently in the order book (-1 if empty).</summary>
    public long GetBestAskPrice()
    {
        return _bestAskIndex == -1 ? -1 : _bestAskIndex + _minPrice;
    }
}
