namespace Emporion.Protos;

/// <summary>
///     Derives a trade ID from the position of the order that caused it, so replaying the order log
///     after a crash produces the same IDs and consumers can drop the repeats.
/// </summary>
public static class TradeIdentity
{
    private const int OffsetBits = 41;
    private const int FillBits = 14;

    // One message can hold many orders that each trade with many others. The rare trades whose number
    // does not fit get a negative ID with more room for it, and less for the offset.
    private const int WideOffsetBits = 34;
    private const int WideFillBits = 21;

    public const int MaxPartitions = 1 << 8;
    public const long MaxOffset = (1L << OffsetBits) - 1; // 2.2 trillion messages per partition
    public const long MaxWideOffset = (1L << WideOffsetBits) - 1; // 17 billion messages per partition
    public const int MaxFillsPerOrder = 1 << FillBits;
    public const int MaxFillsPerMessage = MaxFillsPerOrder * OrderLogEntry.MaxOrders;

    /// <param name="partition">Partition of the orders topic.</param>
    /// <param name="offset">Offset of the message with the incoming order.</param>
    /// <param name="fill">Zero-based number of the trade among all that the message causes.</param>
    public static long Create(int partition, long offset, int fill)
    {
        var isWide = fill >= MaxFillsPerOrder;

        // Wrapping into another trade's ID would silently lose a trade downstream.
        if ((uint)partition >= MaxPartitions || (uint)fill >= MaxFillsPerMessage ||
            offset < 0 || offset > (isWide ? MaxWideOffset : MaxOffset))
            throw new InvalidOperationException(
                $"Trade {fill} of message {partition}@{offset} does not fit into a trade ID.");

        return isWide
            ? long.MinValue | ((long)partition << (WideOffsetBits + WideFillBits)) | (offset << WideFillBits) | (uint)fill
            : ((long)partition << (OffsetBits + FillBits)) | (offset << FillBits) | (uint)fill;
    }
}
