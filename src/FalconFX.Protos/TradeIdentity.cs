namespace FalconFX.Protos;

/// <summary>
///     Derives a trade ID from the position of the order that caused it, so replaying the order log
///     after a crash produces the same IDs and consumers can drop the repeats.
/// </summary>
public static class TradeIdentity
{
    private const int OffsetBits = 41;
    private const int FillBits = 14;

    public const int MaxPartitions = 1 << 8;
    public const long MaxOffset = (1L << OffsetBits) - 1; // 2.2 trillion orders per partition
    public const int MaxFillsPerOrder = 1 << FillBits;

    /// <param name="partition">Partition of the orders topic.</param>
    /// <param name="offset">Offset of the incoming order.</param>
    /// <param name="fill">Zero-based number of the trade within that order.</param>
    public static long Create(int partition, long offset, int fill)
    {
        // Wrapping into another trade's ID would silently lose a trade downstream.
        if ((uint)partition >= MaxPartitions || (ulong)offset > MaxOffset || (uint)fill >= MaxFillsPerOrder)
            throw new InvalidOperationException(
                $"Trade {fill} of order {partition}@{offset} does not fit into a trade ID.");

        return ((long)partition << (OffsetBits + FillBits)) | (offset << FillBits) | (uint)fill;
    }
}
