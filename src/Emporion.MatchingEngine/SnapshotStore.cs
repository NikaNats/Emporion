using System.Security.Cryptography;
using System.Text;
using Confluent.Kafka;

namespace Emporion.MatchingEngine;

/// <summary>
///     On-disk snapshot format and atomic persistence:
///     <c>magic | version | sourceId | offsets | books | SHA-256</c>.
///     The hash detects corruption, not tampering: protect the directory with file permissions.
/// </summary>
internal sealed class SnapshotStore(string directory) : IDisposable
{
    private FileStream? _lock;

    private const string FileName = "orderbook.snapshot.bin";
    private const uint Magic = 0x50534646; // "FFSP"
    private const int Version = 3;
    private const int VersionWithoutCompletedOrders = 2;
    private const int HashLength = 32;
    private const int WriteBufferSize = 256 * 1024;

    public string Path { get; } = System.IO.Path.Combine(directory, FileName);

    /// <summary>
    ///     Claims the directory for this process. Two engines writing the same snapshot file would
    ///     overwrite each other's state. The operating system drops the claim when the process dies.
    /// </summary>
    public void Acquire()
    {
        Directory.CreateDirectory(directory);
        var lockPath = System.IO.Path.Combine(directory, "engine.lock");
        try
        {
            _lock = new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException ex)
        {
            throw new InvalidOperationException(
                $"Another matching engine is using '{directory}' (lock file '{lockPath}'). " +
                "Stop it, or give this one its own Engine:SnapshotDirectory.", ex);
        }
    }

    public void Dispose() => _lock?.Dispose();

    /// <summary>
    ///     Writes the captured books, hashes, fsyncs and atomically renames. Only reads the captures,
    ///     so it runs while the matching thread continues.
    /// </summary>
    public void Persist(
        string sourceId,
        IReadOnlyDictionary<TopicPartition, long> offsets,
        IReadOnlyCollection<KeyValuePair<string, OrderBook>> books)
    {
        var temporary = Path + ".tmp";
        try
        {
            using (var file = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None, 0))
            using (var hash = SHA256.Create())
            {
                using (var hashing = new CryptoStream(file, hash, CryptoStreamMode.Write, leaveOpen: true))
                using (var buffered = new BufferedStream(hashing, WriteBufferSize))
                using (var writer = new BinaryWriter(buffered, Encoding.UTF8))
                    Write(writer, sourceId, offsets, books);

                file.Write(hash.Hash!);
                file.Flush(flushToDisk: true);
            }

            File.Move(temporary, Path, overwrite: true);
        }
        finally
        {
            try
            {
                if (File.Exists(temporary)) File.Delete(temporary);
            }
            catch (IOException)
            {
                // Best-effort cleanup
            }
        }
    }

    private static void Write(
        BinaryWriter writer,
        string sourceId,
        IReadOnlyDictionary<TopicPartition, long> offsets,
        IReadOnlyCollection<KeyValuePair<string, OrderBook>> books)
    {
        writer.Write(Magic);
        writer.Write(Version);
        writer.Write(sourceId);

        writer.Write(offsets.Count);
        foreach (var (partition, offset) in offsets)
        {
            writer.Write(partition.Topic);
            writer.Write(partition.Partition);
            writer.Write(offset);
        }

        writer.Write(books.Count);
        foreach (var (symbol, book) in books)
        {
            writer.Write(symbol);
            book.WriteCapture(writer);
        }
    }

    /// <summary>
    ///     Verifies integrity and restores the books. Returns false when there is no snapshot;
    ///     throws when one exists but cannot be restored completely.
    /// </summary>
    public bool TryLoad(
        Func<string, OrderBook?> bookFor,
        out string sourceId,
        out Dictionary<TopicPartition, long> offsets)
    {
        sourceId = "";
        offsets = new Dictionary<TopicPartition, long>();
        if (!File.Exists(Path)) return false;

        var bytes = File.ReadAllBytes(Path);
        if (bytes.Length < HashLength)
            throw new InvalidDataException("Snapshot file is truncated.");

        var payloadLength = bytes.Length - HashLength;
        Span<byte> actualHash = stackalloc byte[HashLength];
        SHA256.HashData(bytes.AsSpan(0, payloadLength), actualHash);
        if (!CryptographicOperations.FixedTimeEquals(actualHash, bytes.AsSpan(payloadLength)))
            throw new InvalidDataException("Snapshot SHA-256 integrity check failed.");

        using var stream = new MemoryStream(bytes, 0, payloadLength, writable: false);
        using var reader = new BinaryReader(stream, Encoding.UTF8);

        // Version 1 files have no header and start with the (small) offset count. They are still
        // read so that upgrading the engine does not drop resting orders.
        var hasCompletedOrders = false;
        var offsetCount = reader.ReadInt32();
        if (unchecked((uint)offsetCount) == Magic)
        {
            var version = reader.ReadInt32();
            hasCompletedOrders = version == Version;
            if (!hasCompletedOrders && version != VersionWithoutCompletedOrders)
                throw new InvalidDataException("Snapshot format is not supported by this version.");

            sourceId = reader.ReadString();
            offsetCount = reader.ReadInt32();
        }

        for (var i = 0; i < offsetCount; i++)
        {
            var topic = reader.ReadString();
            var partition = reader.ReadInt32();
            var offset = reader.ReadInt64();
            offsets[new TopicPartition(topic, partition)] = offset;
        }

        var bookCount = reader.ReadInt32();
        for (var i = 0; i < bookCount; i++)
        {
            var symbol = reader.ReadString();
            var book = bookFor(symbol)
                       ?? throw new InvalidDataException($"Snapshot contains unknown symbol '{symbol}'.");
            book.LoadSnapshot(reader);
            if (hasCompletedOrders) book.LoadCompletedOrders(reader);
        }

        return true;
    }

    /// <summary>Moves a rejected snapshot aside so it is kept for investigation but never reloaded.</summary>
    public void Quarantine()
    {
        if (File.Exists(Path)) File.Move(Path, Path + ".stale", overwrite: true);
    }
}
