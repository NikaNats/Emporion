using System.Reflection;
using System.Runtime.InteropServices;
using Confluent.Kafka;

namespace Emporion.ServiceDefaults;

/// <summary>
///     The part of librdkafka's public C API that the hot paths call directly, because the managed
///     client allocates objects for every message it reads or writes. The library itself is the copy
///     that Confluent.Kafka ships and has already loaded.
/// </summary>
internal static unsafe partial class Librdkafka
{
    private const string Library = "librdkafka";

    public const int ProducerType = 0; // RD_KAFKA_PRODUCER
    public const int UnassignedPartition = -1; // RD_KAFKA_PARTITION_UA
    public const int ConfigOk = 0; // RD_KAFKA_CONF_OK

    [Flags]
    public enum MessageFlags
    {
        Copy = 0x2,

        /// <summary>Wait for space in the send queue. Needs another thread that serves delivery reports.</summary>
        Block = 0x4
    }

    [Flags]
    public enum EventType
    {
        None = 0,
        DeliveryReport = 0x1,
        Log = 0x4,
        Error = 0x8
    }

    /// <summary>rd_kafka_message_t</summary>
    [StructLayout(LayoutKind.Sequential)]
    public struct Message
    {
        public ErrorCode Error;
        public nint Topic;
        public int Partition;
        public byte* Payload;
        public nuint PayloadLength;
        public byte* Key;
        public nuint KeyLength;
        public long Offset;
        public nint Opaque;
    }

    static Librdkafka() => NativeLibrary.SetDllImportResolver(typeof(Librdkafka).Assembly, Resolve);

    /// <summary>
    ///     The package holds several builds of the library, and the client picks the one that fits the
    ///     Linux distribution. A second copy must not be loaded next to it, so its choice is reused.
    /// </summary>
    private static nint Resolve(string name, Assembly assembly, DllImportSearchPath? searchPath)
    {
        if (name != Library) return 0;

        _ = Confluent.Kafka.Library.Version; // makes the client load its library
        var client = typeof(Handle).Assembly;
        var loaded = (client.GetType("Confluent.Kafka.Impl.Librdkafka")
                ?.GetField("_version", BindingFlags.Static | BindingFlags.NonPublic)
                ?.GetValue(null) as Delegate)
            ?.Method.GetCustomAttribute<DllImportAttribute>()?.Value;

        return NativeLibrary.Load(
            loaded ?? throw new NotSupportedException(
                "This version of Confluent.Kafka does not reveal which librdkafka it has loaded."),
            client, null);
    }

    // Consumer

    [LibraryImport(Library, EntryPoint = "rd_kafka_consumer_poll")]
    public static partial Message* ConsumerPoll(nint client, int timeoutMs);

    [LibraryImport(Library, EntryPoint = "rd_kafka_queue_get_consumer")]
    public static partial nint GetConsumerQueue(nint client);

    /// <summary>Waits until <paramref name="size" /> messages have arrived or the time is over.</summary>
    [LibraryImport(Library, EntryPoint = "rd_kafka_consume_batch_queue")]
    public static partial nint ConsumeBatch(nint queue, int timeoutMs, Message** messages, nuint size);

    [LibraryImport(Library, EntryPoint = "rd_kafka_message_destroy")]
    public static partial void DestroyMessage(Message* message);

    [LibraryImport(Library, EntryPoint = "rd_kafka_message_headers")]
    public static partial ErrorCode GetHeaders(Message* message, out nint headers);

    [LibraryImport(Library, EntryPoint = "rd_kafka_header_get_all")]
    public static partial ErrorCode GetHeader(
        nint headers, nuint index, out nint name, out byte* value, out nuint size);

    // Producer

    public const int MessageNotPersisted = 0; // RD_KAFKA_MSG_STATUS_NOT_PERSISTED

    [LibraryImport(Library, EntryPoint = "rd_kafka_message_status")]
    public static partial int GetStatus(Message* message);

    [LibraryImport(Library, EntryPoint = "rd_kafka_conf_new")]
    public static partial nint NewConfig();

    [LibraryImport(Library, EntryPoint = "rd_kafka_conf_destroy")]
    public static partial void DestroyConfig(nint config);

    [LibraryImport(Library, EntryPoint = "rd_kafka_conf_set", StringMarshalling = StringMarshalling.Utf8)]
    public static partial int SetConfig(nint config, string name, string value, byte* error, nuint errorSize);

    [LibraryImport(Library, EntryPoint = "rd_kafka_conf_set_events")]
    public static partial void EnableEvents(nint config, EventType events);

    /// <summary>Owns <paramref name="config" /> if it succeeds.</summary>
    [LibraryImport(Library, EntryPoint = "rd_kafka_new")]
    public static partial nint NewClient(int type, nint config, byte* error, nuint errorSize);

    [LibraryImport(Library, EntryPoint = "rd_kafka_destroy")]
    public static partial void DestroyClient(nint client);

    [LibraryImport(Library, EntryPoint = "rd_kafka_topic_new", StringMarshalling = StringMarshalling.Utf8)]
    public static partial nint NewTopic(nint client, string name, nint config);

    [LibraryImport(Library, EntryPoint = "rd_kafka_topic_destroy")]
    public static partial void DestroyTopic(nint topic);

    /// <summary>Returns how many messages were accepted; the others have their error set.</summary>
    [LibraryImport(Library, EntryPoint = "rd_kafka_produce_batch")]
    public static partial int ProduceBatch(
        nint topic, int partition, MessageFlags flags, Message* messages, int count);

    /// <summary>Returns null, or an error to be destroyed.</summary>
    [LibraryImport(Library, EntryPoint = "rd_kafka_produceva")]
    public static partial nint Produce(nint client, ProduceArgument* arguments, nuint count);

    [LibraryImport(Library, EntryPoint = "rd_kafka_error_code")]
    public static partial ErrorCode GetErrorCode(nint error);

    [LibraryImport(Library, EntryPoint = "rd_kafka_error_destroy")]
    public static partial void DestroyError(nint error);

    [LibraryImport(Library, EntryPoint = "rd_kafka_flush")]
    public static partial ErrorCode Flush(nint client, int timeoutMs);

    // Queues and events

    [LibraryImport(Library, EntryPoint = "rd_kafka_queue_get_main")]
    public static partial nint GetMainQueue(nint client);

    [LibraryImport(Library, EntryPoint = "rd_kafka_set_log_queue")]
    public static partial ErrorCode SetLogQueue(nint client, nint queue);

    [LibraryImport(Library, EntryPoint = "rd_kafka_queue_destroy")]
    public static partial void DestroyQueue(nint queue);

    [LibraryImport(Library, EntryPoint = "rd_kafka_queue_poll")]
    public static partial nint PollQueue(nint queue, int timeoutMs);

    [LibraryImport(Library, EntryPoint = "rd_kafka_event_type")]
    public static partial EventType GetEventType(nint kafkaEvent);

    [LibraryImport(Library, EntryPoint = "rd_kafka_event_message_array")]
    public static partial nuint GetEventMessages(nint kafkaEvent, Message** messages, nuint size);

    [LibraryImport(Library, EntryPoint = "rd_kafka_event_error_string")]
    public static partial nint GetEventError(nint kafkaEvent);

    [LibraryImport(Library, EntryPoint = "rd_kafka_event_log")]
    public static partial int GetEventLog(nint kafkaEvent, out nint facility, out nint text, out int level);

    [LibraryImport(Library, EntryPoint = "rd_kafka_event_destroy")]
    public static partial void DestroyEvent(nint kafkaEvent);

    /// <summary>rd_kafka_vu_t: one tagged argument of <see cref="Produce" />.</summary>
    [StructLayout(LayoutKind.Explicit, Size = 72)]
    public struct ProduceArgument
    {
        [FieldOffset(0)] private int _type;
        [FieldOffset(8)] private nint _first;
        [FieldOffset(16)] private nint _second;
        [FieldOffset(24)] private nint _third;

        // The numbers are rd_kafka_vtype_t.
        public static ProduceArgument Topic(nint topic) => new() { _type = 2, _first = topic };
        public static ProduceArgument Value(byte* data, int size) => new() { _type = 4, _first = (nint)data, _second = size };
        public static ProduceArgument Key(byte* data, int size) => new() { _type = 5, _first = (nint)data, _second = size };
        public static ProduceArgument Opaque(nint value) => new() { _type = 6, _first = value };
        public static ProduceArgument Flags(MessageFlags flags) => new() { _type = 7, _first = (int)flags };

        /// <param name="name">Zero-terminated UTF-8.</param>
        /// <param name="data">Copied by the call.</param>
        /// <param name="size">Length of <paramref name="data" />.</param>
        public static ProduceArgument Header(byte* name, byte* data, int size)
            => new() { _type = 9, _first = (nint)name, _second = (nint)data, _third = size };
    }
}
