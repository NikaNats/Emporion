<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="brand/v2/B-Matching-Engine/horizontal-white.svg">
    <img src="brand/v2/B-Matching-Engine/horizontal-black.svg" alt="Emporion" width="420">
  </picture>
</h1>

[![.NET 11](https://img.shields.io/badge/.NET-11.0-512BD4?logo=dotnet)](https://dotnet.microsoft.com/)
[![Aspire](https://img.shields.io/badge/Aspire-17.0-512BD4?logo=dotnet)](https://aspire.dev/)
[![Kafka](https://img.shields.io/badge/Kafka-Event%20Streaming-231F20?logo=apache-kafka)](https://kafka.apache.org/)
[![Redis](https://img.shields.io/badge/Redis-Real--time-DC382D?logo=redis)](https://redis.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Time--Series-4169E1?logo=postgresql)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?logo=docker)](https://www.docker.com/)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Observability-000000?logo=opentelemetry)](https://opentelemetry.io/)

A production-grade **High-Frequency Trading (HFT) Simulation** engine built on **.NET 11 / C# 15** and **Aspire 17**, demonstrating enterprise-level microservices architecture with low-latency performance optimizations for financial systems.

The engine is a **deterministic state machine over the `orders` log**. After a crash it continues from its last snapshot and produces the same trades with the same IDs, so the trades topic can contain repeats but PostgreSQL stores every trade once. Offsets advance only across a contiguous prefix of orders whose trades were acknowledged by the broker, and only up to the last durable, SHA-256-checked OrderBook snapshot. TradeProcessor's offsets advance only past trades that PostgreSQL has on disk. Trades reach PostgreSQL before any ticker is published to Redis. `InsertedAt` is the clock of the database server when it reads the row, just before it writes a group of rows, so the derived latency does not include the commit.

Reading orders, matching them and writing the trades to Kafka allocates about 0.3 bytes per order. The engine calls librdkafka, the native library inside the Kafka client, directly and in batches, so no objects are created per message; tests cover both directions. Sampled traces are the exception, because their headers allocate. Delivery tickets live in a value-type ring buffer, callback handlers come from a pre-allocated pool, and order IDs are tracked in an open-addressed primitive map. gRPC streams are bounded and rate limited, and account IDs are bound to JWT claims.

## 🎯 Overview

Emporion simulates an electronic trading ecosystem. Measured on .NET 11 on a 4-vCPU cloud container that also runs the broker and the database, with the orders and cancels of the simulated market participants: the whole system, from Kafka to rows in PostgreSQL, handles **~1.8 million messages per second**; the engine alone reads, matches and writes trades back to Kafka at **~4.2 million messages per second**; a limit order takes **~100 ns** in the order book (median); and a trade is in PostgreSQL **~1.8 ms** after its order was created (median, at 11,300 messages per second; 99.9% within 5.4 ms). gRPC clients that send orders in batches get **~1.9 million orders per second** executed and acknowledged. See [Performance Metrics](#-performance-metrics) for ranges and [BENCHMARKS.md](BENCHMARKS.md) for methods.

The system employs zero-allocation matching algorithms, lock-free data structures, and event-driven architecture to maintain performance, durability, and observability.

## 🏗️ Architecture

### System Architecture (C4 Container Diagram)

```mermaid
flowchart LR

    %% PERSON
    user[Market Participant<br/><sub>Trading clients submitting orders</sub>]

    %% GROUPS (BOUNDARIES)
    subgraph aspire[.NET Aspire Orchestration]
        apphost[AppHost<br/><sub>.NET Aspire<br/>Orchestrates all services</sub>]
    end

    subgraph services[Microservices]
        marketmaker[MarketMaker<br/><sub>.NET Worker<br/>Simulated market makers and traders</sub>]
        engine[MatchingEngine<br/><sub>.NET gRPC/Kafka<br/>Zero-allocation OrderBook<br/>Snapshot + delivery watermark</sub>]
        processor[TradeProcessor<br/><sub>.NET Worker<br/>Persists trades & updates tickers</sub>]
        gateway[Gateway<br/><sub>ASP.NET Core<br/>SignalR fan-out</sub>]
        client[Web Client<br/><sub>index.html SignalR ticks</sub>]
    end

    subgraph infra[Infrastructure]
        kafka[(Kafka<br/><sub>Event Streaming<br/>Order/Trade topics</sub>)]
        postgres[(PostgreSQL<br/><sub>Time-Series DB<br/>Trade persistence</sub>)]
        redis[(Redis<br/><sub>In-Memory Cache<br/>Real-time tickers</sub>)]
    end

    dashboard[Aspire Dashboard<br/><sub>Observability: Metrics, Traces, Logs</sub>]

    %% RELATIONSHIPS
    user -->|"Submits orders via gRPC (JWT in production)"| engine

    marketmaker -->|Produces orders| kafka
    kafka -->|Streams orders| engine

    engine -->|Publishes trades| kafka
    kafka -->|Streams trades| processor

    processor -->|Bulk insert trades, then publish| postgres
    processor -->|Updates ticker after commit| redis

    engine -->|Order book depth, 10 times a second| redis
    kafka -->|Trades, so participants see their fills| marketmaker

    redis -->|Pub/Sub market_updates, book_updates| gateway
    gateway -->|SignalR ReceiveMarketUpdate, ReceiveOrderBook| client

    %% ASP.NET ASPIRE ORCHESTRATION
    apphost -->|Orchestrates| marketmaker
    apphost -->|Orchestrates| engine
    apphost -->|Orchestrates| processor
    apphost -->|Provisions| kafka
    apphost -->|Provisions| postgres
    apphost -->|Provisions| redis

    %% TELEMETRY
    marketmaker -->|OTLP| dashboard
    engine -->|OTLP| dashboard
    processor -->|OTLP| dashboard

```

### Order Execution Flow (Sequence Diagram)

```mermaid
sequenceDiagram
    autonumber
    participant MM as MarketMaker
    participant K1 as Kafka (orders)
    participant ME as MatchingEngine
    participant K2 as Kafka (trades)
    participant TP as TradeProcessor
    participant PG as PostgreSQL
    participant RD as Redis

    MM->>K1: Produce Order (key = symbol FNV-1a hash)
    activate K1
    K1-->>ME: Consume Order (FIFO per partition)
    deactivate K1

    activate ME
    Note over ME: Single matching thread<br/>OrderPool + intrusive lists + O(1) bitset BBO
    ME->>ME: Risk check + match + snapshot boundary
    alt Trade Executed
        ME->>K2: Produce Trade (key = symbol, traced headers)
        ME->>ME: Ticket waits for broker delivery report
    end
    ME->>K1: Store offset only across contiguous confirmed prefix
    deactivate ME

    activate K2
    K2-->>TP: Consume Trade (extract traceparent)
    deactivate K2

    activate TP
    TP->>TP: Batch (10,000 trades)
    TP->>PG: Binary COPY into "Trades" (staging table only for repeats)
    activate PG
    PG-->>TP: Commit
    deactivate PG
    TP->>RD: Publish ticker ONLY after commit (awaited)
    deactivate TP
```

## ⚡ Key Features

### 🎯 Zero-Allocation Matching Engine

The core matching engine minimizes GC pressure through targeted memory management techniques:

- **Struct-Based Order Pool**: Pre-allocated array of `OrderNode` structs prevents heap allocations during hot path execution.
- **Intrusive Linked Lists**: Orders maintain `Next` and `Prev` indices instead of heap-allocated references, enabling O(1) insertion and cancellation.
- **O(1) Bitset BBO**: A three-level 64-bit `PriceLevelBitset` uses hardware TZCNT/LZCNT for loop-free best-bid/ask discovery across up to 262,144 levels.
- **Single-Writer Matching Core**: A dedicated foreground-priority `Thread` with spin-then-park wakeup; cancels and mutations all flow through a pre-allocated lock-free ring queue, never from gRPC/Kestrel threads.
- **Instrument Isolation**: Per-symbol books and per-symbol risk limits; unknown symbols are rejected rather than silently matched as EURUSD.
- **Lock-Free Delivery Tracking**: Confirmations are counted with atomic operations in recycled blocks, so the matching thread and the Kafka threads do not wait for each other.
- **Batched Trade Publishing**: `KafkaTradePublisher` encodes trades into reused memory and hands them to librdkafka up to 4,096 at a time. Up to 64 consecutive trades of an instrument share a Kafka message (`TradeBatch`). It sends what it has as soon as no order is waiting, so batching adds no delay.
- **Batched Orders**: MarketMaker and the gRPC services put up to 128 orders and cancels of an instrument that are sent together into one Kafka message (`OrderBatch`). An order that is traced travels alone, because the headers belong to the message.
- **Allocation-Free Reading**: `KafkaLogReader` takes messages in batches from the Kafka client's own native consumer and decodes protobuf in place, for orders in the engine and for trades in TradeProcessor. If a future client version changes those internals, it logs a warning and uses the public API, which is correct but allocates; a test fails first.
- **Duplicate Protection**: Order IDs are unique per account. The last 32,768 to 65,536 finished orders per instrument are remembered, so a resent order is rejected instead of trading twice. One byte per remembered order is enough to rule out nearly every new one.
- **PrimitiveOrderMap**: Open-addressed `(order ID, account ID) → int` map with backward-shift deletion. It starts small, so that a normal book stays in the CPU's cache, and doubles a few entries at a time, so growing never causes a pause. All sizes are allocated up front.

```csharp
// Example: Zero-allocation order processing
public void ProcessOrder(Order order, TradeCallback onTrade)
{
    // All operations use stack-allocated structs and array indices
    // No 'new' keyword in the hot path!
}
```

### 🔥 High Throughput Architecture

- **Read-Ahead**: Consumers buffer about 100,000 messages and at most 16 MB. With librdkafka's defaults, fetching pauses for a second once the buffer is full, which capped the engine at about 167,000 orders per second. Here it pauses for 1 ms.
- **Batch Processing**: TradeProcessor stores up to 10,000 trades per batch and up to four full batches at once. Under light load there are at most two batches at a time, and a trade never waits for a batch to fill. Tickers and Kafka offsets are released in the order the trades were read, whichever batch finishes first.
- **Shared Waiting for the Disk**: A batch is committed without waiting until PostgreSQL has it on disk (`synchronous_commit = off`). Every 100 ms, or after 50,000 trades, one small transaction does wait and thereby confirms everything before it (`DiskConfirmation`). Only then do Kafka's offsets move on. See [When PostgreSQL crashes](#when-postgresql-crashes).
- **PostgreSQL Binary COPY**: Batches are copied straight into the `Trades` table, without EF Core or a staging table. Trades are written into this format as they are read from Kafka, straight into a reused buffer that is then sent as a whole. After a crash a batch can hold trades that are already stored: the unique index then rejects it as a whole, and it is stored again through a staging table that skips the repeats. The unique index on (`LogId`, `TradeId`) is also the primary key, and the rows of a batch are sorted by trade ID so that its pages fill up. There is only one more index, a small BRIN index on `Timestamp`, see [TradeProcessor Settings](#tradeprocessor-settings). The default of `InsertedAt` is declared so that PostgreSQL can write rows a page at a time instead of one by one. At startup the service sends a few batches into temporary tables, so that the first trades find open connections and compiled code. After each batch the next `COPY` is started in advance on the same connection (`TradeImports`), which saves a round trip per batch.
- **Kafka Optimization**:
  - LZ4 compression for network efficiency.
  - Orders and trades are produced with `Acks.All` and idempotence, so a repeated request cannot change their sequence: a cancel that overtook its order would miss it.
  - MarketMaker, the engine and gRPC intake share one producer (`NativeProducer`), which encodes messages in place and hands them over in batches.
  - Nothing waits for more to send. Batches and shared messages form on their own when orders are waiting.
- **Commit-Then-Publish**: Redis ticker updates are awaited and published only after the PostgreSQL transaction commits, so clients never see phantom ticks.
- **Deterministic Partitioning**: Orders and trades are keyed by a deterministic FNV-1a symbol hash, preserving strict per-symbol FIFO across a six-partition topic.
- **.NET 11 and C# 15**: All projects are compiled with runtime-async, where the runtime suspends async methods itself instead of using compiler-generated state machines. Collection expression arguments (`[with(...)]`) set comparers and capacities.
- **Runtime Tuning**: TieredPGO, which in the engine, TradeProcessor and MarketMaker starts with the first calls instead of waiting for a quiet moment; Server GC in the engine, TradeProcessor and Gateway (workstation GC in MarketMaker to save memory); the matching engine runs in `SustainedLowLatency` mode.
- **Optional CPU Affinity / Sharding**: Set `Engine:PinCore` to pin the matching core (Windows and Linux). `Engine:ShardCount` (>1) creates one dedicated thread per instrument shard. Sharded mode cannot snapshot, so the engine refuses to start unless `Engine:AllowVolatileSharding=true` accepts that resting orders are lost on restart.
- **SignalR MessagePack**: The binary protocol is offered alongside JSON; `index.html` uses JSON.
- **Browser Terminal**: `index.html` is one file without a framework or build step: 12 KB compressed, plus 15 KB of SignalR. It handles every message but draws at most once per screen refresh, and only what has changed. See [Web Terminal](#web-terminal).

### 🛡️ Resilience & Reliability

- **WaitForBrokerReady**: Health checks ensure Kafka is fully initialized before service startup.
- **Topic Auto-Creation**: `EnsureTopicExistsAsync` creates six-partition topics with transient-error retry. They get one replica per broker, up to three; with three, a write needs two. Existing topics are never changed.
- **Delivery-Confirmed Offsets**: A contiguous per-partition watermark advances only after every trade from an order receives a successful broker delivery report. A permanent failure blocks that partition and faults the engine so it restarts from the last consistent snapshot.
- **Atomic OrderBook Snapshots**: Every 5 seconds, or 1,000,000 orders, the matching thread fixes the watermark offsets and copies the books a few orders at a time between incoming ones, so the pause does not grow with the book; a pool thread waits up to 10 s for the covered trades to be delivery-confirmed, then writes, fsyncs and atomically renames the file. Kafka seeks to `snapshotOffset + 1` on replay.
- **Explicit Partition Assignment**: The engine reads every partition itself instead of joining a consumer group, so no partition can move to an instance with empty books, and a restart after a crash does not wait for the old session to expire. A lock file refuses a second engine on the same snapshot directory. It does not stop a second engine that uses another directory.
- **Snapshot Source Verification**: Before matching starts, the snapshot is checked against the `orders` topic ID and watermarks. A snapshot of a recreated topic is moved to `*.stale`. If orders are missing, or the snapshot itself is, the service stops so an operator can decide (see [Recovery](#recovery)).
- **Durable gRPC Orders**: gRPC orders are written to the `orders` topic and acknowledged only after the engine has read them back and executed them. `StreamOrders` carries one order per message; `StreamOrderBatches` carries hundreds and is about twelve times as fast. Outcomes travel back in groups, so the matching thread and the client's stream rarely wait for each other. Both acknowledge every order.
- **Coordinated Shutdown**: KafkaWorker (registered last) stops first, completes the order channel, and waits for the matching core to drain before committing and closing. TradeProcessor grants a 10-second flush grace period, and has the database confirm the last trades, before committing offsets.
- **Transient-Only Retries**: PostgreSQL retries only socket/transient `NpgsqlException`; permanent SQL errors fail fast.
- **Real Health Probes**: `/health` and `/alive` are mapped in all environments; readiness checks verify Kafka metadata, PostgreSQL `SELECT 1` and Redis PING.
- **Shared Kafka Security**: SASL/SCRAM and TLS settings come from `Kafka:*` configuration and are applied to every producer, consumer and admin client. Incomplete or unknown settings stop the service instead of falling back to plaintext.
- **Stream DoS Protection**: Each gRPC stream permits at most 16,384 in-flight orders, so a client that stops reading throttles only itself. Messages are limited to 32 KB, order shape is validated, and each client is throttled to `Engine:MaxOrdersPerSecondPerClient`.
- **IDOR Protection**: When JWT auth is enabled, `AccountId` is bound to the authenticated `account_id` claim; a mismatched client-supplied account is rejected with `PermissionDenied`. A cancel only succeeds for the account that placed the order.
- **Edge Rate Limiting**: The gRPC endpoint and SignalR hub use a per-IP token bucket (200/s), and requests share a per-IP concurrency cap (64 for the engine, 1,000 for the Gateway because every open page holds one) that health probes skip. Change them with `RateLimiting:RequestsPerSecondPerIp` and `RateLimiting:MaxConcurrentPerIp`. Behind a reverse proxy, list its addresses in `ForwardedHeaders:KnownProxies` so limits apply to real client IPs.
- **Browser Security**: A strict CSP allows only the inline script and style of `index.html`, by hashes that the Gateway computes from the file, and Trusted Types are enforced. WebSockets are only accepted from the Gateway's own origin and `Cors:AllowedOrigins`. The Gateway also sends `nosniff`, `Referrer-Policy: no-referrer` and, outside Development, HSTS.
- **Snapshot Integrity**: Snapshots carry a SHA-256 checksum that detects corruption (not tampering, so protect the directory). An unreadable file is moved to `*.stale` and treated like a missing snapshot.
- **Memory Safety**: Checked price-range arithmetic and `Debug.Assert` bounds/double-free guards in `OrderPool`. Each instrument holds up to 500,000 resting orders by default (`Engine:OrderPoolSize`); pool memory pages are touched only as slots are used.

### 📊 Observability (OpenTelemetry)

Distributed tracing and metrics via OpenTelemetry:

- **Custom Metrics**: `orders_processed`, `trades_created`, persistence and ticker counters.
- **Distributed Traces**: W3C `traceparent` is injected into Kafka message headers and extracted downstream, linking MarketMaker → MatchingEngine → TradeProcessor spans. Production uses 1% ratio sampling to protect the hot path. Without `OTEL_EXPORTER_OTLP_ENDPOINT` no traces are created at all.
- **Aspire Dashboard**: Visualization of all telemetry data.
- **Batched OTLP Export**: 5-second intervals prevent telemetry overhead in tight execution loops.

## 🏆 Performance Metrics

Medians of repeated runs, with the range in brackets, on .NET 11.0.1 (Linux) in a cloud container with 4 vCPUs of an Intel Xeon at 2.10 GHz. Kafka and PostgreSQL run in the same container. A "message" is an order or a cancel.

### With the simulated market participants

Measured 2026-12-27 (the engine's inner values in the last five rows 2026-12-25) with what the current MarketMaker sends: market makers that keep replacing their quotes, and traders. Of 100 messages 32 are cancels, 36 limit orders, 25 market orders and 6 immediate-or-cancel orders, in three instruments. They cause 42 trades. The database is PostgreSQL 18.7, the version line that AppHost starts; the two latest rounds use it, all earlier ones PostgreSQL 16.

| Metric | Value | Notes |
|--------|-------|-------|
| **Whole system, sustained** | ~1,800,000 messages/sec (1,732,000–1,867,000) | 16,000,000 waiting messages through Kafka, engine, Kafka, TradeProcessor and PostgreSQL, five runs |
| **Whole system, short run** | ~1,966,000 messages/sec (1,643,000–2,062,000) | The same with 4,000,000 messages, right after the start, five runs |
| **Kafka to Kafka, sustained** | ~4,205,000 messages/sec (3,942,000–4,777,000) | The engine alone with 16,000,000 messages, snapshots on, five runs |
| **Kafka to Kafka, short run** | ~4,493,000 messages/sec (4,227,000–5,541,000) | The same with 4,000,000 messages, right after the start |
| **Kafka to PostgreSQL, sustained** | ~1,038,000 trades/sec (962,000–1,157,000) | TradeProcessor alone with 6,640,044 trades; 1,151,000 (1,007,000–1,181,000) in the short run |
| **Order → DB latency (p50/p99/p99.9)** | 1.8 / 2.7 / 5.4 ms | At 11,300 messages/sec, from creating the order to the trade's row in PostgreSQL; excludes the commit. Orders only carry whole milliseconds, so these values are about 0.5 ms too high |
| **The same at ten times the load** | 2.3 / 5.6 / 17 ms | At 101,000 messages/sec, 43,000 trades/sec |
| **Matching thread** | ~4.2 M messages/sec (3.3–4.6 M) | Risk check, matching and trade messages, fed from memory; without Kafka and protobuf |
| **Order books alone** | ~10.9 M messages/sec (10.1–12.4 M) | About 92 ns per message |
| **One limit order in the book (p50/p99/p99.9)** | 99 / 383 / 662 ns | Each timed on its own, includes about 20 ns for reading the clock |
| **One cancel in the book (p50/p99/p99.9)** | 83 / 257 / 453 ns | |
| **Allocated on the matching thread** | 1.0 byte/message | |

`--flow` and `--system` measure all of this, see [BENCHMARKS.md](BENCHMARKS.md).

### Latest round, before and after

**Before** is commit `dd30deb`. Same machine, alternating, five runs per version:

| | Before | After |
|---|---:|---:|
| Order → database, median at 11,300 messages/s | 2.19 ms (2.04–2.30) | 1.78 ms (1.77–2.01) |
| Order → database, p99 at 11,300 messages/s | 3.9 ms (3.3–5.4) | 2.7 ms (2.6–3.4) |
| Order → database, p99.9 at 11,300 messages/s | 11.3 ms (7.1–15.1) | 5.4 ms (4.8–7.8) |
| Match → database, median at 11,300 messages/s | 0.88 ms (0.78–0.93) | 0.60 ms (0.57–0.70) |
| Processor use at 101,000 messages/s, the three services | 76% of a core | 52% of a core |

- **The database is asked before there is anything to store.** TradeProcessor starts the next `COPY` as soon as a batch is done, so new trades are sent at once instead of after another round trip. If no trade follows within about a second, it is ended.
- **MarketMaker sends all orders that are due in one go.** Kafka's client sends nothing more for a partition while five messages are unconfirmed, so orders waited for the broker's answer. The fewer, larger messages also save every service, Kafka and PostgreSQL work. This part concerns the simulated participants: your own producers gain the same only if they do it as well.

**What did not change:** throughput at full load. The whole system handled 1,889,000 messages/s before and 1,800,000 after in the long runs, 1,715,000 and 1,966,000 in the short ones; all of these ranges overlap.

The rounds before (less processor time and memory in TradeProcessor; no waiting for the disk and faster gRPC batches; code that is optimized from the first calls; smaller indexes in PostgreSQL; several orders per message; several trades per message) are in [BENCHMARKS.md](BENCHMARKS.md).

### Measured earlier, with random orders

The three rows for gRPC are from 2026-12-27 (five runs). The others are from 2026-12-24 and 2026-12-25, before the simulated participants, and were not measured again. Do not compare them with the ones above: random orders are never cancelled.

| Metric | Value | Notes |
|--------|-------|-------|
| **gRPC, batches of 100** (`StreamOrderBatches`) | ~1,853,000 orders/sec (1,627,000–1,912,000) | 4,000,000 orders over 4 streams, each written to Kafka, executed and acknowledged; TLS, client on the same machine |
| **gRPC, one order per message** (`StreamOrders`) | ~151,000 orders/sec (143,000–164,000) | The same with 1,000,000 orders |
| **gRPC Round Trip (p50/p95/p99)** | 1.24 / 1.94 / 3.74 ms | At 10,000 orders/sec, until the acknowledgement; 0.67 / 0.98 / 1.30 ms with a single order in flight |
| **System E2E Throughput (L3)** | ~100,000 orders/sec (72,000–114,000) | 50,000-order burst right after a start, five runs |
| **Trade → DB Latency under the burst (p50/p95/p99)** | 116 / 134 / 140 ms | Mostly queueing, right after the services started |
| **Longest pause for a snapshot** | ~0.1 ms | Matching thread, 500,000 resting orders |
| **Restart after `kill -9`** | ~3 s | At 100,000 orders/sec, until trades arrive without delay again; one run, no trade lost or stored twice |

The older sustained figure of 905,000 orders per second belongs to that workload as well. Rounds before this one, the .NET 10 comparison and results from a much faster laptop are in [BENCHMARKS.md](BENCHMARKS.md). Do not compare numbers across machines.

### Resources under constant load

Measured for 20 seconds after 15 seconds of warm-up, share of one CPU core and memory:

| Service | 11,300 messages/s | 101,000 messages/s |
|---|---:|---:|
| MatchingEngine | 11.3%, 138 MB | 17.7%, 143 MB |
| TradeProcessor | 13.7%, 153 MB | 16.9%, 161 MB |
| MarketMaker | 11.2%, 185 MB | 16.9%, 215 MB |

MarketMaker sends a batch every millisecond here instead of every 10 ms, its default.

### Fewer rare delays on a Linux server

About 80% of the data that Linux collects before writing it out are PostgreSQL's growing files. By default this happens all at once, about every 30 seconds, and PostgreSQL's log has to wait. Writing early and steadily avoids most of it. This was measured before batches stopped waiting for the disk, which removes much of the same delay, so expect less from it now. Order → database at 100,000 orders/s, eight runs each, `min_wal_size` set in both:

| | Default | `vm.dirty_background_bytes` = 16 MB |
|---|---:|---:|
| p99 | 12.5 ms (10.6–21.7) | 10.7 ms (8.7–17.5) |
| p99.9 | 63 ms (44–162) | 35 ms (13–52) |
| Slowest order | 91 ms (59–200) | 49 ms (17–89) |

```bash
sudo sysctl -w vm.dirty_background_bytes=16777216   # the PostgreSQL host; add it to /etc/sysctl.d to keep it
```

Also start PostgreSQL with `min_wal_size=4GB`, so that it reuses log files instead of creating new ones under load. This keeps 4 GB of disk space occupied. Without it the first setting showed no clear gain (75 and 55 ms with widely overlapping ranges, five runs each). AppHost sets neither: the first applies to the whole machine, the second is too large for a development computer.

### gRPC orders, before and after batches were introduced

Same machine, five runs per version, alternating. **Before** is commit `2b4adf5`:

| | Before | After |
|---|---:|---:|
| `StreamOrders`, orders per second | 117,900 (108,500–127,600) | 125,100 (112,500–135,200) |
| `StreamOrderBatches`, orders per second | not available | 770,400 (744,800–840,800) |
| Round trip p95 at 10,000 orders/s | 3.39 ms (2.98–3.69) | 2.64 ms (2.35–2.92) |

A stream with one order per message is limited by HTTP/2, TLS and gRPC, which handle every message on its own. Faster order handling behind it changes little, so clients that send many orders should use batches. `Engine:MaxOrdersPerSecondPerClient` (100,000 by default) applies to both; raise it for such clients.

### Kafka to PostgreSQL, the round with one index less

2,000,000 trades stored by the TradeProcessor service, five runs per version, alternating. **Before** is commit `1aa7afb`:

| | Before | After |
|---|---:|---:|
| Trades per second | 336,800 (325,200–350,200) | 398,700 (376,900–412,100) |
| Database log written | 867 MB | 725 MB |

The gain comes from one index less: the unique index on (`LogId`, `TradeId`) is now the primary key, and the one on `Id`, which no query used, is gone. The round before, raw binary COPY and the PostgreSQL memory settings that AppHost sets (`shared_buffers=512MB`, `wal_buffers=64MB`, `max_wal_size=4GB`) had raised the rate from 181,200 to 315,100. **A server of your own needs the same settings.** Commits are as durable as before.

## 📦 Project Structure

```
Emporion/
├── src/
│   ├── Emporion.AppHost/           # Aspire orchestrator (ephemeral DB in BENCHMARK_MODE)
│   ├── Emporion.ServiceDefaults/   # Shared cross-cutting utilities
│   │   ├── Extensions.cs           # OpenTelemetry + health endpoints
│   │   ├── AuthExtensions.cs       # JWT config (fail-fast outside Development)
│   │   ├── KafkaUtils.cs           # Broker readiness + topic creation/retry
│   │   ├── KafkaLogReader.cs       # Batched, allocation-free reading
│   │   ├── Librdkafka.cs           # Direct calls into the native Kafka library
│   │   ├── NativeProducer.cs       # Batched, allocation-free writing
│   │   ├── KafkaHealthCheck.cs
│   │   ├── RateLimitingExtensions.cs
│   │   ├── KafkaSecurityExtensions.cs
│   │   ├── KafkaPartitioning.cs    # Deterministic symbol → partition key
│   │   ├── KafkaTracing.cs         # W3C traceparent over Kafka headers
│   │   └── SnowflakeIdGenerator.cs
│   ├── Emporion.Gateway/           # SignalR fan-out
│   │   ├── Workers/RedisSubscriber.cs
│   │   ├── Hubs/MarketHub.cs
│   │   ├── BrowserSecurity.cs      # Script policy, origin check, session cookie
│   │   └── wwwroot/index.html      # Web terminal
│   ├── Emporion.MarketMaker/       # Simulated market makers and traders
│   ├── Emporion.MatchingEngine/    # Core matching logic
│   │   ├── EngineWorker.cs         # Dedicated-thread matching core
│   │   ├── EngineOptions.cs        # Engine:* settings
│   │   ├── InstrumentCatalog.cs    # Price bands, risk limits, capacity
│   │   ├── SnapshotStore.cs        # Snapshot format + atomic persistence
│   │   ├── KafkaWorker.cs          # Consumer, offset drain, coordinated shutdown
│   │   ├── KafkaTradePublisher.cs  # Batched, allocation-free trade writes
│   │   ├── OrderQueue.cs           # Lock-free queue into the matching thread
│   │   ├── CompletedOrders.cs      # Memory of finished order IDs
│   │   ├── OrderBook.cs            # Matching, O(1) cancel, STP, snapshot I/O
│   │   ├── PriceLevelBitset.cs     # O(1) best bid/ask
│   │   ├── DeliveryWatermarkTracker.cs
│   │   ├── Services/               # gRPC ingestion + pre-trade risk
│   │   └── Models/                 # Order, OrderEnvelope, OrderNode structs
│   ├── Emporion.Protos/            # trading.proto, in-place decoders, trade IDs
│   └── Emporion.TradeProcessor/    # Kafka → PostgreSQL → Redis pipeline
│       ├── Worker.cs
│       └── Data/TradeDbContext.cs
└── tests/
    ├── Emporion.MatchingEngine.Tests/   # Unit + stress tests
    ├── Emporion.Gateway.Tests/
    ├── Emporion.Web.Tests/              # The page in real browsers (Playwright)
    ├── Emporion.TradeProcessor.Tests/
    ├── Emporion.IntegrationTests/       # Aspire/Testcontainers (requires Docker)
    └── Emporion.Benchmarks/
```

### Microservices Overview

#### 1. **MarketMaker** (Simulated Participants)
- Trades EURUSD, USDJPY and BTCUSD. Each has a hidden fair value that moves randomly and stands for news. Nobody sets the price: it results from these participants trading with each other (`SimulatedMarket`):

  | Participant | Behaviour |
  |---|---|
  | 2 market makers | Quote five prices on both sides and earn the spread. When the price moves they cancel and replace quotes. When they have bought too much they lower their prices, and the reverse |
  | Noise traders | Buy or sell at random, with market orders or with limit orders that they cancel after a while |
  | Momentum traders | Follow the direction of recent trades |
  | Informed traders | Know the fair value and take quotes that are out of date |
- Reads the `trades` topic, so participants know the last price and their own fills. On shutdown it cancels all of its orders.
- Uses Snowflake IDs and symbol-based partition keys.
- Encodes orders in place and sends all that are due together, almost without allocating.
- Publishes to the `orders` Kafka topic.
- Load is set by `MarketMaker:BatchSize` (100) and `MarketMaker:BatchIntervalMs` (10; 0 removes the throttle), cancels included. The load is kept even where the system's timer is coarser than the interval. `MarketMaker:Seed` makes the decisions repeatable, apart from when trades arrive.

#### 2. **MatchingEngine** (Core Logic)
- Consumes orders from Kafka (`orders`) and accepts bidirectional gRPC streams, order by order or in batches, with per-order acknowledgements (including O(1) cancels and Market/IOC execution types).
- Implements price-time priority with O(1) BBO, self-trade prevention and per-instrument risk limits.
- Publishes trades to `trades`, keyed by symbol, with sampled trace headers.
- Publishes the ten best prices of both sides to Redis (`book_updates`) ten times a second. This is optional: without Redis, matching continues.
- Maintains atomic snapshots, delivery-confirmed offset watermarks and coordinated shutdown.

#### 3. **TradeProcessor** (Persistence Layer)
- Consumes trades from Kafka (`trades`).
- Stores batches of up to 10,000 trades with PostgreSQL binary COPY, up to four at once; the database stamps the insert time.
- Publishes Redis tickers and `market_updates` **only after** the database commit, with awaited operations and at most one price per symbol every 16 ms, about the refresh of a screen.
- Links sampled upstream traces into a batch consumer span.

#### 4. **Gateway** (Real-time Delivery)
- Sends the latest stored prices to every client that connects.
- Passes the order books on to the browser, which shows bid, ask, spread and depth of every instrument.
- Subscribes to Redis `market_updates` in order, coalesces by symbol and broadcasts to its own SignalR clients. Every instance receives every Redis message, so there is no SignalR backplane (it would deliver duplicates).
- Uses an instance-scoped symbol pool (no cross-test static state).
- Tells clients its time (`GetServerTime`), so they can see how old a book is whatever their own clock says.
- Protects `/markethub` with JWT when `Auth:Authority` is configured; Development remains anonymous for local clients.

### Web Terminal

`wwwroot/index.html` shows the last price, best bid and ask, a one-minute chart and ten levels of every instrument.

- **Correct prices**: Prices stay integers until they become text. How to show them (`PriceFormat`) comes from the engine's `InstrumentCatalog` with every book, so the page knows no instrument itself. Messages with a wrong shape, range or order are rejected.
- **Order**: Every book has an epoch (engine start) and a sequence. Older and repeated books are dropped. A missed one needs no repair, because every message is a complete book and the next arrives within a second.
- **Old prices**: Each instrument goes stale by itself after three seconds without a new book. Its prices turn grey and show their time.
- **Connection**: Reconnects after 0.25 to 30 seconds with random pauses. A page in the background for five minutes disconnects and returns when it is shown.
- **Bounded memory**: 601 chart points per instrument, at most 32 instruments.
- **Diagnostics** in the footer shows message and drawing rates, latency percentiles, skipped, outdated and invalid books, reconnects and long frames.

Measured in headless Chromium on a 4-vCPU cloud container, with generated books for three instruments (the page alone, without network):

| Books per second | Drawings per second | Time per drawing, p50 / p99 | Main thread busy | Heap after 20 s |
|---:|---:|---:|---:|---:|
| 30 (engine today) | 31 | 0.1 / 0.6 ms | 8% | 2.3 MB |
| 1,000 | 60 | 0.3 / 0.5 ms | 24% | 2.3 MB |
| 10,000 | 60 | 0.3 / 0.5 ms | 28% | 2.3 MB |
| 100,000 | 60 | 0.3 / 0.5 ms | 59% | 2.3 MB |

Lighthouse rates performance, accessibility, best practices and SEO with 100 each on mobile and desktop.

**Upgrade the engine and the Gateway together**: the page rejects books without a sequence and price format.

## 🚀 Getting Started

### Prerequisites

- [.NET 11 SDK](https://dotnet.microsoft.com/download/dotnet/11.0)
- [Docker Desktop](https://www.docker.com/products/docker-desktop)
- [Aspire CLI](https://aspire.dev/get-started/install-cli/) 17 (optional: `dotnet run` fetches a matching version when no compatible one is on `PATH`)

### Run with .NET Aspire

1. **Clone the repository**
   ```bash
   git clone https://github.com/NikaNats/Emporion.git
   cd Emporion
   ```

2. **Launch the entire system**
   ```bash
   cd src/Emporion.AppHost
   dotnet run
   ```

   This runs the Debug build. Since Aspire 17, `dotnet run` hands the AppHost to the Aspire CLI, which ignores `-c Release`. To run the whole system in Release, turn that hand-off off for the command:

   ```bash
   ASPIRE_SUPPRESS_CLI_RUN_HOOK=true dotnet run -c Release
   ```

   In PowerShell, set `$env:ASPIRE_SUPPRESS_CLI_RUN_HOOK = "true"` first.

3. **Access the Aspire Dashboard**

   The dashboard URL will be displayed in the console (typically `https://localhost:17171`)

   - **Structured Logs**: Real-time log aggregation from all services.
   - **Metrics**: Live charts for order throughput and trade volume.
   - **Traces**: Distributed transaction timelines.
   - **Resources**: Container health and resource usage.

4. **Explore Infrastructure UIs**

   - **Kafka UI**: `http://localhost:8080` - Topic inspection and consumer lag monitoring.
   - **pgAdmin**: `http://localhost:5050` - PostgreSQL query interface.
   - **Redis Commander**: `http://localhost:8081` - Real-time key-value viewer.

### Verify System Health

Watch for these log messages indicating successful startup:

```
✅ Kafka is READY. Found 1 broker(s).
✅ Topic 'orders' created with 6 partitions and a 10MB payload limit.
✅ Topic 'trades' created with 6 partitions and a 10MB payload limit.
Matching Engine Starting...
🚀 Kafka Consumer Loop Started. Reading all partitions of 'orders'.
TradeProcessor Worker starting...
Trade Processor Started. Listening to topic 'trades'...
STATS: Processed: 300,000 | Risk Rejected: 0 | Book Rejected: 0 | Matches: 150,000
```

## 🔧 Configuration

### Kafka Settings (MarketMaker)

```csharp
LingerMs = 0,              // Whole batches are handed over, so nothing waits
BatchSize = 1MB,           // Max batch size
CompressionType = Lz4,     // Compression algorithm
Acks = All                 // Durability level
EnableIdempotence = true   // Keeps orders and their cancels in sequence
```

The engine's trade producer uses `Acks.All` with idempotence.

### Kafka Security (optional)

Set these keys to enable SASL/SCRAM + TLS on every Kafka client; local Aspire needs none. `Kafka:SecurityProtocol` is required as soon as any other key is set, and SASL Plain/SCRAM need both username and password:

```text
Kafka:SecurityProtocol=SaslSsl
Kafka:SaslMechanism=ScramSha512
Kafka:SaslUsername=...
Kafka:SaslPassword=...
Kafka:SslCaLocation=...
```

### Authentication

`Auth:Authority` and `Auth:Audience` configure JWT bearer authentication for the gRPC order stream and SignalR hub. Missing `Auth:Authority` fails fast outside Development; in Development the endpoints stay anonymous so `index.html` and E2E tests work without a token. Browser clients of your own can pass the token via the `access_token` query string.

`index.html` asks for the token and exchanges it (`POST /session` with an `Authorization` header) for a `__Host-` cookie that is `HttpOnly`, `Secure` and `SameSite=Strict` and ends with the token. The token itself is never stored where scripts can read it, and it is not part of any URL. Shortly before the end the page offers to renew the sign-in without disconnecting; otherwise the connection closes with the token. `DELETE /session` signs out in this browser, but a copied token stays valid until it expires. Tokens above 3,800 characters do not fit into a cookie. An identity provider with a login page is not included.

### Per-Instrument Configuration

Each instrument has its own book and risk policy (see `InstrumentCatalog`): EURUSD `[1..199]` in pips around 100 = 1.1000, USDJPY `[10,000..15,000]`, BTCUSD scaled in $1 ticks `[50,000..150,000]`. Price ranges stay at or below 262,144 levels so the O(1) bitset remains active. New orders from Kafka or gRPC need a symbol, side 1 or 2 and a known order type; unknown symbols are rejected. Risk rejections are reported as `100 + RiskCheckResult`. A market order trades at most `MaxPriceDeviation` away from the best price, and the rest is cancelled, so it cannot trade at any price in a thin book.

### Snapshot Durability

A snapshot is attempted every 5 seconds or 1,000,000 orders and is not written while the covered deliveries are unconfirmed or faulted. The directory is set by `Engine:SnapshotDirectory` / `EMPORION_SNAPSHOT_DIR` (mount a persistent volume there in production) and defaults to the service binary directory. A snapshot is only usable while the Kafka log it refers to survives, so outside benchmark mode AppHost keeps Kafka and PostgreSQL on data volumes. `BENCHMARK_MODE=true` disables snapshots and uses ephemeral infrastructure so benchmark `TRUNCATE` can never touch developer data.

### Recovery

| Situation | What happens |
|---|---|
| Crash or `kill -9` | The engine continues from the snapshot. Repeated trades have identical IDs and are stored once. |
| Snapshot missing or unreadable, orders were processed before | The engine stops. Restore the snapshot, or set `Engine:MissingSnapshot`. |
| `Engine:MissingSnapshot=Replay` | Rebuilds the books from the first order. Needs a topic whose oldest orders have not been deleted. |
| `Engine:MissingSnapshot=StartEmpty` | Continues after the last committed order. All resting orders are lost. AppHost uses this for local development. |

Set the policy for one start and remove it afterwards.

**Upgrading from the random order generator.** It never cancelled, so a saved book can hold hundreds of thousands of old EURUSD orders at 99 and 101, which keep the price between them. Stop the system and delete `orderbook.snapshot.bin` from the snapshot directory (by default next to the engine's binaries, such as `src/Emporion.MatchingEngine/bin/Debug/net11.0`) once. Started with AppHost, the engine then begins with empty books.

**Upgrading from FalconFX.** The project had this name before. Set the `EMPORION_*` environment variables instead of `FALCONFX_*`, which are no longer read, and use the new names in dashboards that filter by service or meter. If snapshots were kept in the default directory, copy them to the new one or the engine finds none. AppHost names its data volumes after the project, so local development starts with an empty Kafka and PostgreSQL; the old volumes stay in Docker as `falconfx.apphost-*`.

Rules the design depends on:

- A symbol lives in exactly one partition. **Do not add partitions to an `orders` topic that is in use**: symbols would move while old orders are still unread.
- A trade ID holds partition, offset and the number of the trade within the message of the incoming order (8, 41 and 14 bits). If one message causes more than 16,384 trades, the IDs of the others are negative (8, 34 and 21 bits). Consumers must treat (`log_id`, `id`) as the key.
- A message of the `orders` topic is an `OrderBatch` with 1 to 128 orders of the same symbol. The engine rejects a longer or damaged one as a whole, and skips orders with another symbol than the first.
- A gRPC acknowledgement with reason 200 means the order was not accepted by the log. With 201 the outcome is unknown and the order may still execute: resend it **with the same order ID**.
- gRPC orders and cancels need a symbol.
- A message of the `trades` topic is a `TradeBatch` with one or more trades. Its Kafka offset says nothing about a single trade.

**The format of the `orders` topic has changed.** Earlier versions wrote one `SubmitOrderRequest` per message. The new engine reads both formats and gives trades of old messages the same IDs as before. **An old engine cannot read the new one: it would discard the messages, and their orders would be lost.** So stop every old engine and start the new one before a new MarketMaker or any other new producer sends orders. The engine's own gRPC services write the new format too, so do not go back to an older engine while such messages are unread or needed for a replay.

**The format of the `trades` topic changed one version earlier.** Before, it held one `TradeExecuted` per message. The new TradeProcessor and MarketMaker read both formats, so trades that are still waiting are not lost. Older versions cannot read the new one: they would store every message as a single trade with ID 0. So stop every old engine, TradeProcessor and MarketMaker before the new engine starts, and change your own consumers of the topic first. The same applies to going back: an older TradeProcessor must not meet messages that the new engine wrote.

**Upgrading from an earlier version:** stop every old TradeProcessor and engine first. The new TradeProcessor adds three columns, gives `InsertedAt` a default and replaces the unique index on `TradeId` with one on (`LogId`, `TradeId`). Tables that already have it with the columns reversed keep it: it works the same but takes more disk space. It also makes connections take row IDs in blocks, so `Trades.Id` has gaps; use `Timestamp` for the order of trades. The primary key moves from `Id` to that index without rewriting the table, unless a foreign key or a view depends on the old one. Searching by `Id` alone then reads the whole table; if you need that, add an index on it. **One index, `IX_Trades_Timestamp_Brin`, replaces `IX_Trades_Timestamp_Symbol`, `IX_Trades_Symbol_Timestamp` and `IX_Trades_Timestamp`.** Your own queries for the newest trades without a limit on the time become slow; `TradeProcessor:TimeIndex=BTree` keeps `IX_Trades_Timestamp_Symbol` instead. Building the new index reads the whole table once, and trades wait in Kafka until it is done. If you often search for symbols that rarely trade, create the old index again under another name, because the TradeProcessor drops the old name at every start: `CREATE INDEX "Trades_BySymbol" ON "Trades" ("Symbol", "Timestamp")`. Old snapshots are still read. Do not use `Replay` across the upgrade: older trades are stored with `LogId` 0 and would be inserted again.

### When PostgreSQL crashes

PostgreSQL can lose the trades that it stored last, usually those of less than a second, if it crashes or its machine loses power. **They are not lost for good.** TradeProcessor keeps a copy of every trade until PostgreSQL has confirmed that it is on disk, and stores the copies again after such a crash. If TradeProcessor stops at the same time, it reads the same trades again from Kafka, because their offsets were not committed. The unique index drops those that were stored after all.

- Someone who reads the table can therefore see a trade that is missing for a few seconds after a crash and then returns, with a new `Id` and `InsertedAt`. If your own consumers of the table cannot accept this, set `TradeProcessor:WaitForDisk=true`.
- The confirmation follows the server's `synchronous_commit`. If it includes waiting for a replica, trades are only confirmed once the replica has them.
- TradeProcessor has to keep one database session. Connect it directly or through a pooler in session mode, not in transaction mode.

### Engine Settings

| Key (or alias) | Default | Meaning |
|---|---|---|
| `Engine:ShardCount` (`EMPORION_SHARD_COUNT`) | 1 | Matching threads; above 1 also needs `Engine:AllowVolatileSharding` |
| `Engine:AllowVolatileSharding` | false | Accept sharding without snapshots |
| `Engine:PinCore` (`EMPORION_PIN_CORE`) | -1 | First CPU to pin to; -1 leaves scheduling to the OS |
| `Engine:NodeId` (`EMPORION_NODE_ID`) | 0 | Snowflake node ID for trades of in-process orders (tests, benchmarks) |
| `Engine:MissingSnapshot` | Stop | `Stop`, `Replay` or `StartEmpty`, see [Recovery](#recovery) |
| `Engine:CompletedOrderWindow` | 32,768 | Finished orders remembered at least per instrument; 0 disables duplicate protection for them |
| `Kafka:ReplicationFactor` | brokers, at most 3 | Replicas of topics the services create |
| `Kafka:MinInSyncReplicas` | replicas − 1, at least 1 | Replicas that must confirm a write |
| `Engine:SnapshotDirectory` (`EMPORION_SNAPSHOT_DIR`) | binary directory | Where snapshots are kept |
| `Engine:QueueCapacity` | 65,536 | Inbound orders per shard before back-pressure |
| `Engine:OrderPoolSize` | 500,000 per instrument | Maximum resting orders per instrument |
| `Engine:MaxOrdersPerSecondPerClient` | 100,000 (0 in benchmark mode) | gRPC throttle, counts orders and not messages; 0 disables |

Environment variables use `__` for `:` (for example `Engine__QueueCapacity`). Unparsable values stop the service. A larger queue absorbs bigger bursts at the cost of memory. HTTP edge limits default to 200 tokens/s and 64 concurrent requests per client IP.

Sharded mode is safe for concurrent matching: each `MatchingShard` owns its queue, thread, instruments, reusable trade objects, snapshot clock and counters. Delivery tickets are created by the Kafka consumer in strict partition order and carried in the envelope; a cancel in sharded mode must include its symbol so it can be routed to the owning shard. Matching-thread callbacks only do a non-blocking write to the stream's acknowledgement channel, so a client disconnect cannot block or fault the matching thread. Ring-buffer tickets store a monotonic sequence rather than a masked index, so replies stay valid across wrap-around and resize.

### TradeProcessor Settings

| Key | Default | Meaning |
|---|---|---|
| `TradeProcessor:WaitForDisk` | false | `true` makes every batch wait until PostgreSQL has it on disk, as earlier versions did. Rare delays are then longer, see [When PostgreSQL crashes](#when-postgresql-crashes) |
| `TradeProcessor:TimeIndex` | Brin | `Brin` stores trades about 25% faster and finds time ranges. `BTree` also finds the newest trades of a symbol at once, without a limit on the time |

Changing `TimeIndex` takes effect at the next start, which builds the new index, reads the whole table once and then drops the old index. Trades wait in Kafka until then.

### Trade Processor Batch Size

Optimize for database write performance:

```csharp
private const int BatchSize = 10_000;       // Trades per binary COPY
private const int MaxBatchesInFlight = 4;   // Full batches stored at the same time
```

## 🧪 Testing

Run the complete test suite with Microsoft Testing Platform (MTP):

```bash
dotnet test --solution Emporion.slnx
```

Unit tests (no infrastructure required) can be run independently:

```bash
dotnet test tests/Emporion.MatchingEngine.Tests/Emporion.MatchingEngine.Tests.csproj
dotnet test tests/Emporion.Gateway.Tests/Emporion.Gateway.Tests.csproj
dotnet test tests/Emporion.TradeProcessor.Tests/Emporion.TradeProcessor.Tests.csproj
```

The browser tests need Node.js. `page.spec.js` replaces the network; with `REDIS` set, `gateway.spec.js` also runs against the real Gateway, which has to be built first:

```bash
dotnet build src/Emporion.Gateway -c Release
cd tests/Emporion.Web.Tests
npm ci && npx playwright install
REDIS=localhost:6379 npm test
```

Integration and chaos tests (`tests/Emporion.IntegrationTests`) boot real Kafka/PostgreSQL/Redis containers through Aspire or Testcontainers and **require a healthy Docker daemon**. Without Docker they fail during `app.StartAsync()` with `Container runtime 'docker' was found but appears to be unhealthy`; this is an environment limitation, not a code failure.

CI runs all of them on every pull request, together with a check for packages with known vulnerabilities.

Some AppHost tests use the development data volumes unless `BENCHMARK_MODE=true` is set. To leave those volumes untouched, set it for the integration project, excluding `KafkaIntegrationTests` (the flag keeps MarketMaker idle), and run that class separately without it:

```bash
P=tests/Emporion.IntegrationTests/Emporion.IntegrationTests.csproj
K=Emporion.IntegrationTests.Infrastructure.KafkaIntegrationTests
BENCHMARK_MODE=true dotnet test --project $P --filter-not-class $K
dotnet test --project $P --filter-class $K
```

Notes on determinism:
- `BENCHMARK_MODE=true` makes AppHost use ephemeral infrastructure and propagates the flag to MatchingEngine, which disables on-disk snapshots. This prevents a snapshot left in the service's bin folder from seeking past fresh Kafka offsets on the next E2E run.
- Timing-sensitive stress tests (500k fills < 200 ms, 500k parses < 300 ms) use the best of up to ten measurements to reduce false failures from CPU contention; they can still fail occasionally on a busy machine.

To generate xUnit v3 TRX reports, use the MTP reporter option:

```bash
dotnet test --solution Emporion.slnx --report-xunit-trx
```

The VSTest-only `--logger` option is not supported by the repository's MTP configuration.

**Test Coverage:**
- ✅ Full/partial match, price-time and FIFO priority, depth validation
- ✅ O(1) cancel, self-trade prevention, duplicate IDs, Market/IOC execution types
- ✅ Bitset FindMin/FindMax, Snowflake uniqueness, deterministic symbol partitioning
- ✅ Delivery watermark: contiguous advancement, fault gaps, snapshot caps, concurrent seal stress
- ✅ gRPC acks including immediate client half-close, unknown/empty symbol rejection
- ✅ Redis-after-commit, transient retry, per-symbol pooling/coalescing
- ✅ Overlapping database batches: every trade stored once, offsets released in order, nothing lost when one batch fails
- ✅ Imports that are started in advance: repeats, a lost connection, and none left open without trades
- ✅ A Kafka message is never split between two database batches, and a slow database holds the reader back
- ✅ Trades that a crashed database may have lost are stored again before their offsets are released
- ✅ Primitive order map (collisions/backward-shift/churn, growth against a dictionary), ring-buffer growth/wrap-around and FIFO advancement
- ✅ gRPC abort with queued orders, late delivery callbacks, wrap-around ring growth with non-zero head, sharded-mode matching/drain cleanup
- ✅ Identical trades after replay, missing-snapshot policy, acknowledged gRPC orders surviving the loss of engine state
- ✅ Wire decoders against the official protobuf parser, lock-free queue with concurrent producers
- ✅ Snapshot restore, quarantine and delivery waiting, consistent copies while the book changes; engine restart against a real broker
- ✅ Cancel ownership, order validation, gRPC back-pressure and rate limiting, fail-closed Kafka security
- ✅ No per-order allocation on the matching thread (stub producer)
- ✅ Order book against a simple reference model: same trades, sequence, cancels and depth for random orders of all types
- ✅ Simulated participants in the real order book: spread, depth, price discovery, inventories, no forgotten orders
- ✅ Batched gRPC orders: one acknowledgement each and in order, none held back while a client is quiet
- ✅ Native batch publishing against a real broker: order, delivery reports, full send queue, trace headers
- ✅ Web terminal in Chromium, Firefox and WebKit: exact prices, message order, damaged data, stale prices, reconnects, sign-in, keyboard, WCAG 2.2 AA rules of axe, layout, 10,000 books per second
- ✅ Trace headers do not accumulate in reused messages
- ✅ Full-pipeline E2E and pause/resume chaos tests (Docker required)

## 📈 Monitoring & Observability

### OpenTelemetry Metrics

| Counter | Meaning |
|---|---|
| `orders_processed`, `trades_created` | Orders handled and trades executed by the engine |
| `orders_rejected_risk`, `orders_rejected_book`, `orders_cancelled_self_trade` | Orders that did not trade, by reason |
| `tradeprocessor.trades.persisted`, `tradeprocessor.ticker.updates` | Trades stored in PostgreSQL and tickers sent to Redis |
| `gateway.updates.received`, `gateway.updates.broadcasted` | Updates read from Redis and pushed to browsers |
| `marketmaker.orders.produced` | Orders and cancels sent by the simulated participants |

### Custom Activities

Sampled orders are traced across Kafka through these custom spans:
- `MarketMaker.ProduceOrder`
- `MatchingEngine.Match`
- `TradeProcessor.PersistBatch`, linked to up to 16 of the sampled trades it stores

### Aspire Dashboard Features

1. **Live Metrics**: Real-time graphs of throughput and latency.
2. **Distributed Traces**: End-to-end request tracking across Kafka.
3. **Structured Logs**: Centralized logging with filtering and search.
4. **Resource Health**: Container status and dependency graph.

## 🛠️ Technology Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Framework** | .NET 11 | Platform features and performance improvements |
| **Orchestration** | Aspire 17 | Service orchestration and observability |
| **Messaging** | Apache Kafka | Event streaming backbone |
| **Caching** | Redis | Real-time ticker storage and Pub/Sub |
| **Database** | PostgreSQL | Time-series trade persistence |
| **Serialization** | Protobuf | Efficient binary encoding |
| **Telemetry** | OpenTelemetry | Distributed tracing and metrics |
| **Containerization** | Docker | Consistent deployment environments |