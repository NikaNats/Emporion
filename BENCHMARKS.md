# 📊 Emporion Performance Benchmark Report

The [current results](#current-results-2026-12-27) come from a cloud container. Everything from [Laptop results](#laptop-results-2026-11-29) on was measured earlier on a much faster machine and older code. The two cannot be compared with each other.

## Current results (2026-12-27)

> **Environment:** cloud container, 4 vCPUs of an Intel Xeon at 2.10 GHz, 16 GB, Ubuntu 24.04 | .NET SDK 11.0.101, runtime 11.0.1  
> **Shared by everything:** the broker, the database and the load generator run in the same container.  
> One benchmark at a time, Release, medians with (min–max).  
> The two latest rounds use PostgreSQL 18.7, all others PostgreSQL 16.  
> The four latest rounds were measured on 2026-12-27, the six before them on 2026-12-26. The three rounds after them, "All services", the first "Kafka to PostgreSQL" section, "From the match to PostgreSQL" and the first two "End to end" sections were measured on 2026-12-25, everything else on 2026-12-24.

### Latest round: nothing waits for an answer it does not need

**Before** is commit `dd30deb`. Alternating, five runs per version. "Imports only" has the change in TradeProcessor without the one in MarketMaker.

**Latency and resources (`--system … latency`).**

| Load | | Before | Imports only | After |
| :--- | :--- | ---: | ---: | ---: |
| 11,300 messages/s | **Order → DB p50** | 2.19 ms (2.04–2.30) | 1.94 ms (1.77–2.10) | **1.78 ms** (1.77–2.01) |
| | **Order → DB p99** | 3.89 ms (3.33–5.44) | 3.65 ms (2.70–4.51) | **2.73 ms** (2.58–3.38) |
| | **Order → DB p99.9** | 11.29 ms (7.06–15.13) | 10.25 ms (5.21–14.93) | **5.37 ms** (4.78–7.77) |
| | **Match → DB p50** | 0.88 ms (0.78–0.93) | 0.65 ms (0.59–0.69) | **0.60 ms** (0.57–0.70) |
| | Match → DB p99 | 1.82 ms (1.44–2.57) | 1.44 ms (1.15–1.87) | 1.05 ms (1.00–1.45) |
| | Match → DB p99.9 | 3.80 ms (3.13–6.66) | 3.52 ms (3.02–7.13) | 3.00 ms (2.69–3.87) |
| | MarketMaker / engine / TradeProcessor, CPU | 17.0 / 15.3 / 18.7% | 16.7 / 15.1 / 18.5% | 11.2 / 11.3 / 13.7% |
| 101,300 messages/s | Order → DB p50 | 2.41 ms (2.33–2.85) | 2.32 ms (2.10–2.58) | 2.30 ms (2.26–2.44) |
| | Order → DB p99 | 8.64 ms (7.13–35.74) | 6.74 ms (5.30–8.10) | 5.58 ms (3.50–7.67) |
| | Order → DB p99.9 | 26.84 ms (17.20–144.31) | 26.92 ms (11.31–33.56) | 17.11 ms (10.26–59.75) |
| | Match → DB p50 | 0.99 ms (0.95–1.25) | 0.83 ms (0.74–0.95) | 0.86 ms (0.84–0.96) |
| | Match → DB p99 | 5.16 ms (3.89–17.44) | 3.65 ms (2.50–4.92) | 2.97 ms (1.97–4.37) |
| | Match → DB p99.9 | 14.40 ms (8.18–100.67) | 10.21 ms (6.73–14.15) | 10.74 ms (6.40–35.47) |
| | MarketMaker / engine / TradeProcessor, CPU | 27.2 / 24.0 / 24.7% | 28.8 / 24.2 / 25.6% | 16.9 / 17.7 / 16.9% |
| Both, start-up included | Kafka, CPU time | 35.5 s (33.6–51.9) | 36.8 s (33.0–39.0) | 23.7 s (22.2–24.8) |
| | PostgreSQL, CPU time | 19.9 s (19.3–23.0) | 20.1 s (18.5–21.2) | 16.4 s (15.4–17.5) |

The time an order was created comes from its ID, which only holds whole milliseconds. All "Order → DB" values, here and in older rounds, are therefore about 0.5 ms too high on average.

**Full load (`--system … load`).** No clear change: all ranges overlap, and the medians of the whole system differ in opposite directions.

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | Whole system, messages / sec | 1,889,055 (1,698,153–2,039,728) | 1,800,347 (1,731,599–1,867,420) |
| | Engine, messages / sec | 4,235,571 (3,468,782–4,405,795) | 4,205,047 (3,942,248–4,777,290) |
| | Kafka to PostgreSQL, trades / sec | 1,042,061 (891,644–1,121,966) | 1,037,672 (962,281–1,156,567) |
| | TradeProcessor, CPU time and peak memory | 6.9 s, 233 MB | 7.2 s, 235 MB |
| 4,000,000 | Whole system, messages / sec | 1,715,378 (1,493,646–1,992,925) | 1,966,196 (1,642,671–2,061,769) |
| | Engine, messages / sec | 4,337,144 (4,027,706–5,675,100) | 4,492,980 (4,226,921–5,540,872) |
| | Kafka to PostgreSQL, trades / sec | 1,039,988 (899,262–1,139,489) | 1,151,059 (1,006,710–1,180,909) |
| | TradeProcessor, CPU time and peak memory | 4.8 s, 226 MB | 4.4 s, 228 MB |

* **The next `COPY` is started before there is anything to store.** A recording of the network traffic showed that every batch first asked PostgreSQL for a `COPY` and waited for its agreement, 0.12 ms in the median plus waking up, before the first trade left. Now the request goes out right after the batch before. A started `COPY` is an open transaction, so an unused one is ended after 1 to 1.5 seconds, without an error in the server's log.
* **MarketMaker sends all batches that are due together.** Its 1 ms timer fires about every 4 ms on this server and then leaves several batches at once. They were handed to Kafka's client one after the other, as one message per batch and symbol. With idempotence the client allows five *messages*, not requests, to be unconfirmed per partition, so more than half of the follow-up requests waited for the broker's answer to the first.
* **The lower processor use comes from the second change**, because every service now reads and writes fewer, larger messages at the same number of orders. It says nothing about other producers that send their orders one by one.
* **Tried and dropped:** two or three batches in flight instead of four (three runs each). A test of PostgreSQL alone suggested a gain, since parallel sessions compete for the same index pages, but the whole system was not faster.
* **What is left:** the unique index on (`LogId`, `TradeId`) causes about 60% of PostgreSQL's processor time per trade (2.4 µs with it, 1.0 without, 2,000,000 trades in four sessions). It is what guarantees that no trade is stored twice, so it stays. gRPC was not measured again, because nothing in its path changed.

**Checked with crashes**, as in the rounds before: PostgreSQL, the engine and TradeProcessor were each killed three times under load. In the end the table held exactly the 1,462,453 different trades of the topic, each once, and a fresh engine that read all orders again produced the same set.

### The round before: fewer copies of every trade

**Before** is commit `7d65170`. Alternating, both with PostgreSQL 18.7, the version line that AppHost starts. In a single profiling run each, before any change, the whole system handled 1,836,000 messages/s with it and 1,612,000 with PostgreSQL 16, so **do not compare this table with older ones**.

**Full load (`--system … load`)**, five runs per version for 16,000,000 messages and ten for 4,000,000.

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | **TradeProcessor, CPU time** | 9.1 s (8.7–9.8) | **7.3 s** (7.2–7.5) |
| | **TradeProcessor, peak memory** | 265 MB (258–280) | **236 MB** (229–246) |
| | Kafka to PostgreSQL, trades / sec | 962,256 (907,763–1,030,620) | 1,002,659 (931,462–1,010,444) |
| | Whole system, messages / sec | 1,665,717 (1,615,070–1,775,375) | 1,720,863 (1,620,085–1,901,716) |
| | Engine, messages / sec | 3,978,864 (3,559,461–4,269,307) | 3,954,702 (3,812,137–4,366,540) |
| 4,000,000 | TradeProcessor, CPU time | 6.0 s (5.7–6.4) | 5.6 s (5.0–6.6) |
| | TradeProcessor, peak memory | 260 MB (247–266) | 228 MB (223–231) |
| | Kafka to PostgreSQL, trades / sec | 855,352 (813,744–958,883) | 901,432 (784,511–1,010,392) |
| | Whole system, messages / sec | 1,533,038 (1,412,189–1,641,240) | 1,537,537 (1,317,896–1,666,258) |
| | Engine, messages / sec | 3,660,510 (3,383,686–4,264,558) | 3,619,391 (2,966,086–4,416,483) |

Only the first two rows are clear: their ranges do not overlap. Storing trades is about 4–5% faster in both tests, with overlapping ranges. At first there were three long and five short runs. The engine then looked 16% slower in the short ones, although its code had hardly changed, so the others were added; in those it was faster.

**Latency and resources (`--system … latency`)**, five runs per version. No clear change except in TradeProcessor's memory.

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 2.22 ms (2.12–2.42) | 2.17 ms (2.08–2.32) |
| | Order → DB p99 | 4.34 ms (3.53–4.71) | 4.27 ms (3.27–5.01) |
| | Order → DB p99.9 | 9.80 ms (7.73–10.57) | 11.14 ms (7.74–11.99) |
| | Match → DB p50 / p99 / p99.9 | 0.91 / 1.97 / 4.69 ms | 0.89 / 2.06 / 4.39 ms |
| | TradeProcessor, CPU and memory | 18.7%, 165 MB | 18.0%, 147 MB |
| 101,300 messages/s | Order → DB p50 | 2.60 ms (2.46–2.77) | 2.60 ms (2.35–2.66) |
| | Order → DB p99 | 7.36 ms (7.13–8.07) | 8.10 ms (6.65–9.42) |
| | Order → DB p99.9 | 22.55 ms (18.66–26.13) | 23.17 ms (14.82–33.59) |
| | Match → DB p50 / p99 / p99.9 | 1.11 / 4.82 / 11.09 ms | 1.11 / 5.16 / 12.77 ms |
| | TradeProcessor, CPU and memory | 28.3%, 165 MB | 26.5%, 153 MB |
| Both, start-up included | PostgreSQL, CPU time | 21.0 s (19.8–22.5) | 21.1 s (20.1–21.2) |

* **The task that reads from Kafka writes straight into the next batch**, in PostgreSQL's binary format. Before, a trade was copied into a list, a queue and the list of a batch, each time about 140 bytes, and the queue took a lock for every trade. Now there is one lock per Kafka message, which holds 63 trades here.
* **Batches are sorted without sorting trades.** Trades of a message already have ascending IDs, so only whole runs of them are moved.
* **A Kafka message is never split between two batches.** So a batch can hold slightly more than 10,000 trades, and its offsets are always those of complete messages.
* **Unconfirmed trades are limited to 50,000 instead of 100,000**, which saves most of the memory.
* **Tried and dropped:** workstation instead of server garbage collection for TradeProcessor. It needed more processor time (6.1 instead of 5.3 s) and no less memory (two runs each).
* **What is left:** the machine is about 95% busy at full load. PostgreSQL takes about 40% of it, spread over many functions, and the matching thread 10–12%. gRPC was not measured again, because nothing in its path changed.

**Checked with crashes**, as in the round before, now with PostgreSQL 18: PostgreSQL, the engine and TradeProcessor were each killed three times under load. In the end the table held exactly the 1,465,085 different trades of the topic, each once, and a fresh engine that read all orders again produced the same set.

### Two rounds before: no waiting for the disk, fewer locks for gRPC

**Before** is commit `970875a`. Alternating, five runs per version, three for the 16,000,000 messages.

**Latency and resources (`--system … latency`).**

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 2.30 ms (2.25–2.31) | 2.29 ms (2.23–2.33) |
| | Order → DB p99 | 6.23 ms (4.24–21.60) | 4.41 ms (3.71–4.98) |
| | **Order → DB p99.9** | 59.43 ms (12.10–152.25) | **10.93 ms** (8.32–13.83) |
| | Match → DB p50 | 0.93 ms (0.90–0.97) | 0.94 ms (0.91–0.96) |
| | Match → DB p99 | 3.46 ms (2.00–4.20) | 1.95 ms (1.73–2.17) |
| | **Match → DB p99.9** | 19.96 ms (8.18–66.82) | **4.45 ms** (3.42–4.77) |
| | MarketMaker / engine / TradeProcessor, CPU | 17.1 / 15.6 / 20.0% | 17.1 / 15.7 / 18.9% |
| 101,300 messages/s | Order → DB p50 | 2.71 ms (2.56–2.83) | 2.70 ms (2.55–2.81) |
| | **Order → DB p99** | 18.73 ms (15.08–26.01) | **11.42 ms** (7.36–14.92) |
| | **Order → DB p99.9** | 94.60 ms (55.92–145.01) | **37.67 ms** (18.35–83.49) |
| | Match → DB p50 | 1.22 ms (1.13–1.32) | 1.23 ms (1.13–1.27) |
| | Match → DB p99 | 11.64 ms (8.50–38.00) | 6.11 ms (5.11–8.58) |
| | Match → DB p99.9 | 89.40 ms (35.22–139.91) | 20.09 ms (18.20–78.87) |
| | MarketMaker / engine / TradeProcessor, CPU | 31.4 / 26.0 / 29.1% | 33.1 / 27.3 / 28.8% |
| Both, start-up included | PostgreSQL, CPU time | 25.5 s (23.3–26.6) | 22.5 s (21.2–23.1) |

**gRPC (`--grpc`)**, against an engine that is already running.

| Metric | Before | After |
| :--- | ---: | ---: |
| **100 orders per message**, orders / sec | 1,325,449 (1,266,365–1,354,909) | **1,853,452** (1,627,023–1,912,376) |
| One order per message, orders / sec | 146,649 (144,557–157,334) | 151,356 (143,053–164,493) |
| 10,000 orders/s, p50 | 1.18 ms (1.18–1.25) | 1.24 ms (1.19–1.28) |
| 10,000 orders/s, p95 | 1.82 ms (1.76–1.92) | 1.94 ms (1.87–2.13) |
| 10,000 orders/s, p99 | 3.21 ms (2.25–3.98) | 3.74 ms (2.71–4.18) |
| One order in flight, p50 | 0.66 ms (0.64–0.69) | 0.67 ms (0.59–0.87) |
| Engine, CPU time of the whole run | 26 s (25–26) | 23 s (22–24) |
| Engine, peak memory | 175 MB (172–177) | 186 MB (182–191) |

**Full load (`--system … load`).** No clear change in throughput.

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | Whole system, messages / sec | 1,670,025 (1,626,395–1,677,327) | 1,687,429 (1,660,864–1,760,551) |
| | Engine, messages / sec | 4,068,785 (3,496,803–4,256,418) | 4,088,436 (3,241,112–4,174,395) |
| | Kafka to PostgreSQL, trades / sec | 840,997 (823,160–931,799) | 840,087 (719,728–938,278) |
| | TradeProcessor, CPU time | 8.5 s (8.0–8.7) | 9.5 s (8.5–11.0) |
| | TradeProcessor, peak memory | 227 MB (226–227) | 273 MB (268–275) |
| 4,000,000 | Whole system, messages / sec | 1,584,727 (1,560,554–1,590,257) | 1,568,228 (1,476,678–1,620,851) |
| | Engine, messages / sec | 4,346,653 (3,779,804–4,409,378) | 4,099,779 (3,371,719–4,559,802) |
| | Kafka to PostgreSQL, trades / sec | 857,698 (840,411–890,076) | 863,173 (810,440–926,133) |
| | TradeProcessor, CPU time | 5.0 s (4.9–5.3) | 5.4 s (5.3–5.7) |

* **Batches are committed without waiting for the disk**, and confirmed together every 100 ms. Earlier rounds showed that the rare delays come from the disk; an experiment with `synchronous_commit = off` for the whole server confirmed it (three runs each, p99 at 101,300 messages/s 23.2 and 7.0 ms). On its own that setting could lose trades, because Kafka's offsets would move past trades that a crash of the database then removes. So the offsets now wait for the confirmation, and copies of unconfirmed trades are kept to store them again. The README describes what a reader of the table can notice.
* **gRPC: a sender reserves slots for waiting orders in groups** of up to 64 instead of taking a lock for each. **A stream takes all acknowledgements that are waiting at once**, where a channel and a semaphore took a lock each per order. In the profile of the batch test, locks were the largest single cost inside the service.
* With one order per message, HTTP/2, TLS and gRPC still set the limit. At a light load the round trip is about 5% longer than before, for which no cause was found.
* **What is left** at 101,300 messages/s: 38 ms for one trade in a thousand, with a wide range.

**Checked with crashes.** The old version ran first, then the new one on the same topics. After that PostgreSQL (`kill -9` for one of its processes, which makes it restart and lose what was not on disk), the engine and TradeProcessor were each killed three times under load. PostgreSQL lost 638 trades that it had already accepted, and all of them were stored again. In the end it held exactly the 1,484,543 different trades of the topic, each once, and a fresh engine that read all orders again produced the same set. The script is not part of the repository.

### Three rounds before: optimized code sooner, less waiting for the database

**Before** is commit `9bd4d05`. Alternating, five runs per version, three for the 16,000,000 messages. The machine was slower than when the same commit was measured before, so only compare the two columns.

**Full load (`--system … load`).**

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | **Whole system**, messages / sec | 1,383,204 (1,358,088–1,472,692) | **1,567,060** (1,497,905–1,567,993) |
| | **Engine**, messages / sec | 3,092,316 (3,004,090–3,172,527) | **3,673,148** (3,545,988–4,334,216) |
| | **Engine, CPU time** | 15.2 s (14.0–16.0) | **13.1 s** (11.9–13.7) |
| | Engine, peak memory | 200 MB (199–210) | 211 MB (204–214) |
| | Kafka to PostgreSQL, trades / sec | 783,734 (730,841–820,199) | 807,597 (757,155–870,122) |
| | TradeProcessor, CPU time | 9.0 s (8.8–11.1) | 10.0 s (8.9–10.2) |
| 4,000,000 | **Whole system**, messages / sec | 968,211 (893,626–1,064,744) | **1,232,281** (1,107,198–1,456,737) |
| | **Engine**, messages / sec | 1,776,728 (1,289,921–2,431,241) | **3,463,035** (2,989,530–3,743,581) |
| | Engine, CPU time | 6.8 s (5.7–8.8) | 5.8 s (5.1–6.1) |
| | Kafka to PostgreSQL, trades / sec | 666,357 (504,324–701,649) | 693,537 (650,067–798,307) |
| | TradeProcessor, CPU time | 6.0 s (5.0–7.3) | 6.5 s (5.8–6.5) |

**Latency and resources (`--system … latency`).**

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 2.26 ms (1.96–2.28) | 2.05 ms (1.91–2.12) |
| | Order → DB p99 | 4.47 ms (3.57–5.76) | 4.51 ms (3.80–5.87) |
| | Order → DB p99.9 | 17.23 ms (7.89–24.64) | 16.90 ms (9.51–18.14) |
| | Match → DB p50 | 0.96 ms (0.82–1.01) | 0.88 ms (0.80–0.93) |
| | Match → DB p99 | 2.74 ms (1.98–3.71) | 2.06 ms (1.69–3.40) |
| | MarketMaker / engine / TradeProcessor, CPU | 16.1 / 15.5 / 21.0% | 16.4 / 16.0 / 19.5% |
| 101,300 messages/s | Order → DB p50 | 2.94 ms (2.57–3.05) | 2.54 ms (2.39–2.81) |
| | Order → DB p99 | 15.27 ms (11.73–22.34) | 13.49 ms (9.52–15.49) |
| | Order → DB p99.9 | 62.98 ms (48.51–77.00) | 68.16 ms (41.73–79.76) |
| | **Match → DB p50** | 1.55 ms (1.30–1.64) | **1.16 ms** (1.08–1.29) |
| | MarketMaker / engine / TradeProcessor, CPU | 30.7 / 27.2 / 27.7% | 29.5 / 26.2 / 27.5% |
| Both, start-up included | PostgreSQL, CPU time | 28.3 s (23.9–29.5) | 28.0 s (26.0–32.1) |

An earlier series of five runs per version, with the changes to TradeProcessor only and before the machine was restarted, had less variation. There the medians did not overlap: order → DB p50 fell from 2.15 (2.07–2.29) to 1.97 ms (1.89–2.05), at 101,300 messages/s from 2.55 (2.51–2.81) to 2.33 ms (2.25–2.38), and match → DB p99 at 11,300 messages/s from 2.08 (1.97–2.91) to 1.53 ms (1.47–1.69).

* **The JIT compiler starts to optimize at once** in the engine, TradeProcessor and MarketMaker (`System.Runtime.TieredCompilation.CallCountingDelayMs=0`). By default .NET counts calls only after 100 ms in which no new code ran. A service that starts under load runs new code all the time, so it stayed slow, and how long was a matter of chance: the same engine reached 1.7 or 3.8 million messages/s in the short run. This is the gain at full load. In four alternating runs with 4,000,000 messages the whole system went from 1.26–1.38 to 1.61–1.70 million messages/s with this setting alone.
* **A second batch may start while one is being stored**, even if it is not full. Before, a trade waited until the commit of the trades before it was on disk. The offsets and tickers of a batch are still released in order, and as soon as it is stored.
* **Connections are not reset before each batch.** The driver sent `DISCARD ALL` with every batch, for sessions that hold nothing to discard. It also threw away the reserved row IDs. In three runs each, PostgreSQL needed 11% less processor time without it. The second batch in flight uses that up again.
* **Rejected: precompiled services** (`PublishReadyToRun`). In the short run the engine was about 27% faster, in the long one about 30% slower, and the whole system was not faster.
* **Rejected: sending row IDs** instead of letting PostgreSQL take them from the sequence. It saved about 4% of PostgreSQL's processor time per trade.

`--grpc` did not change in that round (two runs each): 115,648 and 102,899 orders/s before, 98,823 and 106,700 after with one order per message, 1,022,944 and 1,044,880 before, 1,049,433 and 981,119 after with 100.

**Checked with crashes**, with the changes to TradeProcessor but before the JIT setting. The old version ran first, then the new one on the same topics. After that the engine and TradeProcessor were each killed three times with `kill -9`. The `trades` topic held 1,335,529 trades with the repeats, PostgreSQL exactly the 1,169,914 different ones, each once, and a fresh engine that read all orders again produced the same set. The script is not part of the repository.

**What is left** at full load is still PostgreSQL, with half of the four CPUs. The rare delays at 101,300 messages/s come about every 30 seconds, when Linux writes its collected data to disk; the README describes the setting against it.

### Four rounds before: smaller indexes and no idle spinning

**Before** is commit `d0451fc`. Alternating, five runs per version, three for the 16,000,000 messages. "BTree" is the new version with `TradeProcessor:TimeIndex=BTree`, which keeps the index on time and symbol that was there before.

**Full load (`--system … load`).**

| Messages | Metric | Before | After, BTree | After, BRIN (default) |
| :--- | :--- | ---: | ---: | ---: |
| 16,000,000 | **Whole system**, messages / sec | 1,265,376 (1,208,457–1,365,359) | 1,282,427 (1,208,419–1,379,200) | **1,488,958** (1,475,696–1,636,253) |
| | **Kafka to PostgreSQL**, trades / sec | 679,062 (656,385–712,157) | 672,506 (659,303–760,063) | **838,529** (830,599–925,841) |
| | TradeProcessor, CPU time | 7.4 s (7.1–8.0) | 8.1 s (7.1–8.9) | 10.6 s (9.2–11.1) |
| | TradeProcessor, peak memory | 220 MB (219–220) | 223 MB (219–230) | 223 MB (222–226) |
| | Engine, messages / sec | 4,404,770 (3,889,354–4,607,071) | 4,009,446 (3,292,241–4,109,654) | 4,477,022 (4,104,480–4,616,340) |
| 4,000,000 | **Whole system**, messages / sec | 922,786 (773,107–1,068,768) | 948,347 (849,045–1,101,102) | **1,075,616** (1,033,572–1,147,238) |
| | **Kafka to PostgreSQL**, trades / sec | 559,762 (517,895–571,255) | 563,500 (471,227–680,450) | **698,562** (647,592–761,274) |
| | TradeProcessor, CPU time | 5.7 s (4.8–5.9) | 6.1 s (4.5–6.9) | 5.8 s (4.8–6.3) |

The engine's program did not change in this round, so its differences are only the variation. In the long run TradeProcessor itself needed about 40% more processor time per trade with BRIN here. This did not happen again in the latest round: in two alternating pairs of runs it took 8.3 and 6.8 s with BRIN, 7.5 and 6.7 s with BTree.

**Latency and resources (`--system … latency`).**

| Load | | Before | After, BTree | After, BRIN (default) |
| :--- | :--- | ---: | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 1.87 ms (1.84–1.96) | 1.89 ms (1.77–2.01) | 1.92 ms (1.81–2.09) |
| | Order → DB p99 | 4.51 ms (3.67–5.12) | 3.26 ms (2.94–5.95) | 3.59 ms (3.06–4.70) |
| | Order → DB p99.9 | 20.99 ms (10.88–25.31) | 10.87 ms (9.40–65.28) | 12.61 ms (5.77–14.67) |
| | **TradeProcessor, CPU** | 26.2% (22.9–27.0) | **16.6%** (15.8–17.5) | **17.5%** (16.1–18.9) |
| | MarketMaker, CPU | 15.0% (14.6–15.7) | 13.4% (12.4–14.1) | 14.1% (12.7–14.9) |
| | Engine, CPU | 12.3% (12.2–13.3) | 13.2% (12.1–13.8) | 13.5% (12.8–14.2) |
| 101,300 messages/s | Order → DB p50 | 2.53 ms (2.34–2.75) | 2.40 ms (2.28–2.60) | 2.49 ms (2.30–2.76) |
| | Order → DB p99 | 19.78 ms (14.00–111.05) | 13.74 ms (12.18–14.67) | 13.85 ms (7.47–15.20) |
| | Order → DB p99.9 | 84.14 ms (46.07–237.27) | 75.58 ms (55.21–88.72) | 65.98 ms (48.85–86.55) |
| | **TradeProcessor, CPU** | 34.2% (32.1–38.2) | **22.6%** (21.6–24.3) | **23.8%** (21.1–25.9) |
| | MarketMaker, CPU | 28.8% (25.9–30.2) | 25.1% (23.4–27.1) | 26.0% (23.3–28.7) |
| | Engine, CPU | 22.3% (22.0–24.5) | 22.3% (21.2–23.8) | 23.6% (20.6–25.3) |

The median latency did not change. The rare delays were shorter in the median of the runs, but the ranges overlap.

* **The index on the time is a BRIN index.** It stores one summary per 32 pages instead of an entry per trade. TradeProcessor adds the newest trades to it every 10 seconds. This is the whole gain at full load.
* **What it costs:** it knows no order. In a table with 1,660,000 trades, "the newest 50 trades of EURUSD" takes 89 ms instead of 0.8 ms and gets slower as the table grows; a time range with 10,000 trades takes 9 ms instead of 3 ms. Limit the time in such a query, or set `TradeProcessor:TimeIndex=BTree`. Nothing in this repository runs the first query.
* **The unique index is about 36% smaller**, 32 instead of 50 bytes per trade. The rows of a batch are sorted by trade ID, and `LogId` comes first in the index. PostgreSQL then recognises that each of the parallel batches continues a run, and fills the pages instead of leaving them half empty. This was not faster by itself. Only new tables get it.
* **Idle threads sleep at once** in TradeProcessor and MarketMaker (`System.Threading.ThreadPool.UnfairSemaphoreSpinLimit=0`). By default a .NET worker thread first spins for a while, in case work arrives. With a batch every millisecond that was a third of TradeProcessor's processor time. The engine keeps the default: it gained nothing, and gRPC batches were 6–7% slower in both pairs of runs.
* **Rejected:** a table partitioned by log shard. With perfectly separated writers it was 28% faster, with realistic batches not at all.

**Checked with crashes.** The old version ran first, then the new TradeProcessor replaced it on the same table and topics, with BRIN. After that the engine and TradeProcessor were each killed three times with `kill -9`. The `trades` topic held 1,331,549 trades with the repeats, PostgreSQL exactly the 1,167,223 different ones, each once, and a fresh engine that read all orders again produced the same set. The script is not part of the repository.

**What is left** is still PostgreSQL. The unique index is the only expensive one now, and it is what keeps every trade from being stored twice.

### Five rounds before: several orders per Kafka message

**Before** is commit `54eacab`. Alternating, five runs per version, three for the 16,000,000 messages. Each version ran with its own copy of the benchmark, because the format of the `orders` topic differs. "Messages" are orders and cancels, as in all rounds, no matter how many of them share a Kafka message.

**Full load (`--system … load`).**

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | **Orders to Kafka**, messages / sec | 1,278,804 (1,247,328–1,308,797) | **6,392,521** (5,873,396–6,615,393) |
| | **Engine**, messages / sec | 2,048,012 (1,984,411–2,194,874) | **4,139,759** (4,073,547–5,018,348) |
| | **Engine, CPU time** | 21.0 s (20.0–22.2) | **12.6 s** (10.9–12.6) |
| | **Engine, peak memory** | 318 MB (318–322) | **207 MB** (204–211) |
| | Kafka to PostgreSQL, trades / sec | 634,976 (601,666–664,192) | 689,739 (614,023–691,691) |
| | TradeProcessor, CPU time | 9.3 s (7.5–10.0) | 7.5 s (7.2–10.3) |
| | **TradeProcessor, peak memory** | 414 MB (410–422) | **223 MB** (222–224) |
| | Whole system, messages / sec | 1,201,321 (1,158,533–1,269,994) | 1,327,246 (1,237,784–1,347,933) |
| 4,000,000 | **Orders to Kafka**, messages / sec | 1,215,055 (1,141,007–1,230,889) | **4,088,722** (3,952,614–4,107,257) |
| | Engine, messages / sec | 1,840,312 (1,478,060–2,036,462) | 2,485,110 (1,685,802–3,282,280) |
| | **Engine, peak memory** | 311 MB (310–317) | **190 MB** (186–201) |
| | Kafka to PostgreSQL, trades / sec | 630,317 (592,259–695,339) | 642,632 (621,765–679,791) |
| | **TradeProcessor, peak memory** | 295 MB (289–300) | **216 MB** (211–222) |
| | Whole system, messages / sec | 994,561 (949,390–1,024,585) | 1,083,239 (977,397–1,103,389) |

The whole system gains about 10%, with ranges that overlap a little, because PostgreSQL limits it. Because the engine is faster, more trades wait together and a message held 63 of at most 64 (median) instead of 24 in the long run.

**Latency and resources (`--system … latency`).**

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 1.91 ms (1.87–2.19) | 2.02 ms (1.79–2.24) |
| | Order → DB p99 | 4.61 ms (3.68–5.13) | 4.72 ms (3.33–5.97) |
| | Order → DB p99.9 | 13.26 ms (9.93–30.43) | 18.02 ms (10.13–22.09) |
| | Match → DB p99.9 | 6.75 ms (4.83–12.25) | 17.49 ms (7.66–21.33) |
| | MarketMaker / engine / TradeProcessor, CPU | 15.3 / 12.5 / 25.7% | 14.7 / 11.9 / 22.1% |
| 101,300 messages/s | **Order → DB p50** | 2.86 ms (2.72–3.27) | **2.44 ms** (2.30–2.67) |
| | Order → DB p99 | 19.75 ms (13.93–24.07) | 15.59 ms (11.07–33.33) |
| | Order → DB p99.9 | 73.53 ms (34.78–100.76) | 53.30 ms (43.26–127.85) |
| | Match → DB p50 | 1.33 ms (1.22–1.48) | 1.22 ms (1.16–1.35) |
| | **MarketMaker, CPU** | 42.4% (36.5–43.0) | **25.7%** (24.5–26.9) |
| | **Engine, CPU** | 25.5% (25.3–26.9) | **20.8%** (19.7–21.5) |
| | TradeProcessor, CPU | 34.4% (30.3–35.4) | 32.4% (28.7–33.2) |
| Both, start-up included | Kafka, CPU time | 29.3 s (28.0–30.0) | 27.8 s (26.6–28.1) |
| | PostgreSQL, CPU time | 23.5 s (22.6–24.1) | 22.9 s (22.0–24.0) |

At 11,300 messages/s nothing improved. The rare delays from the match to the database were longer in these runs; the ranges overlap and nothing on that way changed except the read-ahead, which is nearly empty at this load, but a small regression cannot be ruled out with five runs.

* **Orders of an instrument that are sent together share a message**, up to 128 of them, from MarketMaker as well as from the gRPC services. Nothing waits for more orders. A traced order travels alone, because the headers belong to the message.
* **Trades are numbered across the message.** Kafka's offset no longer names a single order, so the number of the trade within the message makes its ID unique. A message with one order leads to the same IDs as before.
* **A message counts as a whole.** Its offset is only stored after its last order, and no snapshot is taken in the middle of it.
* **The read-ahead is limited to 16 MB** instead of 128 MB. In two runs each with 16,000,000 messages, 128, 48 and 16 MB were equally fast within the variation. The engine's peak was 365, 254 and 208 MB, the TradeProcessor's 382, 269 and 228 MB.

**Checked with crashes.** First all services ran in the old version, then the engine and TradeProcessor were replaced, then MarketMaker, all on the same topics. After that the engine and TradeProcessor were each killed three times with `kill -9`. The `trades` topic held 1,332,110 trades with the repeats, PostgreSQL exactly the 1,169,218 different ones, each once, and a fresh engine that read all orders again, in both formats, produced the same set. The script is not part of the repository.

**What is left** is PostgreSQL, and there the two indexes. Four connections that copy 1,600,000 recorded trades, medians of two runs:

| Indexes | Rows / sec | CPU / row |
| :--- | ---: | ---: |
| Both, as now | 813,000 | 4.2 µs |
| BRIN on `Timestamp` instead of (`Timestamp`, `Symbol`) | 1,123,000 | 3.1 µs |
| Only the unique one | 1,293,000 | 2.5 µs |
| None | 3,148,000 | 1.0 µs |

A BRIN index would store trades about 38% faster, but it cannot sort: "the newest 50 trades of EURUSD" took 89 ms instead of 0.8 ms in this table and would get slower as it grows, and a time range with 10,000 trades 9 ms instead of 3 ms. Nothing in this repository runs the first query, but others may, so the index stayed in this round. The round after it made BRIN the default.

### Six rounds before: several trades per Kafka message

**Before** is commit `d359ffb`. Alternating, five runs per version, three for the 16,000,000 messages. The machine was slower than in the round before, as "Before" shows; only compare the two columns.

**Full load (`--system … load`).**

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | **Engine**, messages / sec | 1,877,733 (1,777,963–1,920,334) | **2,180,952** (1,764,480–2,206,528) |
| | Engine, CPU time | 21.8 s (21.8–24.1) | 19.3 s (19.1–22.3) |
| | Kafka to PostgreSQL, trades / sec | 597,009 (586,814–631,121) | 613,501 (606,865–616,424) |
| | **TradeProcessor, CPU time** | 11.9 s (11.6–12.2) | **9.9 s** (9.7–10.4) |
| | TradeProcessor, peak memory | 327 MB (324–334) | 395 MB (394–407) |
| | Whole system, messages / sec | 1,100,161 (1,044,576–1,116,716) | 1,121,577 (1,089,469–1,123,899) |
| 4,000,000 | Engine, messages / sec | 1,425,358 (1,186,343–1,712,831) | 1,495,366 (1,488,256–2,365,650) |
| | **Kafka to PostgreSQL**, trades / sec | 512,458 (492,564–539,211) | **597,433** (577,665–624,716) |
| | TradeProcessor, CPU time | 7.0 s (6.7–7.1) | 4.6 s (4.3–5.6) |
| | **Whole system**, messages / sec | 857,920 (813,467–891,693) | **902,921** (893,643–983,552) |

A message held 47 trades in the long run (median, 32–47) and 43 in the short one (24–58). The whole system gains little in the long run, and the ranges overlap: PostgreSQL limits it, and it has as many rows to write as before. One of the three long runs of the engine was as slow as before.

**Latency and resources (`--system … latency`).**

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 2.90 ms (2.64–2.98) | 2.79 ms (2.60–2.89) |
| | Order → DB p99 | 8.14 ms (6.25–9.69) | 7.41 ms (5.10–7.75) |
| | Order → DB p99.9 | 24.30 ms (17.90–66.69) | 17.00 ms (12.88–22.11) |
| | Match → DB p50 | 1.38 ms (1.23–1.45) | 1.28 ms (1.18–1.36) |
| | **Match → DB p99** | 4.94 ms (4.01–6.17) | **3.65 ms** (2.91–3.96) |
| | MarketMaker / engine / TradeProcessor, CPU | 26.0 / 20.8 / 36.7% | 25.5 / 18.5 / 36.5% |
| 101,200 messages/s | **Order → DB p50** | 4.77 ms (4.71–5.34) | **3.94 ms** (3.83–4.35) |
| | Order → DB p99 | 33.82 ms (25.73–64.23) | 30.61 ms (25.48–49.29) |
| | Order → DB p99.9 | 86.95 ms (66.04–230.72) | 94.16 ms (85.15–123.83) |
| | **Match → DB p50** | 2.66 ms (2.59–3.05) | **1.94 ms** (1.85–2.17) |
| | **Engine, CPU** | 43.9% (43.2–45.9) | **31.3%** (29.7–33.0) |
| | MarketMaker / TradeProcessor, CPU | 45.3 / 41.6% | 45.6 / 39.6% |
| Both, start-up included | Kafka, CPU time | 44.4 s (42.8–44.5) | 42.6 s (40.7–44.4) |
| | PostgreSQL, CPU time | 30.0 s (28.7–31.3) | 30.4 s (28.7–30.8) |

* **Consecutive trades of an instrument share a message**, up to 64 of them. Kafka's client, the broker and the readers do much of their work once per message. The engine still sends as soon as no order is waiting, so a quiet market has one or two trades per message and gains little.
* **Trades are confirmed one by one internally.** The delivery report of a message is passed on to every order behind it, so offsets advance as before.
* **TradeProcessor's offsets count messages.** A batch for the database may end in the middle of a message; the offset then stays before that message until its last trade is stored.
* **More trades fit into the read-ahead**, which is limited to 128 MB and used to stop at about 100,000 messages. That is why TradeProcessor's peak memory grew when much is waiting.

**Checked with crashes.** About 60,000 messages per second, first with the old versions of the engine and TradeProcessor, then with the new ones on the same topic; after that each was killed three times with `kill -9`. The topic held 1,616,014 trades with the repeats, 128,083 of them in the old format. PostgreSQL held exactly the 1,402,628 different ones, each once, and a fresh engine that read all orders again produced the same set. The script is not part of the repository.

**What is left** at full load is mostly PostgreSQL, and in the engine the orders, which still took one Kafka message each. The round after it changed that.

The benchmark now measures the engine until the topic stops growing, because the number of messages no longer tells the number of trades. Both columns were measured that way.

### Seven rounds before: less work in PostgreSQL, Redis and TradeProcessor

**Before** is commit `0e5d883`. Alternating, five runs per version, three for the 16,000,000 messages. In a profile of the full load PostgreSQL still takes about 40% of the four CPUs, the client library's network threads 14%, .NET's worker threads 13% and the matching thread 9%.

**Full load (`--system … load`).**

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | **Whole system**, messages / sec | 1,088,077 (1,085,221–1,172,241) | **1,204,136** (1,179,049–1,214,025) |
| | **Kafka to PostgreSQL**, trades / sec | 629,169 (602,208–634,398) | **675,630** (665,897–680,044) |
| | Engine (unchanged), messages / sec | 1,886,747 (1,886,689–2,044,200) | 2,004,717 (1,936,666–2,033,642) |
| 4,000,000 | Whole system, messages / sec | 904,483 (883,807–934,801) | 966,462 (919,585–1,070,080) |
| | Kafka to PostgreSQL, trades / sec | 601,974 (572,056–622,043) | 604,760 (588,853–621,872) |
| | Engine (unchanged), messages / sec | 1,636,121 (1,341,996–2,008,165) | 1,813,644 (1,318,592–1,924,831) |

The engine did not change, and its medians still differ by 6% in the long run. Part of the gain of the whole system may therefore be chance.

**Latency and resources (`--system … latency`).**

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 2.28 ms (2.22–2.40) | 2.25 ms (2.16–2.28) |
| | Order → DB p99 | 5.61 ms (4.63–6.42) | 5.59 ms (5.43–5.78) |
| | Order → DB p99.9 | 12.16 ms (10.71–75.17) | 14.07 ms (11.92–23.90) |
| | Match → DB p50 | 1.03 ms (0.98–1.11) | 0.97 ms (0.93–1.00) |
| | **TradeProcessor, CPU** | 41.2% (39.6–42.4) | **29.8%** (29.6–31.9) |
| 101,300 messages/s | **Order → DB p50** | 3.79 ms (3.29–3.85) | **3.30 ms** (3.08–3.39) |
| | Order → DB p99 | 24.10 ms (18.67–32.88) | 19.41 ms (15.80–20.26) |
| | Order → DB p99.9 | 83.10 ms (57.13–117.31) | 68.97 ms (54.16–104.05) |
| | Match → DB p50 | 2.08 ms (1.77–2.15) | 1.73 ms (1.59–1.81) |
| | **TradeProcessor, CPU** | 48.7% (46.1–51.3) | **39.8%** (38.9–43.0) |
| Both, start-up included | PostgreSQL, CPU time | 25.8 s (24.8–26.9) | 23.6 s (23.0–24.5) |
| | Redis, CPU time | 2.24 s (2.21–2.28) | **0.52 s** (0.50–0.55) |
| | Redis, commands | 190,894 (190,204–197,183) | **30,106** (30,084–30,149) |

* **Prices go to Redis at most every 16 ms.** Without a wait for more messages batches became small, and each one sent its prices. Now only the newest price per symbol goes out, about as often as a screen is drawn.
* **The unique index is (`TradeId`, `LogId`)**, not the other way round. `LogId` only changes when the topic is recreated, so comparing it first told PostgreSQL nothing. Existing tables keep their index.
* **The default of `InsertedAt` is PostgreSQL's own C function**, declared `STABLE`, instead of one line of PL/pgSQL around it. Only a superuser may create it. For others the PL/pgSQL version stays.

The two changes in PostgreSQL alone, with four connections that copy 1,600,000 trades, medians of five:

| | Rows / sec | CPU / row |
| :--- | ---: | ---: |
| Before | 830,000 | 4.29 µs |
| Clock without PL/pgSQL | 856,000 | 4.04 µs |
| `TradeId` first in the index | 847,000 | 3.98 µs |
| Both | 887,000 | 3.76 µs |

**What did not help** (three to five runs each): sending trades uncompressed (862,000–921,000 messages/s against 934,000–972,000), sorting a batch by trade ID or time, batches of 20,000 trades, and no row IDs. Splitting batches by partition again used less CPU per row (3.6 against 4.0 µs with three connections) but was not faster.

**What is left** needed a different design, not tuning: much of the remaining cost occurred once per message, in Kafka's client library. The two rounds after it changed that, first for trades and then for orders.

### Eight rounds before: no waiting before sending

**Before** is commit `b3e5847`. Alternating, five runs per version, three for the 16,000,000 messages.

**Latency (`--system … latency`).** Measured for 20 s after 15 s of warm-up.

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | **Order → DB p50** | 4.79 ms (4.55–4.93) | **2.49 ms** (2.42–2.58) |
| | Order → DB p99 | 6.63 ms (6.45–9.90) | 6.40 ms (5.46–7.44) |
| | Order → DB p99.9 | 21.74 ms (15.30–89.32) | 17.04 ms (11.46–28.45) |
| | **Match → DB p50** | 2.33 ms (2.22–2.44) | **1.15 ms** (1.08–1.19) |
| | MarketMaker / engine / TradeProcessor, CPU | 15.0 / 13.9 / 32.8% | 21.3 / 17.7 / 41.8% |
| 101,300 messages/s | **Order → DB p50** | 5.77 ms (5.55–6.00) | **4.22 ms** (3.58–4.28) |
| | Order → DB p99 | 28.23 ms (25.96–35.33) | 25.19 ms (23.14–27.02) |
| | Order → DB p99.9 | 104.43 ms (73.04–113.04) | 80.59 ms (62.45–124.55) |
| | **Match → DB p50** | 3.26 ms (3.00–3.33) | **2.33 ms** (1.99–2.42) |
| | MarketMaker / engine / TradeProcessor, CPU | 26.0 / 24.8 / 43.9% | 41.2 / 39.7 / 47.1% |
| Both, start-up included | Kafka, CPU time | 25.9 s (24.3–27.6) | 38.5 s (37.4–39.2) |
| | PostgreSQL, CPU time | 25.9 s (24.4–28.8) | 27.8 s (26.6–28.4) |

**Full load (`--system … load`).**

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000 | Whole system, messages / sec | 1,224,219 (1,145,950–1,228,535) | 1,182,950 (1,152,416–1,213,533) |
| | Engine, Kafka to Kafka, messages / sec | 2,004,038 (2,001,812–2,015,488) | 2,016,737 (1,917,761–2,054,087) |
| | Kafka to PostgreSQL, trades / sec | 662,566 (623,924–669,842) | 658,764 (639,135–666,082) |
| 4,000,000 | Whole system, messages / sec | 979,955 (935,634–1,041,998) | 954,443 (929,602–963,576) |
| | Engine, Kafka to Kafka, messages / sec | 1,655,527 (1,367,713–1,927,785) | 1,717,396 (1,389,568–1,781,824) |
| | Kafka to PostgreSQL, trades / sec | 615,404 (604,848–642,276) | 610,345 (580,604–633,474) |

* **MarketMaker and the engine send at once** (`linger.ms` 0 instead of 1). Each message passed two such waits on its way. Both programs know when a batch is complete, so the client library has nothing to wait for.
* **The engine hands over up to 4,096 trades at a time**, not 256. This only matters when orders are waiting; otherwise it sends as soon as its queue is empty. Without the wait, every handover wakes the sending thread, and with 256 trades the engine alone lost about 7% in the full load.

**The trade-off:** more and smaller requests. Kafka needs about 45% more CPU time at these loads, the engine and MarketMaker up to 60% more. At full load the median of the whole system is 3% lower in both tests. The ranges overlap, so this may be chance, but a small loss cannot be ruled out. If CPU time matters more than latency, set `LingerMs` back to 1 in the `Program.cs` of the engine and in MarketMaker's `Worker.cs`.

**What did not help:** a wait of 0.1 ms (at 11,300 messages/s the library still waits a full one: 4.4 ms) and only one or two requests on the way at a time.

### Nine rounds before: fewer steps per trade in PostgreSQL

**Before** is commit `5aef2c9`. Alternating, five runs per version unless noted, with the same recorded participants as in "Ten rounds before", so these results can be compared with that section but not with older ones. While the four services work through a waiting log, PostgreSQL used about 1.9 of the 4 CPUs, the engine 0.95 and the TradeProcessor 0.3. The engine did not change; its rows show how much the machine alone varies.

**Full load (`--system … load`).**

| Messages | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| 16,000,000, three runs | **Whole system**, messages / sec | 873,726 (866,146–890,190) | **1,141,252** (1,114,364–1,190,656) |
| | **Kafka to PostgreSQL**, trades / sec | 440,874 (429,875–456,873) | **654,432** (643,275–661,617) |
| | TradeProcessor, CPU time, startup included | 10.2 s (8.9–10.7) | 10.8 s (10.5–11.8) |
| | TradeProcessor, peak memory | 323 MB (320–332) | 320 MB (315–329) |
| | Engine, Kafka to Kafka, messages / sec | 2,019,018 (1,798,846–2,026,983) | 1,932,439 (1,907,501–2,050,609) |
| 4,000,000 | **Whole system**, messages / sec | 776,022 (705,634–786,511) | **931,440** (902,325–964,248) |
| | **Kafka to PostgreSQL**, trades / sec | 400,156 (370,162–431,119) | **576,628** (559,286–608,312) |
| | Engine, Kafka to Kafka, messages / sec | 1,585,901 (1,410,210–1,827,433) | 1,546,966 (1,323,354–1,738,242) |
| | Write-ahead log per trade, one run | 324 bytes | **268 bytes** |

**Latency (`--system … latency`).** Measured for 20 s after 15 s of warm-up.

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s | Order → DB p50 | 4.63 ms (4.50–4.68) | 4.61 ms (4.45–4.77) |
| | Order → DB p99 | 6.14 ms (5.84–6.30) | 6.22 ms (5.80–11.78) |
| | Order → DB p99.9 | 12.69 ms (10.76–17.09) | 15.76 ms (11.27–41.75) |
| | Match → DB p50 | 2.23 ms (2.19–2.32) | 2.25 ms (2.14–2.31) |
| | TradeProcessor, CPU / memory | 30.7% / 155 MB | 30.1% / 151 MB |
| 101,300 messages/s | Order → DB p50 | 5.52 ms (5.44–5.79) | 5.52 ms (5.13–5.76) |
| | Order → DB p99 | 26.16 ms (20.43–51.05) | 20.90 ms (17.07–25.11) |
| | Order → DB p99.9 | 85.46 ms (54.12–129.04) | 80.45 ms (63.22–103.69) |
| | Match → DB p50 | 3.10 ms (3.03–3.31) | 3.00 ms (2.63–3.17) |
| | TradeProcessor, CPU / memory | 40.6% / 147 MB | 41.4% / 150 MB |

**The latency did not measurably change**: the ranges overlap, and rare delays still depend on the disk. The end point also moved a little. `InsertedAt` used to be read before each single row was written; now it is read before the group that the row belongs to, at most 1,000 rows or 64 KB, is written. Neither includes the commit.

**Searches and size**, 2,000,000 made-up trades of three symbols, warm cache, median of five:

| | Before | After |
| :--- | ---: | ---: |
| Newest 50 trades of one symbol | 0.03 ms | 0.03 ms |
| Newest 50 trades of all symbols | 113 ms | **0.02 ms** |
| Count 1% of the time, all symbols | 2.5 ms | 1.5 ms |
| Count 1% of the time, one symbol | **0.6 ms** | 1.1 ms |
| Count all trades of one symbol | **39 ms** | 62 ms |
| Newest 50 trades of a symbol that never traded | **0.01 ms** | 53 ms |
| Table and indexes | 391 MB | 360 MB |

**The trade-off** is in the last searches. The index is sorted by time first, so a search for one symbol also passes the entries of the others. With a time range or a symbol that trades often this is cheap. Without a time limit and with a symbol that rarely trades it reads the whole index, which grows with the table.

What made the difference, tested with four connections that copy 1,600,000 trades and nothing else on the machine, rows per second and PostgreSQL's CPU time per row:

| | Rows / sec | CPU / row |
| :--- | ---: | ---: |
| Before | 556,000–579,000 | 6.2–6.4 µs |
| One index on (`Timestamp`, `Symbol`) | 705,000–710,000 | 4.8–5.0 µs |
| The same, and rows written by the page | 805,000 | 4.4 µs |
| For comparison: only the primary key | 947,000 | 3.4 µs |
| For comparison: no index at all | 1,830,000 | 1.5 µs |

* **One index on (`Timestamp`, `Symbol`)** replaces the one on (`Symbol`, `Timestamp`) and the block range index on the time. New entries always go to its end. Before, every symbol had its own place in the index. The block range index had to be updated by the TradeProcessor every 10 seconds, which is no longer needed.
* **`COPY` writes rows by the page.** PostgreSQL does this only if no column default is `VOLATILE`, which `clock_timestamp()` is. Otherwise it inserts and logs every row on its own, without saying so. The default is now a small function that returns the same clock and is declared `STABLE`. `now()` would be a little faster, but it is the start of the transaction and would make the latency look shorter than it is.

**Safer upgrades.** Schema changes no longer have a time limit. With the usual 30 seconds, building an index on a very large table would have failed at every start. Instances that start at the same time now take turns; three at once were started six times each on new and old tables.

**The benchmark disturbed the database.** It counted all rows twice a second while it waited. It now waits until the table stops growing and then counts once. Both versions above were measured this way, so "Before" is a little higher than in the section below.

**What did not help** (one to three runs each): three, two or six batches at once instead of four, batches of 20,000 trades, no row IDs, and no index deduplication. Splitting batches by partition used about 15% less CPU per row, but was not faster.

### Ten rounds before: the matching thread, with the simulated participants

**Before** is commit `8cf5d6d`. Alternating, six runs per version for the full load, five for everything else unless noted. Unlike in earlier rounds the tests are part of the repository: `--flow` and `--system`.

**The workload is new.** Since MarketMaker simulates participants, the stream looks different: many cancels, small books, three instruments. A run replays a recording, so both versions get the same messages. In 2,000,000 messages there are 649,701 cancels (365,856 of orders still in the book), 721,851 limit, 503,798 market and 124,650 immediate-or-cancel orders, and 834,892 trades. **Do not compare these results with earlier rounds**, which used random orders without cancels.

**In memory (`--flow`).** "Order books" is only the matching. "Matching thread" adds the queue, risk checks, delivery tickets and trade messages, with a publisher that throws them away.

| | Before | After |
| :--- | ---: | ---: |
| Order books, messages / sec | 7,495,263 (7,370,226–8,003,387) | **10,916,214** (10,107,182–12,389,386) |
| Matching thread, messages / sec | 2,512,861 (2,009,058–2,681,225) | **4,153,404** (3,314,518–4,614,172) |
| Allocated / message | 1.0 B | 1.0 B |

One message in the order book, each timed on its own. The clock itself takes about 20 ns, which is included:

| | | Before | After |
| :--- | :--- | ---: | ---: |
| Limit | p50 | 201 ns (196–226) | **99 ns** (80–133) |
| | p99 | 472 ns (461–532) | 383 ns (333–459) |
| | p99.9 | 728 ns (684–927) | 662 ns (575–878) |
| Cancel | p50 | 149 ns (137–185) | **83 ns** (68–105) |
| | p99 | 467 ns (444–560) | 257 ns (235–285) |
| | p99.9 | 683 ns (627–923) | 453 ns (433–556) |
| Market | p50 | 225 ns (223–254) | **131 ns** (108–175) |
| | p99 | 682 ns (658–896) | 670 ns (587–781) |
| Immediate-or-cancel | p50 | 207 ns (203–232) | **106 ns** (86–143) |
| | p99 | 691 ns (685–900) | 661 ns (579–790) |

**Full load (`--system … load`).** The real services with snapshots on work off 4,000,000 waiting messages (1,659,601 trades), first one after the other and then together.

| | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| **Whole system** | Messages / sec | 730,222 (724,244–755,358) | **790,572** (735,307–836,014) |
| Engine, Kafka to Kafka | Messages / sec | 1,500,954 (1,303,356–1,662,483) | 1,551,048 (1,230,235–1,926,474) |
| | CPU time, startup included | 8.1 s (7.3–8.7) | 7.3 s (6.0–8.7) |
| | Peak memory | 386 MB (383–391) | **318 MB** (312–339) |
| TradeProcessor, Kafka to PostgreSQL (unchanged) | Trades / sec | 419,812 (404,612–442,757) | 441,149 (374,888–458,474) |

The TradeProcessor did not change, so its two values show how much the machine alone varies: 5% between the medians. The engine's result in this short run is within that. The whole system was faster in every one of the six pairs, by 1 to 14%.

**Long run, 16,000,000 messages** (6,640,044 trades). Three runs per version, first the new one and then the old one, not alternating:

| | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| **Whole system** | Messages / sec | 725,926 (680,543–762,707) | **846,789** (825,125–851,444) |
| **Engine**, Kafka to Kafka | Messages / sec | 1,615,792 (1,584,204–1,683,172) | **1,965,850** (1,950,941–2,147,013) |
| | CPU time, startup included | 24.7 s (24.4–25.9) | 20.8 s (18.7–21.6) |
| | Peak memory | 397 MB (392–400) | 329 MB (320–339) |
| TradeProcessor (unchanged) | Trades / sec | 391,332 (385,509–404,700) | 407,190 (386,476–425,254) |

In the short run the engine is busy for less than three seconds, and much of that is the compiler. Here the ranges no longer overlap.

**Latency (`--system … latency`).** The real services, measured for 20 s after 15 s of warm-up. Both versions got the load from the new MarketMaker, see below.

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 11,300 messages/s, 4,600 trades/s | Order → DB p50 | 4.53 ms (4.38–4.78) | 4.53 ms (4.37–4.62) |
| | Order → DB p99 | 6.27 ms (5.59–16.41) | 6.00 ms (5.68–6.58) |
| | Order → DB p99.9 | 19.30 ms (13.08–32.56) | 15.14 ms (13.24–20.61) |
| | Match → DB p50 | 2.21 ms (2.10–2.35) | 2.21 ms (2.13–2.31) |
| | Engine, CPU / memory | 12.7% / 209 MB | 12.7% / **138 MB** |
| 101,300 messages/s, 44,000 trades/s | Order → DB p50 | 5.75 ms (5.41–6.02) | 5.54 ms (5.21–6.19) |
| | Order → DB p99 | 33.48 ms (19.43–61.97) | 23.02 ms (17.28–38.65) |
| | Order → DB p99.9 | 102.21 ms (67.74–112.27) | 67.11 ms (53.28–77.92) |
| | Match → DB p50 | 3.23 ms (3.00–3.43) | 3.09 ms (2.81–3.56) |
| | Engine, CPU / memory | 25.1% / 211 MB | 22.1% / **143 MB** |

**The latency did not measurably change**: the ranges overlap. It consists of Kafka's and PostgreSQL's work, and rare delays depend on the disk, as described below.

**Older tests, for regressions.**

| | Before | After |
| :--- | ---: | ---: |
| Internal pipeline (`--real`), orders / sec, five runs | 791,476 (782,137–957,780) | **1,196,444** (899,538–1,248,813) |
| Tick-to-trade (`--hft`), 1,000,000 resting orders, orders / sec, eleven runs | 4.09 M (3.82–4.64) | 3.93 M (2.30–4.45) |
| `--hft` p50 of 1,000-order batch averages | 238 ns (207–252) | 246 ns (218–429) |
| `--hft` p99 | 345 ns (292–375) | 363 ns (336–559) |
| `MatchOrders` (BenchmarkDotNet, 1,000 orders), one run | 35.3 ± 1.4 ns | 37.0 ± 1.2 ns |

With 1,000,000 resting orders the new version is not faster, and four of its eleven runs were clearly slower, in whole or in part. The table is then as large as before, and reserving all of its sizes takes twice the address space. The slow runs also occur in single passes with all optimizations compiled from the start, so it is not the compiler; where the memory ends up is the likely cause, but this was not proven. The engine allows 500,000 resting orders per instrument by default, and the simulated books are far smaller. `--hft` now runs once before it measures. Until then about a third of its result showed code that was not fully compiled yet, so its earlier figures are too low.

What made the difference:

* **The table of order IDs starts with 1,024 entries and doubles.** It was sized for the largest possible book, and entries are spread over it at random, so nearly every look-up waited for main memory. Growing moves eight entries with every new order, so there is no pause.
* **Finished orders are found through one byte each.** Nearly every look-up there is for a new order, and reading the byte is enough to answer it.
* **The hash of an order ID is computed once**, not once per table.
* **The matching loop calls no delegates.** Its receiver is a struct that the compiler builds into the loop, which also saves two copies of every trade.
* **The clock is read only for orders that trade**, once per order. All fills of an order still share one time.
* **Threads no longer write next to what others read.** The positions of the consumer and the matching thread shared a cache line, and an order without trades is now completed without an atomic operation.

**MarketMaker sent less than configured.** The clock behind .NET's timers advanced in steps of about 4 ms on this machine, and ticks in between were lost. With an interval of 1 ms it sent 2,807 messages/s instead of 10,000 and 25,252 instead of 100,000. It now looks at a precise clock and sends every batch that is due. Batches are filled with whole rounds of all three instruments, which is why 10,000 become 11,300.

**What did not help:** sorting each batch by symbol before it goes to PostgreSQL (607,000–618,000 rows/s before, 582,000–615,000 after, four runs each) and the "C" collation for the index on symbol and time (580,000–628,000). PostgreSQL remains the largest user of the four CPUs in the whole system and the next limit.

### Eleven rounds before: rare delays, start-up and long runs

**Before** is commit `1d5e816`. Five runs per version (ten for the whole system), alternating. The scripts are not part of the repository.

**Latency, order → DB.** The four real services with snapshots on. At 100,000 orders/s the measurement of 25 s starts after 40 s, when 500,000 orders rest in the book, its maximum.

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 100,000 orders/s | p50 | 7.15 ms (6.55–7.83) | 6.84 ms (6.60–7.20) |
| | p99 | 16.23 ms (13.14–22.76) | **10.69 ms** (8.99–13.61) |
| | p99.9 | 28.61 ms (21.22–44.56) | 37.02 ms (12.64–134.42) |
| | Worst order of a second, median | 25 ms (20–25) | **10 ms** (10–11) |
| | Engine, CPU % of a core | 21.7 (19.0–23.0) | 18.0 (17.3–19.6) |
| 10,000 orders/s | p50 | 4.96 ms (4.74–5.12) | 4.77 ms (4.71–5.03) |
| | p99 | 6.93 ms (6.48–7.66) | 6.64 ms (6.41–7.28) |
| | p99.9 | 15.23 ms (7.64–25.04) | 11.38 ms (7.46–22.20) |

**Full load, 4,000,000 waiting orders.**

| | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| Engine, snapshots on | Orders / sec | 1,085,482 (1,018,589–1,148,435) | **1,336,898** (1,275,510–1,459,321) |
| | CPU time, startup included | 9.2 s (8.6–9.6) | 7.7 s (7.0–8.0) |
| | Peak memory | 476 MB (468–484) | 474 MB (461–478) |
| Engine, snapshots off | Orders / sec | 1,248,439 (1,216,915–1,267,829) | 1,257,071 (1,252,348–1,347,709) |
| Whole system, snapshots off | Orders / sec | 737,184 (653,011–774,982) | 723,850 (680,026–777,313) |

**Long run.** One run per version, four minutes at 100,000 orders/s, then `kill -9` for the engine. The p99 of the single minutes was 27–50 ms before and 13–23 ms after, the p99.9 119–227 ms and 58–86 ms. Memory stayed the same from the second minute on (engine about 210 MB, TradeProcessor about 155 MB). After the kill trades arrived without delay again after 2.3 s before and 3.1 s after; both versions stored more than 10,700,000 trades, each exactly once.

**Start and stop.** From starting the process until it works: engine 1.3 s with 500,000 orders in its snapshot, TradeProcessor 1.8 s, Gateway 0.5 s. All stop in less than 0.4 s. Nothing was changed here.

What made the difference:

* **A snapshot no longer stops the engine.** It used to write the whole book into a buffer in one go, about 6 ms for 500,000 orders in isolation and longer under load. Now it notes where every price level begins and then copies 256 orders after each processed one. An order that changes before it was copied is copied first, so the snapshot still shows one moment. The longest pause in isolation is about 0.1 ms.
* **Snapshots are written every 5 seconds or 1,000,000 orders**, not every 100,000. At 100,000 orders/s that was a file of 17 MB every second. The price: after a crash at the highest rates up to a million orders are replayed instead of a hundred thousand, which takes about a second.
* **The TradeProcessor updates the index on the time itself, every 10 seconds.** Since the previous round PostgreSQL was asked to do this. Above roughly 10,000 trades/s it fell behind and wrote a line into its log for every part it missed, 20 per second in this test.

**What limits p99.9 is the disk.** Every 15 to 30 seconds PostgreSQL waited up to 140 ms for its log to reach the disk, mostly while the operating system wrote 150 to 250 MB of collected data. The same disk needed at most 18 ms without load. Letting Kafka (`log.flush.interval.ms`) or PostgreSQL (`backend_flush_after`) write out earlier did not help in one run each. With the log in memory, an experiment that would lose data in a power failure, p99.9 was 12.9 ms (12.1–31.9, three runs) and the whole system reached 724,000 orders/s (713,000–779,000), no clear gain. A separate fast disk for PostgreSQL's log is therefore the next step for rare delays, and more CPU cores for the throughput.

**Follow-up: what else was tried** on this version, without changing the code:

| Attempt | Result |
| :--- | :--- |
| Longer test, 16,000,000 orders, room for 2,500,000 resting ones | The whole system sustains **904,821** orders/s (840,204–906,428, five runs). The usual 4,000,000 orders take about five seconds, and much of that is start-up |
| `vm.dirty_background_bytes` = 16 MB, with `min_wal_size` = 4 GB in both | p99.9 at 100,000 orders/s 63 → **35 ms** (44–162 and 13–52, eight runs each). See the README |
| The same without `min_wal_size` | 75 → 55 ms (43–183 and 27–199, five runs each), not clear |
| No profile-guided optimization (`TieredPGO`) | About 5% faster in the short test (802,000 against 763,000 orders/s, five runs), 892,000 instead of 905,000 orders/s in the long one (five runs). Left on |
| Index pages filled to 100% instead of 90% | 737,000 against 763,000 orders/s in the short test (five runs), no gain |

Measured by control group, PostgreSQL's files made up about 80% of the data waiting to be written, Kafka's about 20%.

**A full book.** (No longer the case: MarketMaker now simulates participants that cancel their orders.) MarketMaker never cancels, so its orders at the outer prices pile up. After about 45 s at 100,000 orders/s, or, by calculation, 7 minutes at the default load, the book holds its maximum of 500,000 orders, and about 12% of the orders are rejected from then on. The system keeps running, but this is a property of the generator to keep in mind.

### Twelve rounds before: a smaller index on the time

**Before** is commit `4abb03e`. Alternating, five runs per version, ten for the whole system. The scripts are not part of the repository; the tests are the same as in "All services, thirteen rounds before".

| | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| **Whole system** | Orders / sec | 646,342 (526,206–694,673) | **704,351** (565,112–763,238) |
| TradeProcessor, Kafka to PostgreSQL | Trades / sec | 387,402 (382,489–422,966) | **459,992** (396,392–472,314) |
| | Write-ahead log | 725 MB | **581 MB** |
| | CPU time, startup included | 5.3 s (5.0–6.2) | 5.5 s (5.1–6.2) |
| | Peak memory | 337 MB (334–340) | 333 MB (332–341) |
| Index on the time, 2,000,000 trades | Size | 43 MB | **48 KB** |
| Order → DB at 10,000 orders/s | p50 | 5.15 ms (4.64–5.31) | 5.01 ms (4.72–5.18) |
| | p95 | 7.40 ms (6.45–8.27) | 6.95 ms (6.78–7.71) |
| | p99 | 10.83 ms (10.10–14.68) | 11.56 ms (10.45–11.92) |
| Trade → DB at 10,000 orders/s | p50 | 2.56 ms (2.26–2.67) | 2.49 ms (2.32–2.59) |
| | p99 | 6.43 ms (6.18–8.00) | 6.45 ms (5.57–7.32) |
| TradeProcessor at 10,000 orders/s | CPU, % of a core | 15.6 (13.5–16.8) | 15.2 (14.2–16.7) |
| | Memory (RSS) | 165 MB (161–169) | 161 MB (159–170) |

The machine's speed changed between runs, which is why the ranges of the whole system overlap. Within each pair of neighbouring runs the new version was between 1% slower and 19% faster, 9% faster in the median.

PostgreSQL wrote three B-tree indexes for every trade. Trades arrive almost in time order, so a block range index (BRIN) on `Timestamp` does the work of one of them: it stores the lowest and highest time of every 32 pages.

| Query on 2,000,000 trades of one symbol, warm cache | B-tree | BRIN |
| :--- | ---: | ---: |
| Count a time range of 20,000 trades | 1.7 ms | 1.7 ms |
| Newest 50 trades of all symbols | 0.2 ms | **144 ms** |
| Newest 50 of all symbols, limited to the last 1% of the time | 0.3 ms | 5.9 ms |

**The trade-off:** a BRIN index cannot sort, so the newest trades of all symbols without a time limit need the whole table, and this gets slower as the table grows. Nothing in this repository runs that query. Searches for one symbol use the index on symbol and time as before.

What did not help, in one to three runs each: turning off index deduplication, the "C" collation for symbols, no row IDs, `now()` instead of `clock_timestamp()`, batches of 20,000 or 30,000 trades, and three or six batches at once instead of four.

**What is left: the index on symbol and time.** Without it as well the whole system reached 791,000 orders/s (769,000–852,000, three runs), against 721,000 (681,000–732,000) in the neighbouring runs. Then every search by symbol reads the whole table, so it is kept.

### All services, thirteen rounds before

**Before** is commit `12ffb14`. Five runs per version, alternating. The scripts are not part of the repository.

**Constant load.** The four real services at the default 10,000 orders/s (about 4,500 trades/s), measured for 15 s after 20 s of warm-up. No traces are exported, no browser is connected.

| Service | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| MarketMaker | CPU, % of a core | 10.1 (9.6–11.8) | **6.6** (6.3–6.8) |
| | Memory (RSS) | 210 MB (209–210) | **78 MB** (78–79) |
| | Allocated | 11,818 KB/s (11,817–11,826) | **31 KB/s** (31–35) |
| TradeProcessor | CPU, % of a core | 14.9 (14.1–17.2) | 14.1 (13.6–14.5) |
| | Memory (RSS) | 173 MB (169–180) | 159 MB (154–161) |
| | Allocated | 854 KB/s (820–857) | 508 KB/s (503–532) |
| MatchingEngine | CPU, % of a core | 8.6 (8.3–10.0) | 8.6 (8.4–9.2) |
| | Memory (RSS) | 153 MB (152–154) | 152 MB (151–152) |
| | Allocated | 35 KB/s (35–38) | 35 KB/s (35–45) |
| Gateway | CPU, % of a core | 5.6 (5.2–6.2) | 5.4 (5.2–5.6) |
| | Memory (RSS) | 103 MB (102–103) | 102 MB (102–102) |
| | Allocated | 80 KB/s (77–81) | 76 KB/s (75–82) |
| Order → DB | p50 | 8.90 ms (8.61–9.31) | **4.75 ms** (4.65–5.08) |
| | p95 | 11.25 ms (10.14–12.63) | 6.87 ms (6.68–7.61) |
| | p99 | 16.06 ms (15.03–17.55) | 11.20 ms (10.31–12.53) |
| Trade → DB | p50 | 2.42 ms (2.29–2.71) | 2.33 ms (2.28–2.53) |
| | p99 | 6.76 ms (6.16–8.92) | 6.45 ms (6.12–8.10) |

Order → DB starts at the creation time in the newer order's ID, which has a resolution of 1 ms.

**Full load.** Each service alone works off a waiting topic: 4,000,000 orders (1,779,066 trades) or 2,000,000 trades. The generator runs without its throttle. "Whole system" is the engine and the TradeProcessor together, from the first match to the last stored row.

| | Metric | Before | After |
| :--- | :--- | ---: | ---: |
| Engine, Kafka to Kafka | Orders / sec | 1,127,396 (1,084,305–1,181,684) | **1,353,638** (1,277,547–1,462,523) |
| | CPU time, startup included | 9.4 s (9.0–9.5) | **7.1 s** (6.5–7.3) |
| | Peak memory | 551 MB (512–560) | **443 MB** (438–450) |
| TradeProcessor, Kafka to PostgreSQL | Trades / sec | 372,983 (336,499–396,640) | 397,852 (373,399–424,622) |
| | Peak memory | 492 MB (488–496) | **338 MB** (335–342) |
| MarketMaker | Orders / sec | 230,274 (225,703–235,693) | **1,831,140** (1,793,882–1,886,587) |
| | Allocated / order | about 1,400 B | about 0.02 B |
| | Peak memory | 223 MB (220–225) | 283 MB (271–323) |
| **Whole system** | Orders / sec | 620,130 (608,097–634,664) | 620,600 (605,959–655,631) |

What made the difference:

* **MarketMaker uses the same producer as the engine**: orders are encoded in place and handed to librdkafka in batches. At full speed it now fills its send buffer, so its peak memory is higher there. It also waits 1 ms instead of 5 ms for further orders, which accounts for the lower order latency.
* **Consumers read 100,000 messages ahead instead of 500,000.** That was only needed because librdkafka pauses for a second when its buffer is full, and this pause has been 1 ms for a while. In the engine 50,000 was about as fast.
* **No traces are created when nothing exports them.** Before, every order in Development and every database command got one, and trace headers travelled through Kafka. With an exporter and the 1% sampling of production, MarketMaker still allocates about 500 bytes per order, because .NET creates an object for traces that are not sampled as well (4.1 MB/s, one run).

What did not help, in two runs each or fewer: workstation instead of server garbage collection in the TradeProcessor, and turning off information logs.

**What limits the system now is PostgreSQL.** Together with the engine it stores about 276,000 trades/s on these four vCPUs, and none of the changes above touches that. The TradeProcessor's CPU time at the default load is spread over many small database commits, without a single dominant cost.

### Kafka to Kafka, earlier rounds

2,000,000 EURUSD orders at three prices are read from Kafka and matched, and 888,389 trades are written back. Timing starts after the first 10% and ends when the last order is processed. **Before** is commit `8101048`. Five runs per version, alternating. The harness is a throwaway project and not part of the repository.

| Metric | Before | After |
| :--- | ---: | ---: |
| Orders / sec | 471,597 (447,905–480,420) | **1,022,655** (914,341–1,068,187) |
| Allocated bytes / order | 178 | 0.3 |
| Gen0 collections | 20 (17–55) | 0 (0–1) |
| Total GC pause | 83 ms (59–90) | 0 ms (0–6) |
| CPU time / order | 4.75 µs | 2.13 µs |

After the gRPC changes both versions were compared again with another data set (8,000,000 orders, every second one trades): 1,257,818 orders/s (1,221,676–1,388,049) before and 1,225,266 (1,196,272–1,249,320) after. The ranges overlap.

With snapshots enabled, the new version reaches 1,126,215 orders/s (930,468–1,146,668, three runs) and allocates 7.7 bytes per order.

What made the difference:

* Trades are encoded into reused memory and passed to librdkafka in batches. The managed client created about 400 bytes of objects per trade and called into the library for each one.
* Orders are taken from librdkafka in batches of up to 256.
* Queue entries became smaller, and delivery confirmations are counted without locks.
* Runtime-async is enabled for all projects. Its effect was not measured separately.

### gRPC orders (`--grpc`)

Orders go through the real MatchingEngine service over TLS: they are validated, rate limited, written to Kafka, read back, executed and only then acknowledged. A round trip therefore contains two passes through the broker. Four streams, at most 8,192 orders in flight each, every second order trades. The client runs on the same four vCPUs. **Before** is commit `2b4adf5`. Five runs per version, alternating, tracing off as for the 99% of streams that production does not sample.

| Metric | Before | After |
| :--- | ---: | ---: |
| One order per message, orders / sec | 117,886 (108,511–127,639) | 125,125 (112,496–135,243) |
| 100 orders per message, orders / sec | not available | **770,350** (744,795–840,798) |
| 10,000 orders/s, p50 | 1.57 ms (1.33–1.65) | 1.46 ms (1.22–1.56) |
| 10,000 orders/s, p95 | 3.39 ms (2.98–3.69) | 2.64 ms (2.35–2.92) |
| 10,000 orders/s, p99 | 4.88 ms (4.56–5.21) | 4.48 ms (3.78–4.66) |
| One order in flight, p50 | 0.77 ms (0.69–0.81) | 0.74 ms (0.69–0.83) |
| One order in flight, p99 | 1.08 ms (0.92–1.24) | 1.11 ms (0.94–1.42) |

What changed, and what it brought:

* **Orders are passed to librdkafka in batches** and encoded in place, like trades. This was the largest cost inside the service, but not for the whole stream: only the p95 improved clearly. The throughput ranges overlap.
* **`StreamOrderBatches` accepts many orders per message.** This is where the large gain comes from. With one order per message, HTTP/2, TLS and gRPC do their work once per order, and no change behind them can avoid that.
* **The table of orders that wait for an acknowledgement has eight locks instead of one.** In three runs each, batches went from 621,000 to 739,000 orders/s.

**Repeated on 2026-12-26** with commit `d0451fc`, two runs: 157,085 and 148,955 orders/s with one order per message, 1,380,455 and 1,291,874 with 100. Most of the difference comes from several orders sharing a Kafka message. At 10,000 orders/s p50 was 1.21 and 1.16 ms, p95 2.05 and 1.92 ms.

**The latest figures** are in [two rounds before](#two-rounds-before-no-waiting-for-the-disk-fewer-locks-for-grpc).

The runs above use an engine and a broker that are already running (`--grpc https://localhost:17443`). Without an address the benchmark starts the whole system, including PostgreSQL, on the same four vCPUs. One such run reached 93,000 orders/s with single orders and 425,000 with batches.

### Kafka to PostgreSQL

The real TradeProcessor service stores 2,000,000 trades that already wait in the `trades` topic. The rate is the row count divided by the time between the first and the last `InsertedAt`. PostgreSQL has AppHost's settings. **Before** is commit `1aa7afb`. Five runs per version, alternating; every run stored each trade exactly once. The script is not part of the repository.

| Metric | Before | After |
| :--- | ---: | ---: |
| Trades / sec | 336,779 (325,228–350,193) | **398,718** (376,909–412,122) |
| CPU time of the service, startup included | 5.1 s (5.0–5.7) | 5.6 s (5.0–6.4) |
| Write-ahead log | 867 MB | 725 MB |

**One index less.** PostgreSQL maintained four indexes for every trade, and parallel batches waited for each other at the last page of each. The primary key on `Id` was used by no query. Now the unique index on (`LogId`, `TradeId`), which rejects repeats, is the primary key as well. Existing tables are converted at startup without being rewritten, unless a foreign key or a view depends on the old key. Searching by `Id` alone now reads the whole table.

The service uses slightly more CPU time because it warms up at startup.

### From the match to PostgreSQL

The real MatchingEngine and TradeProcessor services, tracing off. The latency is `InsertedAt` minus the time of the match and excludes the commit. Every second order trades. **Before** is commit `1aa7afb`. Five runs per version, alternating, each with freshly started services: first the burst, then the steady loads. The script is not part of the repository.

| Load | | Before | After |
| :--- | :--- | ---: | ---: |
| 1,000 orders/s | p50 | 4.86 ms (4.49–6.68) | **2.08 ms** (1.98–2.13) |
| | p95 | 7.06 ms (6.51–12.41) | 3.48 ms (2.57–3.94) |
| | p99 | 9.00 ms (8.38–23.24) | 5.21 ms (4.10–5.89) |
| About 10,000 orders/s | p50 | 3.91 ms (3.84–4.05) | **1.98 ms** (1.93–2.03) |
| | p95 | 6.97 ms (6.70–7.25) | 3.88 ms (3.38–5.35) |
| | p99 | 9.72 ms (7.94–10.17) | 6.43 ms (5.33–8.75) |
| First burst of 50,000 orders | p50 | 62 ms (48–82) | 44 ms (40–48) |
| | p95 | 97 ms (83–104) | 66 ms (59–78) |

* **Trades wait at most 1 ms for others before they are sent**, instead of 5 ms (`linger.ms`). Under load batches fill up sooner anyway: the engine worked off 4,000,000 waiting orders at about 1.17 million per second with either value (two runs each). No waiting at all gave a p50 of 1.3 ms but a higher p95 in the only run made, so 1 ms is used.
* **The TradeProcessor warms up.** At startup it copies a few batches into temporary tables, which are dropped again. This opens the four connections and gets the code compiled before the first trade arrives, and matters only for the first burst.

### Kafka to PostgreSQL, the round before

The real TradeProcessor service stores 2,000,000 trades that already wait in the `trades` topic. The rate is the row count divided by the time between the first and the last `InsertedAt`. **Before** is commit `e05146b`. Five runs per version, alternating; every run stored each trade exactly once. The script is not part of the repository.

| Metric | Before | After, PostgreSQL defaults | After, with AppHost's settings |
| :--- | ---: | ---: | ---: |
| Trades / sec | 181,218 (174,327–187,005) | 214,500 (187,863–225,471) | **315,117** (294,166–322,350) |
| CPU time of the service, startup included | 11.0 s (10.5–11.8) | 5.7 s (5.4–6.9) | 5.9 s (5.9–6.1) |
| Peak memory (RSS) | 486 MB (485–491) | 490 MB (487–495) | 493 MB (486–493) |

What made the difference:

* **A batch is encoded into one buffer and sent as a whole.** Handing every value to the driver took almost half of the service's CPU time.
* **PostgreSQL has room to work.** `wal_buffers=64MB` alone added about 18% in five alternating rounds, because parallel batches no longer wait for log space. With `max_wal_size=4GB` there are fewer checkpoints, after which whole pages are logged. `shared_buffers` is 512 MB; 1 GB was not faster. `wal_compression` brought nothing and is left off. Commits still wait for the disk.
* **Connections take row IDs in blocks of 1,000** instead of meeting at the sequence for every row. With tuned settings this added about 11% in three rounds.
* **Up to four batches are stored at once.** In two rounds each, two reached about 284,000 trades/s and four 376,000, against 347,000 for three (measured without the index described below). A fifth added nothing.

**The index on the time, replaced since.** `IX_Trades_Timestamp` cost about 15% of the rate in this round: without it the same setup stored 372,000 trades/s instead of 318,000 (medians of three). It was kept then, because dropping it is a trade-off. On PostgreSQL 18 a search for a time range is as fast through the index on symbol and time (1.8 ms instead of 1.3 ms for 10,000 of 2,000,000 trades). "The newest 100 trades of all symbols" would take 160 ms instead of 0.1 ms and get slower as the table grows. Nothing in this repository runs that query.

### Kafka to PostgreSQL, two rounds before

The real TradeProcessor service stores 2,000,000 trades that already wait in the `trades` topic. The rate is the row count divided by the time between the first and the last `InsertedAt`. **Before** is commit `683c479`. Five runs per version, alternating; every run stored each trade exactly once. The script is not part of the repository.

| Metric | Before | After |
| :--- | ---: | ---: |
| Trades / sec | 115,050 (109,943–117,599) | **200,936** (197,727–214,585) |
| Peak memory (RSS) | 604 MB (602–608) | 494 MB (488–496) |
| CPU time of the service, startup included | 9.8 s (9.6–10.0) | 10.9 s (9.9–11.1) |

What made the difference:

* **Batches are copied straight into the table.** Before, every batch went through a temporary staging table so that repeats could be skipped, which wrote each trade twice. The staging table is now only used while a batch holds repeats, as after a crash. This alone gave about 168,000 trades/s.
* **Up to three full batches are stored at once.** In four alternating rounds one batch at a time reached 176,000 trades/s, two 193,000 and three 204,000. Four were slower than three in the only run made.
* **The queue in front of the database is shorter**, 40,000 trades instead of 500,000. The Kafka client already buffers up to 500,000 messages.

What was left then was mostly PostgreSQL maintaining four indexes and writing its log.

### End to end (`--e2e`)

50,000 orders (25,000 trades) through Kafka, engine, Kafka, TradeProcessor and PostgreSQL, all of which have just started. Five runs per version, alternating, all trades persisted. **Before** is commit `4abb03e`.

| Metric | Before | After |
| :--- | ---: | ---: |
| Orders / sec | 94,103 (88,855–105,265) | 100,188 (71,966–113,875) |
| Trade → DB p50 | 87 ms (81–121) | 116 ms (95–166) |
| Trade → DB p95 | 141 ms (92–190) | 134 ms (119–238) |
| Trade → DB p99 | 143 ms (96–191) | 140 ms (120–242) |

**No measurable change.** This test mostly shows how fast freshly started processes get going, and its results scatter widely.

### End to end, the round before

50,000 orders (25,000 trades) through Kafka, engine, Kafka, TradeProcessor and PostgreSQL. Five runs per version, alternating, all trades persisted. **Before** is commit `1aa7afb`.

| Metric | Before | After |
| :--- | ---: | ---: |
| Orders / sec | 98,248 (76,505–107,366) | 101,395 (91,103–109,872) |
| Total time | 0.51 s (0.47–0.65) | 0.49 s (0.46–0.55) |
| Trade → DB p50 | 103 ms (91–136) | 104 ms (81–127) |
| Trade → DB p95 | 157 ms (120–233) | 121 ms (99–157) |
| Trade → DB p99 | 162 ms (128–238) | 133 ms (101–160) |

**No measurable change in throughput**: the ranges overlap. More than half of the time is the client sending the orders, in a process that has just started. Both versions are far above the earlier rounds below because the benchmark now checks for completion every 20 ms. It used to check every 200 ms, which added up to that much to a run of half a second. Do not compare the two.

### End to end, two rounds before

50,000 orders (25,000 trades) through Kafka, engine, Kafka, TradeProcessor and PostgreSQL. Five runs per version, alternating, all trades persisted. **Before** is commit `e05146b`.

| Metric | Before | After |
| :--- | ---: | ---: |
| Orders / sec | 63,966 (53,131–73,108) | 71,342 (53,213–75,494) |
| Total time | 0.78 s (0.68–0.94) | 0.70 s (0.66–0.94) |
| Trade → DB p50 | 192 ms (108–208) | 134 ms (115–206) |
| Trade → DB p95 | 239 ms (175–275) | 164 ms (143–294) |
| Trade → DB p99 | 244 ms (181–286) | 168 ms (145–302) |

The medians improved, but the ranges overlap: the burst is over before the services have warmed up.

### End to end, earlier rounds

50,000 orders (25,000 trades) through Kafka, engine, Kafka, TradeProcessor and PostgreSQL. Five runs per version, alternating, all trades persisted. **Before** is commit `683c479`.

| Metric | Before | After |
| :--- | ---: | ---: |
| Orders / sec | 69,142 (44,559–74,088) | 64,223 (54,567–68,170) |
| Total time | 0.72 s (0.67–1.12) | 0.78 s (0.73–0.92) |
| Trade → DB p50 | 192 ms (127–232) | 187 ms (140–216) |
| Trade → DB p95 | 229 ms (174–307) | 256 ms (200–263) |
| Trade → DB p99 | 235 ms (184–321) | 261 ms (207–271) |

Measured again after the gRPC changes, which do not touch this path: 57,254 orders/s (49,870–68,547), 0.87 s, p50 204 ms, p95 260 ms, p99 263 ms (five runs, next to a second, idle broker).

The PostgreSQL changes brought no gain here. The burst is only three batches of trades, the services have just started, and completion is checked every 200 ms, so the ranges overlap. In an earlier session on another container of the same type, commit `683c479` reached 52,992 orders/s (45,866–56,255).

`InsertedAt` is now stamped while the rows are copied into the table instead of in a second statement after the copy, so the "after" latencies leave out slightly more of the time up to the commit.

The version before that, commit `8101048`, did not finish this benchmark: in each of four runs it had persisted about 12,000 of 25,000 trades after 45 seconds. Two defects were behind this, and both are fixed:

* **Trace headers piled up.** Messages without a trace shared one empty header list. The tracing wrapper that Aspire puts around the producer adds its header to the list it is given, so the list grew by one entry per trade and was sent with every trade. The engine reached 10 GB of memory. This benchmark traces every message; with the 1% sampling used in production the list would grow more slowly.
* **The first large batch waited for the compiler.** When the loop that writes rows became hot, the JIT compiled the whole surrounding async method on the spot. That took 2.6 s before and 7.1 s with runtime-async. The loops are now small separate methods.

### In memory

| Level | What is measured | Result | Runs |
| :--- | :--- | ---: | ---: |
| **0. Tick-to-trade** (`--hft`) | Risk check + match, 1,000,000 resting orders | 3.54 M orders/s (3.48–3.57) | 5 |
| | p50 / p90 / p99 of 1,000-order batch averages | 252 / 391 / 446 ns | 5 |
| | Risk check alone, mean | 12.7 ns (12.3–12.9) | 5 |
| **Engine thread** | Alternating orders at one price | 1.80 M orders/s (1.67–1.96) | 9 |
| | Random sides, three prices | 1.67 M orders/s (1.55–1.88) | 9 |
| **2. Internal pipeline** (`--real`) | Protobuf decode + queue + engine thread, 500,000 orders | 784,000 orders/s (773,000–832,000) | 5 |

The order book itself did not change in this round, and the matching thread alone is as fast as before within the noise. No core is pinned on Linux in the tick-to-trade benchmark.

### BenchmarkDotNet

| Benchmark | Mean | Allocated |
| :--- | ---: | ---: |
| `MatchingBenchmark.MatchOrders`, per order | 35.1 ns | 0 |
| `OrderBook` full match, 10,000 orders | 568 µs | 88 B |
| `OrderBook` full match, 100,000 orders | 9,191 µs | 88 B |
| `OrderPool` rent and return, 100,000 | 249 µs | 0 |
| Heap allocation baseline, 100,000 | 3,368 µs | 4.0 MB |
| `XorShift64.Next` | 2.24 ns | 0 |
| `Random.Shared.Next` | 3.37 ns | 0 |
| Gateway span parsing | 25.9 ns | 0 |
| `string.Split` baseline | 56.2 ns | 112 B |

`MatchOrders` now uses a book sized for its 1,000 orders. It clears the book in every round, and since the book also remembers finished orders, clearing one sized for 100,000 took ten times longer than the matching (380 ns per order in total).

---

## Previous step: Kafka to Kafka, before and after the log-based engine (2026-12-24)

Measured in an earlier cloud container (4 vCPUs, Intel Xeon, 2.60 GHz, Linux, .NET 11.0.1) that also ran the single Kafka broker. **Before** is commit `7cb36a1`. The `orders` topic holds 2,000,000 EURUSD orders at three prices, which produce 888,389 trades. Timing starts after the first 10% and ends when the last order is processed. The versions alternated. The harness is a throwaway project and not part of the repository.

| Metric | Before | After |
| :--- | ---: | ---: |
| Orders / sec, median of three (range) | 165,555 (161,315–167,388) | **433,147** (388,842–476,861) |
| Orders / sec with snapshots, one run | 166,202 | 412,244 |
| Allocated bytes / order | 1,047 | 176 |
| Total GC pause, median | 515 ms | 117 ms |
| CPU time / order | 7.1 µs | 4.9 µs |

* **Before**, the consumer's read-ahead defaults were the limit: the same client without any engine also read 167,000 messages/s, and 936,000 with larger buffers.
* **After it**, the matching thread was the limit. It also serialized trades and handed them to the Kafka client.
* The remaining allocation was the Kafka client's delivery report for each trade.

Matching thread alone, fed from memory with 1,500,000 orders per round and a stub producer, two processes of four rounds each: 0 bytes per order in both versions after warm-up. The machine was too noisy for a precise ratio: random prices gave 0.53–1.17 M/s before and 0.93–1.53 M/s after.

**One part became slower.** Remembering finished orders, which stops a resent order from trading twice, costs the order book extra memory accesses: filling a resting order took about 255 ns against 205 ns before in the quieter runs. `Engine:CompletedOrderWindow=0` removes the cost and the protection.

---

## Laptop results (2026-11-29)

> **Environment:** Intel Core i7-12700H (14C/20T, 31.8 GB) | Windows 11 Pro (build 26300) | .NET SDK 11.0.100, runtime 11.0.0 | Docker Engine 29.9.3  
> **Runner:** BenchmarkDotNet 0.16.0-preview.2, in-process Aspire 17 end-to-end harness (`Aspire.Hosting.Testing`), `Stopwatch` harnesses  
> **Measured:** 2026-11-29, Release

### How these numbers were taken

* One benchmark process at a time, on a laptop on AC power with the Windows "Balanced" plan. The machine was idle when the run started.
* .NET 11 was compared with .NET 10 on the same machine. The two versions alternated run by run, except BenchmarkDotNet, which ran all of .NET 11 and then all of .NET 10.
* No core pinning, except in the tick-to-trade benchmark, which pins its own thread. This CPU mixes performance and efficiency cores, which adds run-to-run variance.
* Repeated runs are reported as **median (min–max)**.
* These are single-machine figures with one local Kafka broker. They do not predict production performance.

---

## ⚡ Summary (.NET 11)

| Level | What is measured | Throughput | Runs |
| :--- | :--- | :--- | ---: |
| **0. Tick-to-trade** | Risk check + order book match + callback, one pinned core | **14.6 M orders/s** (13.0–15.4) | 5 |
| **1. Order book** (BenchmarkDotNet) | 1,000 mixed-price orders against the book | **33 ns / order**, no allocation | BDN |
| **Engine thread** | Dedicated matching thread fed from memory, stub producer | **2.97 M orders/s** (2.80–3.03) | 9 |
| **2. Internal pipeline** | Protobuf decode + queue + engine thread, 500,000 orders | **1.74 M orders/s** (1.65–1.93) | 5 |
| **3. End to end** | Kafka → engine → Kafka → TradeProcessor → PostgreSQL, 50,000 orders | **27,100 orders/s** (24,400–27,300) | 5 |

The levels measure different things, so their throughputs are not comparable with each other. "Time per order" derived from any of them is elapsed time divided by order count, not a request latency.

---

## 🔁 .NET 10 vs .NET 11

**.NET 10** is commit `58c0551` (runtime 10.0.15, Aspire 13.6.5). **.NET 11** is the upgraded code (runtime 11.0.0, Aspire 17.0.0, updated packages). Matching engine code is the same in both. BenchmarkDotNet 0.16.0-preview.2 was used for both, so the harness does not differ.

### Matching engine thread

100,000 resting orders and 400,000 warm-up orders, then 3,000,000 timed orders alternating rest and match, submitted as fast as the queue accepts them. A stub producer confirms each trade immediately, so **Kafka and protobuf serialization are excluded**. The harness is a throwaway console project and is not part of the repository. Nine runs per version without snapshots, five with.

| Metric | .NET 10, no snapshots | .NET 11, no snapshots | .NET 10, snapshots | .NET 11, snapshots |
| :--- | ---: | ---: | ---: | ---: |
| Orders / sec, median | 2.72 M | 2.97 M | 2.61 M | 2.58 M |
| Range across runs | 2.45–3.03 M | 2.80–3.03 M | 2.48–2.74 M | 2.41–2.65 M |
| Allocated bytes / order | 0.00 | 0.00 | 0.07 | 0.06 |
| Gen0 / Gen2 collections | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| Longest pause, median (range) | 6.7 ms (5.8–7.4) | 6.1 ms (5.7–6.2) | 10.3 ms (7.8–11.8) | **20.1 ms** (7.1–21.6) |
| Working set at end | 84 MiB | 84 MiB | 93 MiB | 93 MiB |
| Engine construction | 20.9 ms | 19.0 ms | 22.9 ms | 22.7 ms |

* **Throughput:** no clear difference. The ranges overlap.
* **Memory:** unchanged.
* **Longest pause with snapshots:** four of the five .NET 11 runs measured 19.9–21.6 ms, against 7.8–11.8 ms on .NET 10. The fifth .NET 11 run measured 7.1 ms. The cause has not been investigated.

### Tick-to-trade and pipeline

Five runs per version.

| Metric | .NET 10 | .NET 11 |
| :--- | ---: | ---: |
| Tick-to-trade throughput | 14.35 M/s (13.73–14.92) | 14.64 M/s (13.03–15.40) |
| Tick-to-trade p50 | 62.4 ns (61.2–66.2) | 65.2 ns (61.7–66.7) |
| Tick-to-trade p99 | 153 ns (125–184) | 136 ns (109–254) |
| Pre-trade risk check p50 | 1.8 ns (1.8–1.9) | 1.7 ns (1.7–1.7) |
| Internal pipeline throughput | 1.77 M/s (1.71–1.92) | 1.74 M/s (1.65–1.93) |

No clear difference in throughput or tick-to-trade latency. The risk check median is 0.1 ns lower on .NET 11, which is too small to matter here.

### BenchmarkDotNet

One BenchmarkDotNet run per version (default job, which repeats each case many times). Lower is better.

| Benchmark | .NET 10 | .NET 11 |
| :--- | ---: | ---: |
| `MatchingBenchmark.MatchOrders` (per order) | 33.14 ns | 33.04 ns |
| `OrderBook` full match, 10,000 orders | 268.5 µs | 247.3 µs |
| `OrderPool` rent and return, 100,000 | 171.7 µs | 175.9 µs |
| Heap allocation baseline, 100,000 | 1,033 µs | 991 µs |
| `XorShift64.Next` | 1.58 ns | 1.63 ns |
| `Random.Shared.Next` | 1.96 ns | 1.79 ns |
| Gateway span parsing | 18.08 ns | 18.68 ns |
| `string.Split` baseline | 30.93 ns | 28.37 ns |

**The 100,000-order book case is unstable and supports no comparison.** The same .NET 10 build gave 4.5 ms (reported as multimodal) in one run and 9.0 ms in another. .NET 11 gave 5.8 ms in its one clean run.

### End to end

50,000-order burst, five runs per version. All ten runs persisted all 25,000 trades.

| Metric | .NET 10 stack | .NET 11 stack |
| :--- | ---: | ---: |
| Orders / sec | 6,146 (5,976–10,941) | 27,128 (24,427–27,306) |
| Total time | 8.14 s (4.57–8.37) | 1.84 s (1.83–2.05) |
| Trade → DB p50 | 5,645 ms (3,934–5,963) | 1,009 ms (860–1,184) |
| Trade → DB p95 | 7,591 ms (4,049–7,787) | 1,315 ms (1,179–1,484) |
| Trade → DB p99 | 7,600 ms (4,058–7,793) | 1,329 ms (1,194–1,507) |

* **The upgraded stack was faster in every run**, and the ranges do not overlap.
* **The cause is not isolated.** The runtime, Aspire, the Kafka client, Npgsql and the Kafka and PostgreSQL container images all changed together. In four of the five .NET 10 runs, the persisted trade count stopped moving for at least two seconds partway through the burst.
* **The .NET 10 figures vary between sessions, and latency cannot be credited to the upgrade.** Earlier the same day, comparable .NET 10 code ([below](#quality-fixes-before--after-net-10)) measured a 3.99 s median total (3.55–5.84), still slower than every .NET 11 run here. Its Trade → DB p50 was far **lower** than .NET 11's (104 ms median, range 68–3,129) while its p99 was higher (3,118 ms, 2,151–4,996).

---

## 🎯 Level 0: Tick-to-Trade Latency (.NET 11)

`Sequence check` ➡️ `Pre-trade risk check` ➡️ `Order book match` ➡️ `Trade callback`, on one thread pinned to logical CPU 2. The book is pre-filled with 1,000,000 resting sell orders, then 1,000,000 buy orders each match one.

> **Methodology:** single operations are shorter than the 100 ns `Stopwatch` resolution, so each timed sample covers **1,000 operations**. The percentiles are percentiles of *per-operation averages within a batch*, not of single calls. With 1,000 samples, p99.9 and above all equal the slowest batch. This harness does not measure allocations.

Median of five runs, with the range across runs:

| Metric | Tick-to-trade | Risk check alone |
| :--- | ---: | ---: |
| Min | 42.7 ns (40.2–45.8) | — |
| Mean | 68.3 ns (64.9–76.8) | 8.9 ns (8.6–9.1) |
| p50 | 65.2 ns (61.7–66.7) | 1.7 ns (1.7–1.7) |
| p90 | 88.7 ns (85.6–99.7) | — |
| p99 | 136 ns (109–254) | 8.2 ns (3.1–42.4) |
| Slowest batch | 498 ns (436–1,000) | 6,756 ns (6,504–6,920) |
| Standard deviation | 26.1 ns (23.4–57.3) | — |

The risk check mean is far above its median because one batch per run is very slow and contributes most of the mean.

---

## 🌐 Level 3: End-to-End System (.NET 11)

`Kafka producer (symbol key)` ➡️ `orders topic (6 partitions)` ➡️ `MatchingEngine` ➡️ `trades topic` ➡️ `TradeProcessor (binary COPY)` ➡️ `PostgreSQL` ➡️ `Redis ticker after commit`

* The harness boots the Aspire AppHost in process, resolves the endpoints, runs the burst and shuts everything down. `BENCHMARK_MODE=true` keeps MarketMaker idle, uses Kafka and PostgreSQL without data volumes, and disables engine snapshots.
* **50,000 orders** (25,000 trades, alternating buy and sell at one price) in a **median 1.84 s**: 37 µs of elapsed time per order.
* Producing and flushing the orders took about 0.12 s of that.
* **Trade → DB latency** is `InsertedAt - trade.Timestamp` read from PostgreSQL. `InsertedAt` was stamped by `clock_timestamp()` in the inserting statement, so it includes most of the `COPY` but not the commit flush. Under a burst this is mostly queueing time, so it says little about latency at a steady low rate.

The pipeline includes delivery-confirmed offsets (`Acks.All` with idempotence), commit-then-publish to Redis and deterministic per-symbol partition keys.

---

## 🚀 Level 2: Internal Async Pipeline (.NET 11)

`Protobuf parse` ➡️ `System.Threading.Channels` ➡️ `Engine thread` ➡️ `Order book match` ➡️ `Trade handed to a counting producer`

* **1.74 M orders/s** (1.65–1.93), five runs
* 500,000 orders in **0.288 s** (0.259–0.302), about 0.57 µs of elapsed time per order
* Each run is short and includes JIT warm-up, so it reads lower than the engine thread measurement above.

---

## 🔬 Level 1: Micro-Benchmarks (BenchmarkDotNet, .NET 11)

### 1. Matching engine core

`MatchingBenchmark` runs 1,000 orders with random sides and prices from 90 to 109 (fixed seed). The time is per order.

```text
| Method      | OrderCount | Mean     | Error    | StdDev   | Allocated |
|------------ |----------- |---------:|---------:|---------:|----------:|
| MatchOrders | 1000       | 33.04 ns | 0.625 ns | 0.614 ns |         - |
```

`OrderBookBenchmark` rests half of the orders as sells, then matches them with buys at one price. The time is for the whole batch.

```text
| Method                          | OrderCount | Mean       | Error     | StdDev   | Allocated |
|-------------------------------- |----------- |-----------:|----------:|---------:|----------:|
| ProcessOrders_FullMatchScenario | 10000      |   247.3 us |   4.85 us |  9.90 us |      88 B |
| ProcessOrders_FullMatchScenario | 100000     | 5,810.1 us | 105.21 us | 87.85 us |      88 B |
```

The 88 B is allocated per batch, not per order: it is the same at 10,000 and 100,000 orders. The 100,000-order time moved widely between runs (see the comparison above).

---

### 2. Struct pool vs. heap allocation (`OrderPoolBenchmark`)

100,000 operations.

```text
| Method                            | Mean     | Ratio | Gen0     | Gen1     | Gen2     | Allocated |
|---------------------------------- |---------:|------:|---------:|---------:|---------:|----------:|
| Emporion_StructPool_RentAndReturn | 175.9 us |  1.00 |        - |        - |        - |         - |
| Traditional_Heap_Allocations      | 990.9 us |  5.64 | 201.1719 | 187.5000 | 187.5000 | 4000173 B |
```

The pool is about **5.6x faster** and allocates nothing, while the heap version allocates about 4 MB per batch. The `Gen0/1/2` columns are collections per 1,000 benchmark invocations. The two cases do different work (the pool reuses slots; the baseline keeps every object alive in a list).

---

### 3. Random number generation (`RandomGeneratorBenchmark`)

```text
| Method                | Mean     | Ratio | Allocated |
|---------------------- |---------:|------:|----------:|
| Emporion_XorShift64   | 1.630 ns |  1.00 |         - |
| Standard_RandomShared | 1.791 ns |  1.10 |         - |
```

`XorShift64` is about 10% faster than `Random.Shared` on .NET 11 (24% on .NET 10).

---

### 4. Gateway message parsing (`SpanParsingBenchmark`)

Parsing a Redis message such as `EURUSD:10550` from UTF-8 bytes with a symbol pool, against `string.Split()`.

```text
| Method                         | Mean     | Ratio | Gen0   | Allocated |
|------------------------------- |---------:|------:|-------:|----------:|
| Emporion_ZeroAlloc_SpanParsing | 18.68 ns |  1.00 |      - |         - |
| Standard_StringSplit           | 28.37 ns |  1.52 | 0.0089 |     112 B |
```

Span parsing is about **1.5x faster** and allocates nothing once the symbol is pooled, against 112 B per message.

---

## Quality fixes: before / after (.NET 10)

Measured 2026-11-29, earlier the same day, on .NET 10.0.15, Release. **Before** is commit `a9f75c5` plus the uncommitted work that preceded the quality, performance and security fixes; **after** includes those fixes. Both ran on the same machine with the same harness, in separate processes, alternating. Values are medians.

### Matching engine alone

Same engine harness as above. Five runs per version; the throughput, pause and final working set rows without snapshots use nine.

| Startup | Before | After |
| :--- | ---: | ---: |
| Engine construction | 40.5 ms | 22.3 ms |
| Working set added | 94 MiB | 14 MiB |
| Private bytes added | 119 MiB | 120 MiB |
| Managed heap added | 115 MiB | 115 MiB |

| Under load | Before, no snapshots | After, no snapshots | Before, snapshots | After, snapshots |
| :--- | ---: | ---: | ---: | ---: |
| Orders / sec | 2.62 M | 2.57 M | 1.98 M | 2.19 M |
| Range across runs | 2.43–2.77 M | 2.35–2.77 M | 1.95–2.03 M | 2.13–2.38 M |
| Allocated bytes / order | 176 | 0.00 | 256 | 0.07 |
| Gen0 / Gen2 collections | 11 / 1 | 0 / 0 | 12 / 1 | 0 / 0 |
| Longest pause between processed orders | 47 ms | 7.7 ms | 46 ms | 8.2 ms |
| Working set at end | 336 MiB | 86 MiB | 609 MiB | 95 MiB |
| Snapshot writes observed | — | — | 19 | 29 |

* **Throughput without snapshots is unchanged** within run-to-run noise. With snapshots the median is about 11% higher.
* The startup saving is **resident memory only**: order pools are still reserved but their pages are touched as slots are used. A book filled to capacity does not get this saving.
* The inbound queue default dropped from 1,000,000 to 65,536. Running the new code with the old capacity (`Engine:QueueCapacity=1000000`, nine runs) gave 2.73 M orders/sec, a 16.6 ms longest pause, 401 MiB final working set and 59 B/order: a larger queue buys some burst throughput with memory.

### Full pipeline (`--e2e`)

50,000-order burst, five runs per version. All ten runs persisted all 25,000 trades.

| Metric | Before: median (range) | After: median (range) |
| :--- | ---: | ---: |
| Orders / sec | 11,838 (4,972–13,144) | 12,528 (8,555–14,065) |
| Total time | 4.22 s (3.80–10.06) | 3.99 s (3.55–5.84) |
| Trade → DB p50 | 173 ms (101–6,658) | 104 ms (68–3,129) |
| Trade → DB p99 | 3,300 ms (2,785–9,445) | 3,118 ms (2,151–4,996) |

**No difference can be concluded from these runs:** the ranges overlap and the spread is far larger than the gap between medians.

---

## About the older figures

Earlier versions of this file reported 68.5 M orders/s tick-to-trade, 61.3 M orders/s for the order book, 2.89 M orders/s for the internal pipeline and about 39,700 orders/s end to end. Those came from older code and were not reproduced here. The quality fixes are not what separates the tick-to-trade figure: the code from just before them measured **10.7 M/s** (9.3–11.2) on this machine on the same day, and 5.6 ms for the 100,000-order book case against the old 1.63 ms. The cause of the gap is unknown. The old text remains in the git history.

---

## 🛠️ Reproducing These Results

```bash
# Level 0: tick-to-trade, risk check, percentiles (no infrastructure needed)
dotnet run -c Release --project tests/Emporion.Benchmarks -- --hft

# The simulated participants' orders and cancels in memory: order books, matching thread, percentiles
dotnet run -c Release --project tests/Emporion.Benchmarks -- --flow

# The same against the real services: throughput, latency, CPU and memory. Needs a running Kafka without
# the topics "orders" and "trades", PostgreSQL and Redis, but not Docker. It uses a database of its own.
# Add "load" or "latency", the number of runs and the number of messages to choose. To compare two
# versions, build both and set EMPORION_SERVICES to the other one's "src" folder.
dotnet build -c Release
dotnet run -c Release --project tests/Emporion.Benchmarks -- --system localhost:9092 \
  "Host=localhost;Username=postgres;Password=..." localhost:6379

# Level 2: internal Protobuf + Channels pipeline
dotnet run -c Release --project tests/Emporion.Benchmarks -- --real

# Level 3: full Aspire stack, Kafka + MatchingEngine + TradeProcessor + PostgreSQL
# (requires Docker; boots and tears down the AppHost in process).
# The harness sets BENCHMARK_MODE=true so MarketMaker stays idle, AppHost uses
# Kafka/PostgreSQL without data volumes (TRUNCATE never touches developer data), and
# MatchingEngine disables on-disk snapshots so a stale snapshot cannot seek past the
# fresh offsets of the next run.
dotnet run -c Release --project tests/Emporion.Benchmarks -- --e2e

# Orders through gRPC, throughput and round trip (requires Docker). Add the address of a running
# engine to measure that one instead of starting the whole system. Its rate limit must be off, as
# with BENCHMARK_MODE=true.
dotnet run -c Release --project tests/Emporion.Benchmarks -- --grpc

# Level 1: BenchmarkDotNet micro-benchmarks. Answer 4 at the menu.
dotnet run -c Release --project tests/Emporion.Benchmarks -- --filter '*'
```

> Never compare runs taken while other workloads (games, Docker builds, test suites, browsers) are active: CPU contention moves the tail percentiles far more than the median. Always report the machine, the .NET version and the benchmark commit alongside the numbers, and repeat each run.