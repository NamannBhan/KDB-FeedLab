# KDB-FeedLab

A portfolio-scale, kdb-style market-data plant that simulates FIX feeds, parses and normalizes ticks through a feedhandler, publishes through a tickerplant, maintains RDB/HDB state, reconstructs L2 order books, and exposes the system through gateway APIs and a live dashboard.

It is built to demonstrate the architecture and engineering concerns behind real market-data infrastructure: durability, fanout, data quality, latency, monitoring, gateway access, and columnar analytics.

## Implementations

- **End-to-end market-data flow:** FIX-style messages move through feedhandler parsing, tickerplant fanout, RDB state, HDB persistence, gateway APIs, and dashboard visualization.
- **kdb/q awareness:** q scripts mirror core tickerplant, RDB, HDB, gateway, schema, and benchmark concepts.
- **Production-style reliability:** sequence gap detection records missing ranges while continuing in lenient mode.
- **Market microstructure signal:** L2 book reconstruction tracks bid/ask price levels for every symbol and derives spread, top-5 depth, and imbalance.
- **Latency visibility:** rolling p50/p95/p99 latency shows normal path and tail behavior across pipeline hops.
- **Operational monitoring:** health, message rate, queue depth, subscribers, hot rows, TP log size, and uptime are visible live.
- **Performance comparison:** pandas, NumPy, and q are benchmarked on the same VWAP-by-symbol analytics workload.

## Architecture

```mermaid
flowchart LR
    A["FIX Feed Simulator"] --> B["Feedhandler Parser"]
    B --> Q["Sequence Gap Monitor"]
    Q --> C["Tickerplant"]
    C --> H["Durable TP Log"]
    C --> D["RDB Intraday Store"]
    D --> O["L2 Book Reconstruction"]
    D --> L["Latency Percentiles"]
    D --> M["Operations Monitor"]
    D --> E["HDB Writedown"]
    D --> F["Gateway API"]
    E --> F
    F --> G["Live Dashboard"]
```

## Component Summary

| Component | What it does |
| --- | --- |
| **FIX Feed Simulator** | Generates FIX-like bid, ask, and trade messages with sequence numbers, prices, sizes, and source timestamps. It also injects occasional sequence skips so the reliability layer has realistic gaps to detect. |
| **Feedhandler** | Parses raw FIX tag/value messages into normalized `MarketEvent` records. It validates sequence ordering, logs gaps, drops duplicates, and keeps publishing valid newer messages in lenient mode. |
| **Tickerplant** | Writes every normalized event to a durable JSONL log before publishing it to subscribers. It models the fanout and replay foundation used in kdb-style market-data plants. |
| **RDB** | Maintains hot intraday state such as latest quotes, recent trades, L2 books, and latency samples. It is the realtime store backing the dashboard and gateway live snapshot. |
| **HDB** | Persists RDB data across restarts using SQLite in the runnable demo. It represents the historical store that a production kdb system would usually implement as partitioned on-disk tables. |
| **Gateway API** | Exposes stable HTTP endpoints for live snapshots, HDB queries, EOD writedown, and benchmarks. It decouples the dashboard from internal RDB/HDB/tickerplant implementation details. |
| **Dashboard** | Visualizes pipeline throughput, operations health, sequence gaps, latency percentiles, L2 book state, HDB counts, and q/pandas/NumPy benchmark results. It provides a live view into both market-data flow and system health. |
| **q Scripts** | Provide q/kdb-style reference implementations for schema, feedhandler, tickerplant, RDB, HDB, gateway, and VWAP benchmark logic. They show how the Python demo maps to actual kdb concepts. |

## What The Dashboard Shows

- Pipeline component throughput
- Realtime RDB latest state
- Recent trades
- HDB persisted row counts
- L2 depth metrics across symbols
- Selected-symbol top-5 order book ladder
- Sequence gap monitor
- Latency p50/p95/p99 and max
- Operations monitor
- pandas / NumPy / q speed benchmark

## Run The Demo

From the project root:

```bash
/opt/anaconda3/bin/python run.py
```

Then open:

```text
http://127.0.0.1:8080
```

If port `8080` is busy, the app automatically tries the next available port and prints the correct URL.

You can also run with standard Python:

```bash
python3 run.py
```

Use Anaconda Python if you want pandas and NumPy available in the dashboard speed lab.

## Gateway API Endpoints

```text
GET  /api/snapshot
GET  /api/hdb/trades
GET  /api/hdb/trades?symbol=AAPL
GET  /api/benchmark?rows=50000
POST /api/eod
```

The dashboard only talks to the gateway. The gateway aggregates RDB, HDB, tickerplant, sequence, latency, L2 book, and monitoring state behind stable API contracts.

## Core Components

### FIX Feed Simulator

Generates FIX-like market-data messages using tag/value fields:

```text
34 = sequence number
52 = source timestamp
55 = symbol
269 = bid / ask / trade
270 = price
271 = size
```

The simulator also occasionally skips sequence numbers to mimic packet loss or input-feed gaps.

### Feedhandler

Parses raw FIX strings into normalized `MarketEvent` records:

```text
raw FIX -> symbol, side, price, size, seq, timestamps
```

It tracks expected sequence numbers, logs gaps, drops duplicates, and publishes valid events downstream.

### Tickerplant

Durably logs every normalized event to:

```text
logs/tickerplant.jsonl
```

Then fans out events to subscribers such as the RDB. This models the durability and replay role of a real tickerplant.

### RDB

Maintains hot intraday state:

```text
latest quotes
recent trades
L2 books
latency samples
```

The RDB is optimized for current live state rather than historical analytics.

### HDB

Persists data across restarts using SQLite in the runnable demo:

```text
data/hdb/marketdata.sqlite
```

The q scripts show how this maps conceptually to kdb-style historical storage.

### Gateway

Provides controlled API access to live and historical data. This decouples dashboards and clients from internal RDB/HDB implementation details.

## Sequence Gap Detection

The feedhandler tracks the next expected FIX sequence number from tag `34`.

Example:

```text
expected = 104
received = 107
missing = 104,105,106
```

This demo uses **lenient mode**:

- logs the missing range to `logs/sequence_gaps.jsonl`
- keeps publishing the newer message
- drops duplicate or old messages
- shows gap count and latest missing ranges in the dashboard

Sequence checks protect stream integrity. Missing one incremental quote update can corrupt a reconstructed order book, so the system surfaces gaps as data-quality events instead of silently treating the stream as complete.

## L2 Order Book Reconstruction

The RDB maintains bid and ask maps per symbol:

```text
bids[price] = size
asks[price] = size
size <= 0 removes a level
```

For each symbol, the dashboard derives:

```text
best bid
best ask
spread
top-5 bid depth
top-5 ask depth
imbalance = bid_depth / (bid_depth + ask_depth)
```

It also shows a selected-symbol top-5 ladder. This demonstrates stateful stream processing: the system reconstructs a live market view from ordered quote updates.

## Latency Percentiles

Each event carries timestamps as it moves through the plant:

```text
source_ts -> feedhandler_ts -> tickerplant_ts -> rdb_ts
```

The dashboard computes rolling p50/p95/p99 over the latest 1,000 samples for:

```text
FIX source -> Feedhandler
Feedhandler -> Tickerplant
Tickerplant -> RDB
End-to-end source -> RDB
```

p50 shows the normal path. p95 and p99 expose tail latency that averages can hide.
This is useful for monitoring tail risk in the pipeline: a system can look healthy on average while a small percentage of messages are delayed enough to make downstream state stale.

## Operations Monitor

The operations strip shows:

```text
health
messages/sec
queue depth
subscriber count
hot RDB rows
tickerplant log size
uptime
```

Queue depth is a backpressure signal: if it grows, upstream messages are arriving faster than downstream processing can keep up.
The monitor keeps operational signals visible without requiring log inspection, making it easier to spot stalls, growing queues, degraded data quality, or unexpected disk growth.

## Speed Benchmark

Run the benchmark directly:

```bash
/opt/anaconda3/bin/python benchmarks/benchmark_speed.py --rows 100000
```

Or use the dashboard **Processing Speed Lab**.

The benchmark flow:

```text
generate simulated FIX messages
parse FIX into normalized rows
compute VWAP by symbol using pandas
compute VWAP by symbol using NumPy
compute VWAP by symbol using q/kdb+
```

VWAP:

```text
sum(price * size) / sum(size)
```

Important caveat: the Python parser measures raw FIX parsing, while pandas, NumPy, and q compare analytics on normalized rows. The benchmark is meant to discuss tradeoffs, not claim a perfect apples-to-apples result.
The goal is to show how the same market-data calculation behaves across common analytics tools while being explicit about what each layer is measuring.

## Design Rationale

- **Tickerplant durability:** events are logged before fanout so downstream consumers have a durable stream to recover or replay from.
- **RDB/HDB split:** the RDB serves hot intraday state, while the HDB persists historical rows across restarts.
- **Gateway boundary:** clients use stable APIs instead of coupling directly to RDB, HDB, tickerplant, or feedhandler internals.
- **Sequence gap detection:** gaps are recorded because ordered market-data streams must be checked for completeness.
- **Lenient gap mode:** the demo keeps publishing newer messages while clearly marking data quality as degraded.
- **L2 reconstruction:** quote updates build live depth, spread, and imbalance metrics across symbols.
- **Latency percentiles:** p95 and p99 reveal tail latency that averages can hide.
- **Benchmark caveat:** q, pandas, and NumPy are compared on normalized analytics rows; Python parsing measures raw FIX normalization cost.

## q Scripts

The `q/` folder contains reference q implementations:

```text
q/schema.q        shared trade/quote schemas
q/feedhandler.q   FIX parsing and normalization
q/tickerplant.q   pub/sub and durable tickerplant log
q/rdb.q           intraday subscriber state
q/hdb.q           historical writedown concept
q/gateway.q       query gateway concept
q/benchmark.q     q VWAP benchmark
```

## Project Layout

```text
run.py                         app entry point
src/kdb_pipeline_demo/app.py   pipeline, gateway, RDB/HDB, monitoring
static/index.html              live dashboard
q/                             q reference scripts
benchmarks/                    pandas, NumPy, q benchmark
tests/                         smoke and behavior tests
data/                          generated HDB / benchmark data
logs/                          tickerplant and gap logs
```

## Tests

```bash
python3 -m unittest discover -s tests
```

Tests cover:

- FIX parsing
- tickerplant logging/fanout
- sequence gap detection
- duplicate detection
- latency helpers
- L2 book reconstruction
- crossed-book cleanup

## Future Work

- FIX session integration with resend requests
- strict gap mode with book stale-state marking
- tickerplant replay into RDB after restart
- partitioned kdb+ HDB
- service separation with Docker Compose
- authentication and query limits at the gateway
- metrics export to Prometheus/Grafana
- real exchange schemas and richer L2/L3 book events
