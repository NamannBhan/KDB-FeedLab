# FIX to kdb+ Style Market Data Architecture

This is a portfolio-ready market-data plant that shows the path from exchange-style FIX messages through a feedhandler, tickerplant, RDB, HDB, query gateway, and dashboard.

## What It Demonstrates

- **FIX source** generates realistic tag/value market-data updates.
- **Feedhandler** parses raw FIX and normalizes quotes/trades.
- **Tickerplant** durably logs every event and fans out to subscribers.
- **Sequence monitor** detects FIX sequence gaps, logs missing ranges, and keeps the stream moving in lenient mode.
- **Latency monitor** tracks rolling p50/p95/p99 hop latency from source to feedhandler, tickerplant, and RDB.
- **Operations monitor** shows health, message rate, queue depth, subscribers, hot rows, log size, and uptime.
- **RDB** holds current intraday state in memory.
- **L2 book reconstruction** maintains bid/ask depth for every symbol and derives spread, top-5 depth, and imbalance.
- **HDB** persists historical data using SQLite in the runnable Python version.
- **Gateway** exposes clean query endpoints for dashboards and downstream clients.
- **Dashboard** visualizes component throughput, latest book state, live trades, HDB counts, and manual EOD writedown.

The Python version runs out of the box. The `q/` folder contains kdb+/q scripts that mirror the same architecture and are useful for interview discussion or extension into a full q runtime.

## Run The Demo

```bash
python3 run.py
```

If you want pandas and NumPy results inside the dashboard speed lab, run the app
with Anaconda Python:

```bash
/opt/anaconda3/bin/python run.py
```

Open:

```text
http://127.0.0.1:8080
```

Useful gateway endpoints:

```text
GET  /api/snapshot
GET  /api/hdb/trades
GET  /api/hdb/trades?symbol=AAPL
GET  /api/benchmark?rows=50000
POST /api/eod
```

## Sequence Gap Detection

The simulated FIX source occasionally skips sequence numbers to mimic packet loss
or feed-handler input loss. The feedhandler tracks the next expected FIX
sequence number from tag `34`.

```text
expected=104, received=107 -> missing 104,105,106
```

This demo uses **lenient mode**:

- The gap is recorded in `logs/sequence_gaps.jsonl`.
- The newer message is still normalized and published to the tickerplant.
- Duplicate or old messages are counted and dropped.
- The dashboard **Sequence Monitor** shows expected sequence, last seen sequence,
  gap count, duplicate count, simulated missing sequences, and recent gap ranges.

In production, strict order-book consumers may pause or mark the book stale until
replay completes. This demo keeps the stream live so the data-quality signal is
visible while downstream processing continues.

## Latency Percentiles

Each normalized `MarketEvent` carries timestamps as it moves through the
pipeline:

```text
source_ts -> feedhandler_ts -> tickerplant_ts -> rdb_ts
```

The RDB keeps a rolling window of the last 1,000 latency samples and the
dashboard shows p50, p95, p99, max, and sample count for:

```text
FIX source -> Feedhandler
Feedhandler -> Tickerplant
Tickerplant -> RDB
End-to-end source -> RDB
```

This exposes tail latency. p50 shows the normal path, while p95/p99 show rare
slow messages that averages can hide.

## Operations Monitor

The dashboard includes a compact operations strip for production-style health
signals:

```text
health
messages/sec
queue depth
subscriber count
hot RDB rows
tickerplant log size
uptime
```

This is intentionally compact so the UI stays readable while still showing
whether the plant is flowing, backing up, or degraded by data-quality issues.

## L2 Order Book Reconstruction

The RDB maintains a lightweight order book for each symbol by applying quote
updates as price-level changes:

```text
bid update -> bids[price] = size
ask update -> asks[price] = size
size <= 0  -> remove that price level
```

The dashboard summarizes every symbol with:

```text
best bid
best ask
spread
top-5 bid depth
top-5 ask depth
book imbalance
```

It also shows a selected-symbol top-5 ladder. This demonstrates stateful stream
processing: the system is not only storing messages, it is reconstructing a live
market state from ordered quote updates.

## Speed Benchmark

This project also includes a benchmark that generates simulated FIX messages,
parses them into normalized market-data rows, then compares the same VWAP by
symbol calculation across pandas, NumPy, and q when those runtimes are available.

```bash
python3 benchmarks/benchmark_speed.py --rows 100000
```

Since your terminal is using Anaconda, this command is useful if regular
`python3` does not have pandas/NumPy installed:

```bash
/opt/anaconda3/bin/python benchmarks/benchmark_speed.py --rows 100000
```

Use the benchmark as an interview talking point. The exact timings depend on the
machine and include slightly different setup costs per layer.

The dashboard also includes a **Processing Speed Lab** panel. Pick a row count,
click **Run benchmark**, and it will show Python FIX parsing, pandas, NumPy, and
q timings directly in the browser.

## Architecture

```mermaid
flowchart LR
    A["FIX Market Data Source"] --> B["Feedhandler Parser"]
    B --> Q["Sequence Monitor"]
    Q --> C["Tickerplant"]
    C --> D["RDB Intraday Store"]
    D --> O["L2 Book Reconstruction"]
    D --> M["Operations Monitor"]
    D --> L["Latency Percentiles"]
    D --> E["HDB Writedown"]
    D --> F["Query Gateway"]
    E --> F
    F --> G["Dashboard"]
    C --> H["Durable TP Log"]
```

## Suggested Interview Talking Points

1. **Why tickerplant exists:** it gives durable replay plus fanout, so consumers can restart without losing the market-data stream.
2. **Why RDB and HDB are separate:** RDB optimizes today's hot mutable state; HDB optimizes historical, partitioned, mostly immutable queries.
3. **Where backpressure matters:** feedhandler to tickerplant and tickerplant to subscribers need queue sizing, monitoring, and replay strategy.
4. **Gateway value:** dashboards and clients should query through stable APIs instead of coupling directly to storage internals.
5. **Production extensions:** schema validation, sequence gap detection, recovery from TP log, auth, metrics, real FIX sessions, and containerized deployment.

## Project Layout

```text
src/kdb_pipeline_demo/app.py  Python runnable plant, gateway, and simulator
static/index.html            Live dashboard
q/                           kdb+/q reference implementation scripts
benchmarks/                  pandas, NumPy, and q speed comparison
data/                        Generated HDB data
logs/                        Generated tickerplant event log
tests/                       Smoke tests
```
