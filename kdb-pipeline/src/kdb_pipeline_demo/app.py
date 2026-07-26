from __future__ import annotations

import json
import errno
import os
import queue
import random
import sqlite3
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data"
LOG_DIR = ROOT / "logs"
STATIC_DIR = ROOT / "static"
SYMBOLS = ("AAPL", "MSFT", "NVDA", "JPM", "SPY", "TSLA")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def epoch_ms(ts: str) -> float | None:
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000
    except ValueError:
        return None


def latency_ms(start: str, end: str) -> float | None:
    start_ms = epoch_ms(start)
    end_ms = epoch_ms(end)
    if start_ms is None or end_ms is None:
        return None
    return max(0.0, end_ms - start_ms)


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * pct)))
    return round(ordered[index], 3)


def build_fix(fields: dict[int, str | int | float]) -> str:
    body = "|".join(f"{tag}={value}" for tag, value in fields.items())
    checksum = sum(body.encode("ascii")) % 256
    return f"8=FIX.4.4|9={len(body)}|{body}|10={checksum:03d}|"


@dataclass
class MarketEvent:
    event_type: str
    symbol: str
    price: float
    size: int
    side: str
    source_ts: str
    receive_ts: str
    seq: int
    raw: str
    feedhandler_ts: str = ""
    tickerplant_ts: str = ""
    rdb_ts: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "symbol": self.symbol,
            "price": self.price,
            "size": self.size,
            "side": self.side,
            "source_ts": self.source_ts,
            "receive_ts": self.receive_ts,
            "seq": self.seq,
            "raw": self.raw,
            "feedhandler_ts": self.feedhandler_ts,
            "tickerplant_ts": self.tickerplant_ts,
            "rdb_ts": self.rdb_ts,
        }


class FixFeedSimulator(threading.Thread):
    def __init__(self, outbox: queue.Queue[str], rate_per_second: float = 8.0, gap_probability: float = 0.02) -> None:
        super().__init__(daemon=True)
        self.outbox = outbox
        self.rate_per_second = rate_per_second
        self.gap_probability = gap_probability
        self.running = threading.Event()
        self.running.set()
        self.seq = 1
        self.skipped_sequences = 0
        self.mid = {symbol: random.uniform(95, 245) for symbol in SYMBOLS}

    def run(self) -> None:
        while self.running.is_set():
            symbol = random.choice(SYMBOLS)
            self.mid[symbol] = max(10.0, self.mid[symbol] + random.gauss(0, 0.18))
            is_trade = random.random() < 0.38
            side_code = "2" if is_trade else random.choice(("0", "1"))
            level_offset = random.randint(1, 5) * 0.05
            side_offset = 0 if is_trade else (-level_offset if side_code == "0" else level_offset)
            size = random.randint(1, 25) * 100
            if not is_trade and random.random() < 0.04:
                size = 0
            message = build_fix(
                {
                    35: "X",
                    34: self.seq,
                    52: utc_now(),
                    55: symbol,
                    268: 1,
                    279: 0,
                    269: side_code,
                    270: f"{self.mid[symbol] + side_offset:.2f}",
                    271: size,
                }
            )
            self.outbox.put(message)
            self.seq += 1
            if random.random() < self.gap_probability:
                skipped = random.randint(1, 3)
                self.skipped_sequences += skipped
                self.seq += skipped
            time.sleep(max(0.02, 1.0 / self.rate_per_second))


class FeedHandler(threading.Thread):
    SIDE_MAP = {"0": "bid", "1": "ask", "2": "trade"}

    def __init__(self, inbox: queue.Queue[str], tickerplant: "TickerPlant", gap_log_path: Path = LOG_DIR / "sequence_gaps.jsonl") -> None:
        super().__init__(daemon=True)
        self.inbox = inbox
        self.tickerplant = tickerplant
        self.gap_log_path = gap_log_path
        self.running = threading.Event()
        self.running.set()
        self.lock = threading.Lock()
        self.parsed = 0
        self.rejected = 0
        self.expected_seq = 1
        self.last_seen_seq = 0
        self.duplicates = 0
        self.gaps: list[dict[str, Any]] = []

    @staticmethod
    def parse_fix(raw: str) -> dict[str, str]:
        pairs = [part for part in raw.replace("\x01", "|").split("|") if part]
        return dict(part.split("=", 1) for part in pairs if "=" in part)

    def to_event(self, raw: str, msg: dict[str, str] | None = None) -> MarketEvent:
        msg = msg or self.parse_fix(raw)
        side = self.SIDE_MAP[msg["269"]]
        feedhandler_ts = utc_now()
        return MarketEvent(
            event_type="trade" if side == "trade" else "quote",
            symbol=msg["55"],
            price=float(msg["270"]),
            size=int(msg["271"]),
            side=side,
            source_ts=msg["52"],
            receive_ts=feedhandler_ts,
            seq=int(msg["34"]),
            raw=raw,
            feedhandler_ts=feedhandler_ts,
        )

    def observe_sequence(self, seq: int) -> str:
        with self.lock:
            self.last_seen_seq = max(self.last_seen_seq, seq)
            if seq == self.expected_seq:
                self.expected_seq += 1
                return "ok"
            if seq < self.expected_seq:
                self.duplicates += 1
                return "duplicate"

            gap = {
                "from": self.expected_seq,
                "to": seq - 1,
                "missing": seq - self.expected_seq,
                "seen": seq,
                "detected_at": utc_now(),
                "mode": "lenient",
                "action": "logged gap and published newer message",
            }
            self.gaps.append(gap)
            del self.gaps[:-20]
            self.expected_seq = seq + 1

        self.log_gap(gap)
        return "gap"

    def log_gap(self, gap: dict[str, Any]) -> None:
        self.gap_log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.gap_log_path.open("a", encoding="utf-8") as fp:
            fp.write(json.dumps(gap, separators=(",", ":")) + "\n")

    def sequence_snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "expected_seq": self.expected_seq,
                "last_seen_seq": self.last_seen_seq,
                "gap_count": len(self.gaps),
                "duplicates": self.duplicates,
                "latest_gap": self.gaps[-1] if self.gaps else None,
                "recent_gaps": list(reversed(self.gaps[-5:])),
                "mode": "lenient",
            }

    def run(self) -> None:
        while self.running.is_set():
            try:
                raw = self.inbox.get(timeout=0.25)
            except queue.Empty:
                continue
            try:
                msg = self.parse_fix(raw)
                sequence_state = self.observe_sequence(int(msg["34"]))
                if sequence_state == "duplicate":
                    continue
                self.tickerplant.publish(self.to_event(raw, msg))
                self.parsed += 1
            except (KeyError, ValueError):
                self.rejected += 1


class TickerPlant:
    def __init__(self, log_path: Path) -> None:
        self.log_path = log_path
        self.lock = threading.Lock()
        self.subscribers: list[queue.Queue[MarketEvent]] = []
        self.published = 0
        log_path.parent.mkdir(parents=True, exist_ok=True)

    def subscribe(self) -> queue.Queue[MarketEvent]:
        sub: queue.Queue[MarketEvent] = queue.Queue(maxsize=5000)
        with self.lock:
            self.subscribers.append(sub)
        return sub

    def publish(self, event: MarketEvent) -> None:
        event.tickerplant_ts = utc_now()
        payload = event.as_dict()
        line = json.dumps(payload, separators=(",", ":"))
        with self.lock:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            with self.log_path.open("a", encoding="utf-8") as fp:
                fp.write(line + "\n")
            self.published += 1
            subscribers = list(self.subscribers)
        for sub in subscribers:
            try:
                sub.put_nowait(event)
            except queue.Full:
                pass


class RdbSubscriber(threading.Thread):
    def __init__(self, inbox: queue.Queue[MarketEvent], max_rows: int = 750) -> None:
        super().__init__(daemon=True)
        self.inbox = inbox
        self.max_rows = max_rows
        self.lock = threading.Lock()
        self.trades: list[dict[str, Any]] = []
        self.quotes: list[dict[str, Any]] = []
        self.latest: dict[str, dict[str, Any]] = {}
        self.books: dict[str, dict[str, dict[float, int]]] = {}
        self.latency_samples: dict[str, list[float]] = {
            "source_to_feedhandler": [],
            "feedhandler_to_tickerplant": [],
            "tickerplant_to_rdb": [],
            "source_to_rdb": [],
        }
        self.running = threading.Event()
        self.running.set()

    def run(self) -> None:
        while self.running.is_set():
            try:
                event = self.inbox.get(timeout=0.25)
            except queue.Empty:
                continue
            event.rdb_ts = utc_now()
            row = event.as_dict()
            with self.lock:
                self.record_latencies(event)
                target = self.trades if event.event_type == "trade" else self.quotes
                target.append(row)
                del target[:-self.max_rows]
                state = self.latest.setdefault(event.symbol, {"symbol": event.symbol})
                if event.side == "bid":
                    state["bid"] = event.price
                    state["bid_size"] = event.size
                elif event.side == "ask":
                    state["ask"] = event.price
                    state["ask_size"] = event.size
                else:
                    state["last"] = event.price
                    state["last_size"] = event.size
                    state["last_ts"] = event.receive_ts
                if event.side in ("bid", "ask"):
                    self.apply_book_update(event)

    def record_latencies(self, event: MarketEvent) -> None:
        samples = {
            "source_to_feedhandler": latency_ms(event.source_ts, event.feedhandler_ts),
            "feedhandler_to_tickerplant": latency_ms(event.feedhandler_ts, event.tickerplant_ts),
            "tickerplant_to_rdb": latency_ms(event.tickerplant_ts, event.rdb_ts),
            "source_to_rdb": latency_ms(event.source_ts, event.rdb_ts),
        }
        for name, value in samples.items():
            if value is None:
                continue
            self.latency_samples[name].append(value)
            del self.latency_samples[name][:-1000]

    def apply_book_update(self, event: MarketEvent) -> None:
        book = self.books.setdefault(event.symbol, {"bid": {}, "ask": {}})
        side_book = book[event.side]
        price = round(event.price, 2)
        if event.size <= 0:
            side_book.pop(price, None)
        else:
            side_book[price] = event.size
        self.uncross_book(event.symbol, event.side, price)
        self.trim_book(event.symbol)

    def uncross_book(self, symbol: str, updated_side: str, price: float) -> None:
        book = self.books[symbol]
        if updated_side == "bid":
            crossed_asks = [ask for ask in book["ask"] if ask <= price]
            for ask in crossed_asks:
                book["ask"].pop(ask, None)
        else:
            crossed_bids = [bid for bid in book["bid"] if bid >= price]
            for bid in crossed_bids:
                book["bid"].pop(bid, None)

    def trim_book(self, symbol: str, depth: int = 20) -> None:
        book = self.books[symbol]
        book["bid"] = dict(sorted(book["bid"].items(), key=lambda item: item[0], reverse=True)[:depth])
        book["ask"] = dict(sorted(book["ask"].items(), key=lambda item: item[0])[:depth])

    def book_snapshot(self, depth: int = 5) -> dict[str, Any]:
        with self.lock:
            summaries = []
            ladders: dict[str, dict[str, Any]] = {}
            for symbol in sorted(self.books):
                bid_levels = [
                    {"price": price, "size": size}
                    for price, size in sorted(self.books[symbol]["bid"].items(), key=lambda item: item[0], reverse=True)[:depth]
                ]
                ask_levels = [
                    {"price": price, "size": size}
                    for price, size in sorted(self.books[symbol]["ask"].items(), key=lambda item: item[0])[:depth]
                ]
                best_bid = bid_levels[0]["price"] if bid_levels else None
                best_ask = ask_levels[0]["price"] if ask_levels else None
                bid_depth = sum(level["size"] for level in bid_levels)
                ask_depth = sum(level["size"] for level in ask_levels)
                total_depth = bid_depth + ask_depth
                summary = {
                    "symbol": symbol,
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "spread": round(best_ask - best_bid, 4) if best_bid is not None and best_ask is not None else None,
                    "bid_depth": bid_depth,
                    "ask_depth": ask_depth,
                    "imbalance": round(bid_depth / total_depth, 4) if total_depth else None,
                }
                summaries.append(summary)
                ladders[symbol] = {**summary, "bids": bid_levels, "asks": ask_levels}
            return {"depth": depth, "summaries": summaries, "ladders": ladders}

    def latency_snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                name: {
                    "p50": percentile(values, 0.50),
                    "p95": percentile(values, 0.95),
                    "p99": percentile(values, 0.99),
                    "max": round(max(values), 3) if values else None,
                    "samples": len(values),
                }
                for name, values in self.latency_samples.items()
            }

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            symbols = []
            for state in self.latest.values():
                bid = state.get("bid")
                ask = state.get("ask")
                symbols.append(
                    {
                        **state,
                        "spread": round(ask - bid, 4) if bid and ask else None,
                        "mid": round((ask + bid) / 2, 4) if bid and ask else state.get("last"),
                    }
                )
            return {
                "symbols": sorted(symbols, key=lambda row: row["symbol"]),
                "trades": list(reversed(self.trades[-40:])),
                "quotes": list(reversed(self.quotes[-40:])),
                "trade_count": len(self.trades),
                "quote_count": len(self.quotes),
            }

    def drain_for_hdb(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        with self.lock:
            trades = list(self.trades)
            quotes = list(self.quotes)
            self.trades.clear()
            self.quotes.clear()
            return trades, quotes


class HdbStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.lock = threading.Lock()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init()

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        return sqlite3.connect(self.db_path)

    def _init(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                create table if not exists trades(
                  receive_ts text, source_ts text, seq integer, symbol text,
                  price real, size integer, side text, raw text
                )
                """
            )
            conn.execute(
                """
                create table if not exists quotes(
                  receive_ts text, source_ts text, seq integer, symbol text,
                  price real, size integer, side text, raw text
                )
                """
            )

    def persist(self, trades: list[dict[str, Any]], quotes: list[dict[str, Any]]) -> dict[str, int]:
        with self.lock, self._connect() as conn:
            conn.executemany(
                "insert into trades values(:receive_ts,:source_ts,:seq,:symbol,:price,:size,:side,:raw)",
                trades,
            )
            conn.executemany(
                "insert into quotes values(:receive_ts,:source_ts,:seq,:symbol,:price,:size,:side,:raw)",
                quotes,
            )
        return {"trades": len(trades), "quotes": len(quotes)}

    def history(self, symbol: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        where = "where symbol=?" if symbol else ""
        params: tuple[Any, ...] = (symbol, limit) if symbol else (limit,)
        sql = f"select receive_ts,seq,symbol,price,size,side from trades {where} order by rowid desc limit ?"
        with self.lock, self._connect() as conn:
            conn.row_factory = sqlite3.Row
            return [dict(row) for row in conn.execute(sql, params)]

    def counts(self) -> dict[str, int]:
        with self.lock, self._connect() as conn:
            trades = conn.execute("select count(*) from trades").fetchone()[0]
            quotes = conn.execute("select count(*) from quotes").fetchone()[0]
        return {"trades": trades, "quotes": quotes}


@dataclass
class Pipeline:
    fix_queue: queue.Queue[str] = field(default_factory=queue.Queue)
    tickerplant: TickerPlant = field(default_factory=lambda: TickerPlant(LOG_DIR / "tickerplant.jsonl"))
    hdb: HdbStore = field(default_factory=lambda: HdbStore(DATA_DIR / "hdb" / "marketdata.sqlite"))
    started_at: str = field(default_factory=utc_now)
    started_perf: float = field(default_factory=time.perf_counter)
    last_eod: dict[str, Any] = field(default_factory=lambda: {"trades": 0, "quotes": 0, "ts": None})

    def __post_init__(self) -> None:
        self.rdb = RdbSubscriber(self.tickerplant.subscribe())
        self.feedhandler = FeedHandler(self.fix_queue, self.tickerplant)
        self.simulator = FixFeedSimulator(self.fix_queue)
        self.rdb.start()
        self.feedhandler.start()
        self.simulator.start()

    def snapshot(self) -> dict[str, Any]:
        rdb = self.rdb.snapshot()
        hdb_counts = self.hdb.counts()
        sequence = self.feedhandler.sequence_snapshot()
        uptime_seconds = max(0.001, time.perf_counter() - self.started_perf)
        hot_rows = rdb["trade_count"] + rdb["quote_count"]
        hdb_rows = hdb_counts["trades"] + hdb_counts["quotes"]
        health = "degraded" if sequence["gap_count"] or self.feedhandler.rejected else "healthy"
        tp_log_bytes = self.tickerplant.log_path.stat().st_size if self.tickerplant.log_path.exists() else 0
        gap_log_path = self.feedhandler.gap_log_path
        gap_log_bytes = gap_log_path.stat().st_size if gap_log_path.exists() else 0
        prices = [
            {"symbol": row["symbol"], "price": row.get("last") or row.get("mid") or 0}
            for row in rdb["symbols"]
        ]
        return {
            "started_at": self.started_at,
            "now": utc_now(),
            "components": [
                {"name": "FIX Source", "metric": self.simulator.seq - 1, "label": "messages sent"},
                {"name": "Feedhandler", "metric": self.feedhandler.parsed, "label": "messages parsed"},
                {"name": "Tickerplant", "metric": self.tickerplant.published, "label": "events logged/fanned out"},
                {"name": "RDB", "metric": rdb["trade_count"] + rdb["quote_count"], "label": "hot rows"},
                {"name": "HDB", "metric": hdb_counts["trades"] + hdb_counts["quotes"], "label": "persisted rows"},
                {"name": "Gateway", "metric": len(rdb["symbols"]), "label": "symbols served"},
            ],
            "monitoring": {
                "health": health,
                "uptime_seconds": round(uptime_seconds, 1),
                "messages_per_second": round(self.feedhandler.parsed / uptime_seconds, 2),
                "published_per_second": round(self.tickerplant.published / uptime_seconds, 2),
                "queue_depth": self.fix_queue.qsize(),
                "subscribers": len(self.tickerplant.subscribers),
                "hot_rows": hot_rows,
                "hdb_rows": hdb_rows,
                "tp_log_kb": round(tp_log_bytes / 1024, 2),
                "gap_log_kb": round(gap_log_bytes / 1024, 2),
            },
            "rdb": rdb,
            "order_book": self.rdb.book_snapshot(),
            "hdb": hdb_counts,
            "prices": prices,
            "latency": self.rdb.latency_snapshot(),
            "last_eod": self.last_eod,
            "data_quality": {
                **sequence,
                "simulated_skips": self.simulator.skipped_sequences,
                "rejected": self.feedhandler.rejected,
            },
        }

    def run_eod(self) -> dict[str, Any]:
        trades, quotes = self.rdb.drain_for_hdb()
        counts = self.hdb.persist(trades, quotes)
        self.last_eod = {**counts, "ts": utc_now()}
        return self.last_eod


PIPELINE: Pipeline | None = None


def get_pipeline() -> Pipeline:
    if PIPELINE is None:
        raise RuntimeError("Pipeline has not been started")
    return PIPELINE


def run_speed_benchmark(row_count: int) -> dict[str, Any]:
    from benchmarks import benchmark_speed as bench

    row_count = max(100, min(row_count, 1_000_000))
    started = time.perf_counter()
    fix_messages, rows = bench.generate_rows(row_count, seed=random.randint(1, 1_000_000))
    generate_seconds = time.perf_counter() - started
    parse_seconds, parsed = bench.bench_python_parse(fix_messages)

    results: list[dict[str, Any]] = [
        {
            "engine": "Python parser",
            "stage": "FIX parse",
            "ms": round(parse_seconds * 1000, 3),
            "status": f"{len(parsed):,} rows",
        },
    ]

    try:
        pandas_seconds, pandas_result = bench.bench_pandas(parsed)
        results.append(
            {
                "engine": "pandas",
                "stage": "VWAP by symbol",
                "ms": round(pandas_seconds * 1000, 3),
                "status": f"{len(pandas_result)} symbols",
            }
        )
    except ImportError:
        results.append({"engine": "pandas", "stage": "VWAP by symbol", "ms": None, "status": "not installed in this Python"})

    try:
        numpy_seconds, numpy_result = bench.bench_numpy(parsed)
        results.append(
            {
                "engine": "NumPy",
                "stage": "VWAP by symbol",
                "ms": round(numpy_seconds * 1000, 3),
                "status": f"{len(numpy_result)} symbols",
            }
        )
    except ImportError:
        results.append({"engine": "NumPy", "stage": "VWAP by symbol", "ms": None, "status": "not installed in this Python"})

    q_csv = DATA_DIR / "benchmark_ticks.csv"
    bench.write_q_csv(rows, q_csv)
    try:
        q_seconds, q_output = bench.bench_q(q_csv)
        q_lines = [line for line in q_output.splitlines() if line.strip()]
        results.append(
            {
                "engine": "q / kdb+",
                "stage": "CSV load + VWAP",
                "ms": round(q_seconds * 1000, 3) if q_seconds is not None else None,
                "status": f"{max(0, len(q_lines) - 2)} symbols",
            }
        )
    except Exception as exc:
        results.append({"engine": "q / kdb+", "stage": "CSV load + VWAP", "ms": None, "status": f"failed: {exc}"})

    return {
        "rows": row_count,
        "generated_ms": round(generate_seconds * 1000, 3),
        "ran_at": utc_now(),
        "results": results,
    }


class ConsoleReporter(threading.Thread):
    def __init__(self, pipeline: Pipeline, interval: float = 5.0) -> None:
        super().__init__(daemon=True)
        self.pipeline = pipeline
        self.interval = interval

    def run(self) -> None:
        while True:
            time.sleep(self.interval)
            snapshot = self.pipeline.snapshot()
            components = {row["name"]: row["metric"] for row in snapshot["components"]}
            print(
                "live "
                f"FIX={components['FIX Source']} "
                f"parsed={components['Feedhandler']} "
                f"TP={components['Tickerplant']} "
                f"RDB={components['RDB']} "
                f"HDB={components['HDB']} "
                f"symbols={components['Gateway']} "
                f"gaps={snapshot['data_quality']['gap_count']} "
                f"expectedSeq={snapshot['data_quality']['expected_seq']} "
                f"qDepth={snapshot['monitoring']['queue_depth']} "
                f"msgRate={snapshot['monitoring']['messages_per_second']}/s",
                flush=True,
            )


class GatewayHandler(BaseHTTPRequestHandler):
    server_version = "KdbPortfolioGateway/1.0"

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/":
            self._serve_file(STATIC_DIR / "index.html", "text/html; charset=utf-8")
        elif parsed.path == "/api/snapshot":
            self._json(get_pipeline().snapshot())
        elif parsed.path == "/api/hdb/trades":
            params = urllib.parse.parse_qs(parsed.query)
            symbol = params.get("symbol", [None])[0]
            self._json({"trades": get_pipeline().hdb.history(symbol=symbol)})
        elif parsed.path == "/api/benchmark":
            params = urllib.parse.parse_qs(parsed.query)
            rows = int(params.get("rows", ["50000"])[0])
            self._json(run_speed_benchmark(rows))
        else:
            self.send_error(HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        if self.path == "/api/eod":
            self._json(get_pipeline().run_eod())
        else:
            self.send_error(HTTPStatus.NOT_FOUND)

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _serve_file(self, path: Path, content_type: str) -> None:
        if not path.exists():
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        content = path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def _json(self, payload: Any) -> None:
        content = json.dumps(payload, allow_nan=False).encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)


def choose_server(start_port: int) -> tuple[ThreadingHTTPServer, int]:
    for port in range(start_port, start_port + 20):
        try:
            return ThreadingHTTPServer(("127.0.0.1", port), GatewayHandler), port
        except OSError as exc:
            if exc.errno not in (errno.EADDRINUSE, 48, 98, 10048):
                raise
    raise RuntimeError(f"No free local port found from {start_port} to {start_port + 19}")


def main() -> None:
    global PIPELINE
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    PIPELINE = Pipeline()
    port = int(os.environ.get("PORT", "8080"))
    server, port = choose_server(port)
    ConsoleReporter(PIPELINE).start()
    print(f"Dashboard: http://127.0.0.1:{port}", flush=True)
    print("Gateway endpoints: /api/snapshot, /api/hdb/trades, POST /api/eod", flush=True)
    print("Terminal heartbeat prints every 5 seconds. Press Ctrl+C to stop.", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down market-data demo.", flush=True)
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
