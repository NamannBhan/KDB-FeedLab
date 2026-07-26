from __future__ import annotations

import argparse
import csv
import random
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
SYMBOLS = ("AAPL", "MSFT", "NVDA", "JPM", "SPY", "TSLA")
SIDES = ("bid", "ask", "trade")


def generate_rows(count: int, seed: int) -> tuple[list[str], list[tuple[int, str, str, float, int]]]:
    random.seed(seed)
    mid = {symbol: random.uniform(95, 245) for symbol in SYMBOLS}
    fix_messages: list[str] = []
    rows: list[tuple[int, str, str, float, int]] = []

    for seq in range(1, count + 1):
        symbol = random.choice(SYMBOLS)
        mid[symbol] = max(10.0, mid[symbol] + random.gauss(0, 0.18))
        side = random.choices(SIDES, weights=(31, 31, 38), k=1)[0]
        side_code = {"bid": "0", "ask": "1", "trade": "2"}[side]
        offset = 0 if side == "trade" else (-0.02 if side == "bid" else 0.02)
        price = round(mid[symbol] + offset, 2)
        size = random.randint(1, 25) * 100
        fix_messages.append(
            f"8=FIX.4.4|35=X|34={seq}|52=2026-07-25T12:00:00.000Z|55={symbol}|268=1|279=0|269={side_code}|270={price}|271={size}|10=000|"
        )
        rows.append((seq, symbol, side, price, size))
    return fix_messages, rows


def parse_fix(raw: str) -> dict[str, str]:
    return dict(part.split("=", 1) for part in raw.split("|") if "=" in part)


def bench_python_parse(fix_messages: list[str]) -> tuple[float, list[dict[str, Any]]]:
    side_map = {"0": "bid", "1": "ask", "2": "trade"}
    start = time.perf_counter()
    parsed = []
    for raw in fix_messages:
        msg = parse_fix(raw)
        parsed.append(
            {
                "seq": int(msg["34"]),
                "sym": msg["55"],
                "side": side_map[msg["269"]],
                "price": float(msg["270"]),
                "size": int(msg["271"]),
            }
        )
    return time.perf_counter() - start, parsed


def bench_pandas(parsed: list[dict[str, Any]]) -> tuple[float, dict[str, float]]:
    import pandas as pd

    start = time.perf_counter()
    df = pd.DataFrame.from_records(parsed)
    trades = df[df["side"] == "trade"].copy()
    trades["notional"] = trades["price"] * trades["size"]
    result = (trades.groupby("sym")["notional"].sum() / trades.groupby("sym")["size"].sum()).to_dict()
    return time.perf_counter() - start, result


def bench_numpy(parsed: list[dict[str, Any]]) -> tuple[float, dict[str, float]]:
    import numpy as np

    start = time.perf_counter()
    sym = np.array([row["sym"] for row in parsed])
    side = np.array([row["side"] for row in parsed])
    price = np.array([row["price"] for row in parsed], dtype=np.float64)
    size = np.array([row["size"] for row in parsed], dtype=np.float64)
    mask = side == "trade"
    result = {}
    for name in np.unique(sym[mask]):
        symbol_mask = mask & (sym == name)
        result[str(name)] = float((price[symbol_mask] * size[symbol_mask]).sum() / size[symbol_mask].sum())
    return time.perf_counter() - start, result


def write_q_csv(rows: list[tuple[int, str, str, float, int]], csv_path: Path) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with csv_path.open("w", newline="", encoding="utf-8") as fp:
        csv.writer(fp).writerows(rows)


def bench_q(csv_path: Path, timeout_seconds: float = 5.0) -> tuple[float | None, str]:
    q_bin = shutil.which("q") or "/Users/namannbhan/.kx/bin/q"
    if not Path(q_bin).exists():
        return None, "q not found"
    command = [q_bin, str(ROOT / "q" / "benchmark.q"), str(csv_path), "-q"]
    start = time.perf_counter()
    completed = subprocess.run(command, capture_output=True, text=True, check=True, timeout=timeout_seconds)
    return time.perf_counter() - start, completed.stdout.strip()


def ms(seconds: float | None) -> str:
    return "skipped" if seconds is None else f"{seconds * 1000:,.2f} ms"


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare pandas, NumPy, and q on normalized market-data rows.")
    parser.add_argument("--rows", type=int, default=100_000, help="Number of simulated FIX messages.")
    parser.add_argument("--seed", type=int, default=7, help="Random seed for repeatable data.")
    args = parser.parse_args()

    print(f"Generating {args.rows:,} simulated FIX messages...", flush=True)
    fix_messages, rows = generate_rows(args.rows, args.seed)
    print("Parsing FIX into normalized rows...", flush=True)
    parse_seconds, parsed = bench_python_parse(fix_messages)

    results: list[tuple[str, float | None, str]] = [
        ("Python FIX parse to normalized rows", parse_seconds, f"{len(parsed):,} rows"),
    ]

    try:
        print("Running pandas VWAP...", flush=True)
        pandas_seconds, pandas_result = bench_pandas(parsed)
        results.append(("pandas DataFrame + VWAP by symbol", pandas_seconds, f"{len(pandas_result)} symbols"))
    except ImportError:
        results.append(("pandas DataFrame + VWAP by symbol", None, "install pandas to run"))

    try:
        print("Running NumPy VWAP...", flush=True)
        numpy_seconds, numpy_result = bench_numpy(parsed)
        results.append(("NumPy arrays + VWAP by symbol", numpy_seconds, f"{len(numpy_result)} symbols"))
    except ImportError:
        results.append(("NumPy arrays + VWAP by symbol", None, "install numpy to run"))

    q_csv = ROOT / "data" / "benchmark_ticks.csv"
    print("Writing normalized rows for q...", flush=True)
    write_q_csv(rows, q_csv)
    try:
        print("Running q VWAP...", flush=True)
        q_seconds, q_output = bench_q(q_csv)
        q_lines = [line for line in q_output.splitlines() if line.strip()]
        results.append(("q load CSV + VWAP by symbol", q_seconds, f"{max(0, len(q_lines) - 2)} symbols"))
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError) as exc:
        results.append(("q load CSV + VWAP by symbol", None, f"q failed: {exc}"))

    print("\nBenchmark results", flush=True)
    print("-----------------", flush=True)
    for name, seconds, detail in results:
        print(f"{name:<38} {ms(seconds):>14}   {detail}", flush=True)

    print("\nNote: timings vary by machine and include different work per layer.", flush=True)
    print("Use this to discuss tradeoffs, not as a universal claim that one tool always wins.", flush=True)


if __name__ == "__main__":
    main()
