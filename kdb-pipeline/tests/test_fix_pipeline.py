import queue
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.kdb_pipeline_demo.app import FeedHandler, MarketEvent, RdbSubscriber, TickerPlant, build_fix, latency_ms, percentile


class FixPipelineTests(unittest.TestCase):
    def test_feedhandler_parses_trade_message(self):
        raw = build_fix(
            {
                35: "X",
                34: 7,
                52: "2026-07-25T12:00:00Z",
                55: "AAPL",
                268: 1,
                279: 0,
                269: 2,
                270: "201.25",
                271: 300,
            }
        )
        event = FeedHandler.parse_fix(raw)

        self.assertEqual(event["35"], "X")
        self.assertEqual(event["55"], "AAPL")
        self.assertEqual(event["269"], "2")

    def test_tickerplant_logs_and_fans_out(self):
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            plant = TickerPlant(tmp_path / "tp.jsonl")
            sub = plant.subscribe()
            event = MarketEvent("trade", "MSFT", 125.5, 200, "trade", "source", "receive", 1, "raw")

            plant.publish(event)

            self.assertEqual(plant.published, 1)
            self.assertEqual(sub.get_nowait().symbol, "MSFT")
            self.assertIn("MSFT", (tmp_path / "tp.jsonl").read_text())

    def test_feedhandler_detects_sequence_gap_leniently(self):
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            plant = TickerPlant(tmp_path / "tp.jsonl")
            handler = FeedHandler(queue.Queue(), plant, gap_log_path=tmp_path / "gaps.jsonl")

            self.assertEqual(handler.observe_sequence(1), "ok")
            self.assertEqual(handler.observe_sequence(4), "gap")
            snapshot = handler.sequence_snapshot()

            self.assertEqual(snapshot["expected_seq"], 5)
            self.assertEqual(snapshot["gap_count"], 1)
            self.assertEqual(snapshot["latest_gap"]["from"], 2)
            self.assertEqual(snapshot["latest_gap"]["to"], 3)
            self.assertIn('"from":2', (tmp_path / "gaps.jsonl").read_text())

    def test_feedhandler_marks_duplicate_sequence(self):
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            plant = TickerPlant(tmp_path / "tp.jsonl")
            handler = FeedHandler(queue.Queue(), plant, gap_log_path=tmp_path / "gaps.jsonl")

            self.assertEqual(handler.observe_sequence(1), "ok")
            self.assertEqual(handler.observe_sequence(1), "duplicate")

            self.assertEqual(handler.sequence_snapshot()["duplicates"], 1)

    def test_latency_helpers_compute_percentiles(self):
        self.assertEqual(percentile([1.0, 2.0, 3.0, 100.0], 0.50), 3.0)
        self.assertEqual(percentile([1.0, 2.0, 3.0, 100.0], 0.99), 100.0)
        self.assertEqual(latency_ms("2026-07-26T00:00:00.000+00:00", "2026-07-26T00:00:00.010+00:00"), 10.0)

    def test_rdb_reconstructs_l2_book_metrics(self):
        rdb = RdbSubscriber(queue.Queue())
        updates = [
            MarketEvent("quote", "AAPL", 100.00, 500, "bid", "source", "receive", 1, "raw"),
            MarketEvent("quote", "AAPL", 99.95, 800, "bid", "source", "receive", 2, "raw"),
            MarketEvent("quote", "AAPL", 100.05, 300, "ask", "source", "receive", 3, "raw"),
            MarketEvent("quote", "AAPL", 100.10, 700, "ask", "source", "receive", 4, "raw"),
        ]

        for event in updates:
            rdb.apply_book_update(event)

        book = rdb.book_snapshot(depth=2)
        summary = book["summaries"][0]

        self.assertEqual(summary["best_bid"], 100.00)
        self.assertEqual(summary["best_ask"], 100.05)
        self.assertEqual(summary["bid_depth"], 1300)
        self.assertEqual(summary["ask_depth"], 1000)
        self.assertEqual(summary["imbalance"], round(1300 / 2300, 4))

    def test_rdb_uncrosses_stale_book_levels(self):
        rdb = RdbSubscriber(queue.Queue())
        rdb.apply_book_update(MarketEvent("quote", "AAPL", 100.00, 500, "bid", "source", "receive", 1, "raw"))
        rdb.apply_book_update(MarketEvent("quote", "AAPL", 99.95, 300, "ask", "source", "receive", 2, "raw"))

        summary = rdb.book_snapshot(depth=1)["summaries"][0]

        self.assertIsNone(summary["best_bid"])
        self.assertEqual(summary["best_ask"], 99.95)
        self.assertIsNone(summary["spread"])


if __name__ == "__main__":
    unittest.main()
