import unittest

from recorder.adapters.arcus import parse_arcus_book_msg, parse_arcus_stats_msg
from recorder.adapters.base import MarketInfo
from recorder.adapters.bulk import parse_bulk_book_msg
from recorder.adapters.lighter import LighterBookState
from recorder.adapters.ondo import parse_ondo_book_msg
from recorder.core import to_float, to_ns
from recorder.discovery import compute_overlaps
from recorder.normalize import norm_base


class TestNormalizeAndTimestamps(unittest.TestCase):
    def test_norm_base_rules(self):
        self.assertEqual(norm_base("io:TSLA"), "TSLA")
        self.assertEqual(norm_base("TSLA-USD.P"), "TSLA")
        self.assertEqual(norm_base("SOL-USD"), "SOL")
        # 禁止剥离裸 USD
        self.assertEqual(norm_base("NZDUSD"), "NZDUSD")
        self.assertEqual(norm_base("HYUNDAIUSD"), "HYUNDAIUSD")

    def test_no_aliasing(self):
        self.assertNotEqual(norm_base("SPCX-USD.P"), norm_base("SPACEX-USD"))
        self.assertNotEqual(norm_base("SKHY-USD"), norm_base("SKHYNIX-USD"))

    def test_to_ns_units_and_rfc3339(self):
        self.assertEqual(to_ns(1700000000), 1700000000_000_000_000)
        self.assertEqual(to_ns(1700000000123), 1700000000123_000_000)
        self.assertEqual(to_ns(1780410803123456), 1780410803123456_000)
        self.assertEqual(to_ns(1780410803123456789), 1780410803123456789)
        self.assertEqual(to_ns("2026-11-28T12:00:00Z"), 1795867200_000_000_000)
        self.assertIsNone(to_ns(0))
        self.assertIsNone(to_ns(None))
        self.assertIsNone(to_ns(""))

    def test_to_float_preserves_zero(self):
        self.assertEqual(to_float(0), 0.0)
        self.assertEqual(to_float("0"), 0.0)
        self.assertIsNone(to_float(None))
        self.assertIsNone(to_float(""))


class TestDiscoveryOverlap(unittest.TestCase):
    def test_five_venue_overlap_and_removal(self):
        catalogs = {
            "entropy_hl": {"TSLA": MarketInfo("TSLA", "io:TSLA"), "ONLY_HL": MarketInfo("ONLY_HL", "io:ONLY_HL")},
            "lighter": {"TSLA": MarketInfo("TSLA", "TSLA-USD", 12)},
            "ondo": {"TSLA": MarketInfo("TSLA", "TSLA-USD.P"), "SPCX": MarketInfo("SPCX", "SPCX-USD.P")},
            "bulk": {"SPACEX": MarketInfo("SPACEX", "SPACEX-USD"), "SOL": MarketInfo("SOL", "SOL-USD")},
            "arcus": {"SOL": MarketInfo("SOL", "SOL-USD", "m1"), "SKHY": MarketInfo("SKHY", "SKHY-USD", "m2")},
        }
        per_base, per_venue = compute_overlaps(catalogs, min_venues=2)
        self.assertEqual(set(per_base.keys()), {"TSLA", "SOL"})
        self.assertNotIn("ONLY_HL", per_base)
        self.assertNotIn("SPCX", per_base)
        self.assertNotIn("SPACEX", per_base)
        self.assertIn("SOL", per_venue["bulk"])
        self.assertIn("SOL", per_venue["arcus"])

        # 模拟 arcus 下线 SOL -> 仅剩 bulk 一场，不再重叠
        catalogs["arcus"].pop("SOL")
        per_base2, per_venue2 = compute_overlaps(catalogs, min_venues=2)
        self.assertNotIn("SOL", per_base2)
        self.assertNotIn("SOL", per_venue2["bulk"])


class TestAdapterParsers(unittest.TestCase):
    def test_ondo_book_top5(self):
        msg = {
            "channel": "depthBooksPerps",
            "data": [{
                "market": "NVDA-USD.P",
                "time": "2026-11-28T12:00:00Z",
                "bids": [[str(100 - i), "10"] for i in range(6)],
                "asks": [[str(101 + i), "5"] for i in range(6)],
            }],
        }
        rows = parse_ondo_book_msg(msg, {"NVDA-USD.P": "NVDA"}, local_ts_ns=123456)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["exch"], "ondo")
        self.assertEqual(rows[0]["bid1_p"], 100.0)
        self.assertEqual(rows[0]["bid5_p"], 96.0)
        self.assertEqual(rows[0]["ask5_p"], 105.0)

    def test_bulk_book_top5(self):
        msg = {
            "type": "l2Snapshot",
            "data": {
                "book": {
                    "symbol": "SOL-USD",
                    "timestamp": 1700000000123,
                    "levels": [
                        [{"px": str(200 - i), "sz": "2", "n": 1} for i in range(6)],
                        [{"px": str(201 + i), "sz": "3", "n": 1} for i in range(6)],
                    ],
                }
            },
        }
        row = parse_bulk_book_msg(msg, {"SOL-USD": "SOL"}, local_ts_ns=123456)
        self.assertIsNotNone(row)
        self.assertEqual(row["exch"], "bulk")
        self.assertEqual(row["bid5_p"], 196.0)
        self.assertEqual(row["ask5_p"], 205.0)

    def test_arcus_book_and_mark_zero_rule(self):
        book_msg = {
            "type": "channel_data",
            "channel": "l2Orderbook",
            "id": "BTC-USD",
            "contents": {
                "timestamp": 1780410803123456,
                "bids": [[str(90000 - i), "1"] for i in range(6)],
                "asks": [[str(90001 + i), "1"] for i in range(6)],
            },
        }
        row = parse_arcus_book_msg(book_msg, {"BTC-USD": "BTC"}, local_ts_ns=123456)
        self.assertEqual(row["exch"], "arcus")
        self.assertEqual(row["exch_ts_ns"], 1780410803123456_000)
        self.assertEqual(row["bid5_p"], 89996.0)

        # markPrice == "0" 必须落 None，不得回退到 oracle price
        oracle_msg = {
            "type": "channel_data",
            "channel": "oraclePrices",
            "contents": {
                "epoch": 1780410803123456789,
                "oraclePrices": {"BTC-USD": {"price": "90000.5", "markPrice": "0"}},
            },
        }
        stats = parse_arcus_stats_msg(oracle_msg, {"BTC-USD": "BTC"}, local_ts_ns=123456)
        self.assertEqual(len(stats), 1)
        self.assertIsNone(stats[0]["mark_px"])
        self.assertEqual(stats[0]["index_px"], 90000.5)

    def test_lighter_nonce_gap(self):
        state = LighterBookState()
        self.assertEqual(state.apply("update/order_book", {"begin_nonce": 1, "nonce": 2}), "ignore")
        self.assertEqual(
            state.apply("subscribed/order_book", {"nonce": 10, "bids": [{"price": "100.0", "size": "2"}], "asks": [{"price": "101.0", "size": "3"}]}),
            "ok",
        )
        self.assertEqual(state.apply("update/order_book", {"begin_nonce": 12, "nonce": 13}), "gap")
        self.assertFalse(state.synced)


if __name__ == "__main__":
    unittest.main()