import asyncio
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from record_arb_ticks import build_adapters
from recorder.adapters.arcus import parse_arcus_book_msg, parse_arcus_stats_msg
from recorder.adapters.base import BaseAdapter, FunctionAdapter, MarketInfo
from recorder.adapters.binance_usdm import parse_binance_msg
from recorder.adapters.bulk import parse_bulk_book_msg
from recorder.adapters.hyperliquid import parse_hyperliquid_msg
from recorder.adapters.lighter import LighterBookState
from recorder.adapters.ondo import parse_ondo_book_msg
from recorder.adapters.qfex import _parse_ts_ns as qfex_parse_ts_ns
from recorder.adapters.qfex import stream_qfex
from recorder.adapters.risex import _parse_ts_ns as risex_parse_ts_ns
from recorder.adapters.risex import extract_market_id, extract_risex_funding_stats
from recorder.core import make_book_row, to_float, to_ns
from recorder.discovery import compute_overlaps, discover_once
from recorder.normalize import norm_base
from recorder.scoring import (
    PRIORITY_CARRY_PAIRS,
    compute_bbo_cost_and_basis,
    count_sign_flips,
    is_valid_price_aligned_pair,
    score_funding_carry_window,
)
from recorder.writer import PartitionedParquetWriter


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

    def test_norm_sym_sql_preserves_bare_usd_and_matches_norm_base(self):
        # 读取 discover_arb_pipeline.py 与 run_path_c_streaming.py 的 NORM_SYM_SQL 并验证正则语义
        repo_root = Path(__file__).resolve().parent.parent
        for fname in ("discover_arb_pipeline.py", "run_path_c_streaming.py"):
            src = (repo_root / fname).read_text(encoding="utf-8")
            m = re.search(r"NORM_SYM_SQL\s*=\s*\((.*?)\)", src, flags=re.S)
            self.assertIsNotNone(m, f"{fname} missing NORM_SYM_SQL")
            sql_expr = "".join(re.findall(r'"([^"]*)"', m.group(1)))
            self.assertNotIn("[-_/]?(USDT|USDC|USD)", sql_expr)
            # 模拟 DuckDB 三层 regexp_replace
            for raw in (
                "io:TSLA",
                "TSLA-USD.P",
                "SOL-USD",
                "BTC-PERP",
                "ETH/USDC",
                "NZDUSD",
                "HYUNDAIUSD",
                "SPCX-USD.P",
                "SPACEX-USD",
                "AAPL.P",
            ):
                s = re.sub(r"^.*:", "", raw.strip().upper())
                s = re.sub(r"([-_/]USD\.P|[-_/]USD[-_/]PERP|[-_/]USDT[-_/]PERP|[-_/]PERP|[-_/]USDC|[-_/]USDT|[-_/]USD)$", "", s)
                s = re.sub(r"\.P$", "", s)
                self.assertEqual(s, norm_base(raw), f"mismatch on {raw} in {fname}")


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

    def test_discovery_preserves_cached_catalog_on_error(self):
        class _StaticAdapter(BaseAdapter):
            def __init__(self, exch: str, markets: dict[str, MarketInfo], fail: bool = False):
                super().__init__()
                self.exch = exch
                self._markets = markets
                self.fail = fail

            async def discover(self, client):
                if self.fail:
                    raise RuntimeError("timeout")
                return dict(self._markets)

            async def run(self, stop_event: asyncio.Event) -> None:
                await stop_event.wait()

        a1 = _StaticAdapter("v1", {"BTC": MarketInfo("BTC", "BTC-USD")})
        a2 = _StaticAdapter("v2", {"BTC": MarketInfo("BTC", "BTCUSDT")})
        cache: dict[str, dict[str, MarketInfo]] = {}

        per_base1, _ = asyncio.run(discover_once([a1, a2], prev_catalogs=cache))
        self.assertIn("BTC", per_base1)

        # 第二次 v2 临时超时，缓存应保住 BTC 重叠而不误退订 v1
        a2.fail = True
        per_base2, per_venue2 = asyncio.run(discover_once([a1, a2], prev_catalogs=cache))
        self.assertIn("BTC", per_base2)
        self.assertIn("BTC", per_venue2["v1"])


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

    def test_binance_and_hyperliquid_preserve_zero_funding(self):
        b_msg = {
            "stream": "btcusdt@markPrice@1s",
            "data": {"s": "BTCUSDT", "E": 1700000000123, "p": "90000.5", "i": "90001.0", "r": 0.0},
        }
        parsed_b = parse_binance_msg(b_msg, {"BTCUSDT": "BTC"}, local_ts_ns=999)
        self.assertIsNotNone(parsed_b)
        kind_b, ev_b = parsed_b
        self.assertEqual(kind_b, "stats")
        self.assertEqual(ev_b["current_funding_rate"], 0.0)
        self.assertEqual(ev_b["funding_interval_h"], 8)
        self.assertEqual(ev_b["exch_ts_ns"], 1700000000123_000_000)

        h_msg = {
            "channel": "activeAssetCtx",
            "data": {"coin": "BTC", "ctx": {"markPx": "90000.5", "oraclePx": "90001.0", "funding": 0}},
        }
        parsed_h = parse_hyperliquid_msg(h_msg, {"BTC": "BTC"}, local_ts_ns=999)
        self.assertIsNotNone(parsed_h)
        kind_h, ev_h = parsed_h
        self.assertEqual(kind_h, "stats")
        self.assertEqual(ev_h["current_funding_rate"], 0.0)
        self.assertIsNone(ev_h["exch_ts_ns"])

    def test_risex_market_id_zero_and_shared_ts(self):
        self.assertEqual(extract_market_id({"market_id": 0}, {}), "0")
        self.assertEqual(extract_market_id({}, {"market_id": 0}), "0")
        self.assertEqual(extract_market_id({}, {}), "")
        # 16 位微秒时间戳不再落入空洞
        self.assertEqual(risex_parse_ts_ns(1780410803123456), 1780410803123456_000)
        self.assertEqual(qfex_parse_ts_ns(1700000000), 1700000000_000_000_000)
        self.assertEqual(qfex_parse_ts_ns(1780410803123456), 1780410803123456_000)

        # RISEx 实测 predicted_funding_rate="0"，必须读取 current_funding_rate
        raw_mkt = {
            "market_id": "1",
            "mark_price": "46919.53",
            "index_price": "46925.71",
            "open_interest": "132.58",
            "funding_interval": "3600000000000",
            "next_funding_time": "1797249600000000000",
            "predicted_funding_rate": "0",
            "current_funding_rate": "0.000009302089232952",
        }
        ev, fr, iv_h = extract_risex_funding_stats(raw_mkt, "BTC", local_ts_ns=123456)
        self.assertAlmostEqual(fr, 0.000009302089232952)
        self.assertEqual(iv_h, 1)
        self.assertAlmostEqual(ev["current_funding_rate"], 0.000009302089232952)
        self.assertAlmostEqual(ev["open_interest"], 132.58)
        self.assertEqual(ev["funding_timestamp_ns"], 1797249600000000000)

    def test_qfex_reconnect_resets_stale_single_side_book(self):
        stop_event = asyncio.Event()
        emitted_books: list[dict] = []
        attempt = {"n": 0}

        class _FakeWS:
            def __init__(self, frames: list[str], fail_after: bool = False):
                self._frames = list(frames)
                self._fail_after = fail_after

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, _payload: str):
                return None

            def __aiter__(self):
                return self

            async def __anext__(self):
                if self._frames:
                    return self._frames.pop(0)
                if self._fail_after:
                    raise ConnectionError("simulated disconnect")
                stop_event.set()
                raise StopAsyncIteration

        def _fake_connect(*_args, **_kwargs):
            attempt["n"] += 1
            if attempt["n"] == 1:
                # 首次连接仅推 bid 后断线
                return _FakeWS(
                    ['{"type":"level2","symbol":"AAPL-USD","bid":[["100","2"]]}'],
                    fail_after=True,
                )
            # 重连后仅推 ask -> 不应与断线前的 bid 拼接成虚假双边盘口
            return _FakeWS(
                ['{"type":"level2","symbol":"AAPL-USD","ask":[["101","3"]]}'],
                fail_after=False,
            )

        async def _noop_sleep(_s: float):
            return None

        with patch("recorder.adapters.qfex.websockets.connect", side_effect=_fake_connect), patch(
            "recorder.adapters.qfex.asyncio.sleep", side_effect=_noop_sleep
        ):
            asyncio.run(stream_qfex({"AAPL": "AAPL-USD"}, emitted_books.append, lambda _: None, stop_event))

        self.assertEqual(emitted_books, [])


class TestPartitionedParquetWriter(unittest.TestCase):
    def test_dedup_heartbeat_and_both_event_formats(self):
        with tempfile.TemporaryDirectory() as tmp:
            writer = PartitionedParquetWriter(tmp, max_buffer_rows=2, heartbeat_keep_s=30.0)
            t0 = 1_700_000_000_000_000_000

            # 1) 新适配器嵌套格式
            writer.add_book({
                "exch": "binance_usdm",
                "symbol": "BTC",
                "local_ts_ns": t0,
                "exch_ts_ns": t0,
                "bids": [(90000.0, 1.0)],
                "asks": [(90001.0, 1.0)],
            })
            # 10s 内相同盘口应被去重
            writer.add_book({
                "exch": "binance_usdm",
                "symbol": "BTC",
                "local_ts_ns": t0 + 10_000_000_000,
                "exch_ts_ns": t0 + 10_000_000_000,
                "bids": [(90000.0, 1.0)],
                "asks": [(90001.0, 1.0)],
            })
            self.assertEqual(writer.dropped_dup_books, 1)
            self.assertEqual(len(writer._book_buf), 1)

            # 30s 后相同盘口作为心跳保留，且触发 _flush_needed（不阻塞同步写盘）
            writer.add_book({
                "exch": "binance_usdm",
                "symbol": "BTC",
                "local_ts_ns": t0 + 30_000_000_000,
                "exch_ts_ns": t0 + 30_000_000_000,
                "bids": [(90000.0, 1.0)],
                "asks": [(90001.0, 1.0)],
            })
            self.assertEqual(len(writer._book_buf), 2)
            self.assertTrue(writer._flush_needed.is_set())

            # 2) 旧适配器 make_book_row 扁平格式
            flat_row = make_book_row(
                exch="arcus",
                symbol="BTC",
                local_ts_ns=t0,
                exch_ts_ns=t0,
                bids=[(90000.0, 2.0)],
                asks=[(90002.0, 3.0)],
                last_updated_at_ns=t0 - 1000,
            )
            writer.add_book(flat_row)
            self.assertEqual(len(writer._book_buf), 3)
            self.assertEqual(writer._book_buf[-1]["last_updated_at_ns"], t0 - 1000)

    def test_stats_preserves_zero_and_flush_failure_retains_buffer(self):
        with tempfile.TemporaryDirectory() as tmp:
            writer = PartitionedParquetWriter(tmp)
            writer.add_stats({
                "exch": "binance_usdm",
                "symbol": "BTC",
                "local_ts_ns": 1_700_000_000_000_000_000,
                "current_funding_rate": 0.0,
            })
            self.assertEqual(writer._stats_buf[0]["current_funding_rate"], 0.0)
            self.assertEqual(writer._stats_buf[0]["funding_interval_h"], 8)

            # 模拟写盘失败 -> 缓冲行必须完整保留，不得丢失
            with patch.object(writer, "_write_partitioned", side_effect=OSError("disk full")):
                written_sync = writer.flush_stats()
                written_async = asyncio.run(writer.flush_stats_async())
            self.assertEqual(written_sync, 0)
            self.assertEqual(written_async, 0)
            self.assertEqual(len(writer._stats_buf), 1)

            # 下次恢复成功后才清空缓冲
            with patch.object(writer, "_write_partitioned", return_value=1):
                written_ok = asyncio.run(writer.flush_stats_async())
            self.assertEqual(written_ok, 1)
            self.assertEqual(len(writer._stats_buf), 0)


class TestUnifiedRecorderAndAnalysis(unittest.TestCase):
    def test_build_adapters_registers_all_14_venues(self):
        adapters = build_adapters()
        exchs = {a.exch for a in adapters}
        self.assertEqual(
            exchs,
            {
                "entropy_hl",
                "lighter",
                "ondo",
                "bulk",
                "arcus",
                "binance_usdm",
                "coinbase",
                "hyperliquid",
                "popdex",
                "qfex",
                "aftermath",
                "bullet",
                "derive_perp",
                "risex",
            },
        )
        subset = build_adapters(["qfex", "risex"])
        self.assertEqual({a.exch for a in subset}, {"qfex", "risex"})
        with self.assertRaises(ValueError):
            build_adapters(["unknown_dex"])

    def test_function_adapter_hot_target_reload_and_sinks(self):
        seen_maps: list[dict[str, str]] = []
        emitted: list[dict] = []
        stop_event = asyncio.Event()

        async def _discover():
            return {"BTC": "BTC-USD"}

        async def _stream(sym_map, on_book, _on_stats, sub_stop):
            seen_maps.append(dict(sym_map))
            on_book({"exch": "mock", "symbol": next(iter(sym_map))})
            await sub_stop.wait()

        adapter = FunctionAdapter("mock", _discover, _stream)
        adapter.set_sinks(emitted.append, lambda _: None)
        adapter.set_targets({"BTC": MarketInfo("BTC", "BTC-USD")})

        async def _drive():
            task = asyncio.create_task(adapter.run(stop_event))
            await asyncio.sleep(0.02)
            # 热更新标的集合应触发旧 stream 优雅停止并用新标的重启
            adapter.set_targets({"ETH": MarketInfo("ETH", "ETH-USD")})
            await asyncio.sleep(0.02)
            stop_event.set()
            await task

        asyncio.run(_drive())
        self.assertEqual(seen_maps, [{"BTC": "BTC-USD"}, {"ETH": "ETH-USD"}])
        self.assertEqual([e["symbol"] for e in emitted], ["BTC", "ETH"])

    def test_analyze_49h_funding_detect_columns_supports_current_schema(self):
        try:
            from analyze_49h_funding import canonical_symbol, detect_columns
        except ImportError:
            self.skipTest("numpy/pandas not installed in current environment")

        cols = detect_columns(["local_ts_ns", "exch_ts_ns", "exch", "symbol", "mark_px", "current_funding_rate"])
        self.assertEqual(cols["ts"], "local_ts_ns")
        self.assertEqual(cols["venue"], "exch")
        self.assertEqual(cols["funding"], "current_funding_rate")

        legacy = detect_columns(["ts_ms", "venue", "symbol", "funding_rate"])
        self.assertEqual(legacy["ts"], "ts_ms")
        self.assertEqual(legacy["venue"], "venue")
        self.assertEqual(canonical_symbol("TSLA-USD.P"), "TSLA")
        self.assertEqual(canonical_symbol("NZDUSD"), "NZDUSD")


class TestCarryScoringAndCrossCurrencyGuard(unittest.TestCase):
    def test_cross_currency_1pct_guard_blocks_qfex_asia_equities(self):
        # qfex 本币计价 vs USD 计价必须被硬拦截
        self.assertFalse(is_valid_price_aligned_pair(1_244_774.0, 955.0))   # SKHYNIX KRW vs USD
        self.assertFalse(is_valid_price_aligned_pair(184_455.0, 139.0))     # SAMSUNG KRW vs USD
        self.assertFalse(is_valid_price_aligned_pair(40.5, 6.14))           # CXMT CNH vs USD
        self.assertFalse(is_valid_price_aligned_pair(None, 100.0))
        self.assertFalse(is_valid_price_aligned_pair(0.0, 100.0))
        # 同币种且偏离 < 1% 放行
        self.assertTrue(is_valid_price_aligned_pair(6000.0, 6002.0))
        self.assertFalse(is_valid_price_aligned_pair(6000.0, 6070.0))

    def test_bbo_cost_and_basis_uses_orderbook_only(self):
        res = compute_bbo_cost_and_basis(
            short_bid1=6000.5, short_ask1=6001.1,
            long_bid1=6000.0, long_ask1=6000.6,
        )
        self.assertAlmostEqual(res["short_spread_bps"], (0.6 / 6000.8) * 10_000.0, places=3)
        self.assertAlmostEqual(res["long_spread_bps"], (0.6 / 6000.3) * 10_000.0, places=3)
        self.assertGreater(res["bbo_mid_diff_bps"], 0.0)
        with self.assertRaises(ValueError):
            compute_bbo_cost_and_basis(100.0, 99.0, 100.0, 101.0)

    def test_rolling_sustainability_scorer_beats_transient_spike(self):
        # 稳态 0-flip 低点差标的（如 US500 bulk/qfex vs derive_perp，约 60% APR，1.1 bps 双边点差）
        steady_rates = [0.00007] * 12
        steady = score_funding_carry_window(steady_rates, rt_spread_bps=1.1)

        # 瞬时脉冲 + 频繁翻转 + 高点差标的（如 popdex 2-4h 冲高后回落翻转，20 bps 点差）
        spiky_rates = [0.00001, -0.00002, 0.00001, -0.00003, 0.00002, -0.00001, 0.0, -0.00001, 0.00002, 0.0004, 0.0005, 0.0006]
        spiky = score_funding_carry_window(spiky_rates, rt_spread_bps=20.0)

        self.assertTrue(steady["is_zero_flip"])
        self.assertTrue(steady["low_spread"])
        self.assertEqual(count_sign_flips(steady_rates), 0)
        self.assertGreater(spiky["flip_count_12h"], 2)
        self.assertLess(spiky["flip_penalty"], 0.5)
        self.assertGreater(steady["carry_score"], spiky["carry_score"])
        self.assertGreaterEqual(len(PRIORITY_CARRY_PAIRS), 6)


if __name__ == "__main__":
    unittest.main()
