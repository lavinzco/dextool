"""Arcus 公开行情 Adapter（l2Orderbook + markets + oraclePrices；不订 l2OrderbookUpdates）。"""

import asyncio
import time
from typing import Any

import httpx
import orjson
import websockets

from recorder.adapters.base import BaseAdapter, MarketInfo
from recorder.core import BOOK_BUFFER, DEPTH_LEVELS, STATS_BUFFER, make_book_row, make_stats_row, to_float, to_ns
from recorder.normalize import norm_base

ARCUS_MARKETS_URL = "https://api.arcus.xyz/v1/markets"
ARCUS_WS_URL = "wss://api.arcus.xyz/v1/ws"


def _arcus_mark_px(raw_val: Any) -> float | None:
    """Arcus 文档规定 markPrice=='0' 表示不可用，不得回退到 oracle price。"""
    val = to_float(raw_val)
    if val is None or val == 0.0:
        return None
    return val


def parse_arcus_book_msg(msg: dict[str, Any], active: dict[str, str], local_ts_ns: int) -> dict[str, Any] | None:
    if msg.get("channel") != "l2Orderbook":
        return None
    if msg.get("type") not in ("subscribed", "channel_data"):
        return None
    sym = msg.get("id")
    if sym not in active:
        return None
    contents = msg.get("contents", {})
    raw_bids = contents.get("bids") or []
    raw_asks = contents.get("asks") or []
    bids = [(float(p), float(q)) for p, q in raw_bids[:DEPTH_LEVELS]]
    asks = [(float(p), float(q)) for p, q in raw_asks[:DEPTH_LEVELS]]
    return make_book_row(
        exch="arcus",
        symbol=active[sym],
        local_ts_ns=local_ts_ns,
        exch_ts_ns=to_ns(contents.get("timestamp")),
        bids=bids,
        asks=asks,
    )


def parse_arcus_stats_msg(msg: dict[str, Any], active: dict[str, str], local_ts_ns: int) -> list[dict[str, Any]]:
    ch = msg.get("channel")
    if ch not in ("markets", "oraclePrices"):
        return []
    if msg.get("type") not in ("subscribed", "channel_data"):
        return []
    contents = msg.get("contents", {})
    rows: list[dict[str, Any]] = []

    if ch == "markets":
        markets_dict = contents.get("markets", contents)
        items = markets_dict.values() if isinstance(markets_dict, dict) else markets_dict
        for item in items:
            if not isinstance(item, dict):
                continue
            sym = item.get("marketDisplayName") or item.get("market") or item.get("id")
            if sym not in active:
                continue
            rows.append(
                make_stats_row(
                    exch="arcus",
                    symbol=active[sym],
                    local_ts_ns=local_ts_ns,
                    exch_ts_ns=to_ns(contents.get("timestamp") or item.get("timestamp")),
                    mark_px=_arcus_mark_px(item.get("markPrice")),
                    index_px=to_float(item.get("oraclePrice")),
                    current_funding_rate=to_float(item.get("fundingRate")),
                    funding_rate=None,
                    funding_timestamp_ns=to_ns(item.get("nextFundingAt")),
                    open_interest=to_float(item.get("openInterest")),
                )
            )

    elif ch == "oraclePrices":
        batch_epoch = contents.get("epoch")
        prices = contents.get("oraclePrices", contents.get("prices", contents))
        if isinstance(prices, dict):
            iterable = prices.items()
        elif isinstance(prices, list):
            iterable = [(p.get("market") or p.get("id"), p) for p in prices if isinstance(p, dict)]
        else:
            iterable = []
        for sym, item in iterable:
            if sym not in active or not isinstance(item, dict):
                continue
            ts_ns = to_ns(item.get("markEpochNanos")) or to_ns(batch_epoch) or to_ns(item.get("oracleEpoch"))
            rows.append(
                make_stats_row(
                    exch="arcus",
                    symbol=active[sym],
                    local_ts_ns=local_ts_ns,
                    exch_ts_ns=ts_ns,
                    mark_px=_arcus_mark_px(item.get("markPrice")),
                    index_px=to_float(item.get("price")),
                )
            )

    return rows


class ArcusAdapter(BaseAdapter):
    exch = "arcus"

    async def discover(self, client: httpx.AsyncClient) -> dict[str, MarketInfo]:
        resp = await client.get(ARCUS_MARKETS_URL)
        resp.raise_for_status()
        payload = resp.json()
        markets = payload if isinstance(payload, list) else payload.get("markets", payload.get("data", []))
        result: dict[str, MarketInfo] = {}
        for item in markets:
            if item.get("type") != "PERPETUAL" or item.get("status") != "ONLINE":
                continue
            raw_sym = item.get("marketDisplayName")
            if not raw_sym:
                continue
            base = norm_base(raw_sym)
            result[base] = MarketInfo(base=base, raw_symbol=raw_sym, market_id=item.get("marketId"))
        return result

    async def _sync_subs(self, ws, active: dict[str, str]) -> None:
        desired_map = {info.raw_symbol: base for base, info in self._desired.items()}
        for sym in list(active.keys()):
            if sym not in desired_map:
                await ws.send(orjson.dumps({"type": "unsubscribe", "channel": "l2Orderbook", "id": sym}).decode())
                del active[sym]
                print(f"[arcus] 退订 {sym}")
        for sym, base in desired_map.items():
            if sym not in active:
                await ws.send(orjson.dumps({"type": "subscribe", "channel": "l2Orderbook", "id": sym, "nLevels": DEPTH_LEVELS}).decode())
                active[sym] = base
                print(f"[arcus] 订阅 {sym} ({base})")

    async def run(self, stop_event: asyncio.Event) -> None:
        backoff = 1.0
        while not stop_event.is_set():
            sync_task = None
            try:
                async with websockets.connect(ARCUS_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    backoff = 1.0
                    # 订阅全局统计频道
                    await ws.send(orjson.dumps({"type": "subscribe", "channel": "markets"}).decode())
                    await ws.send(orjson.dumps({"type": "subscribe", "channel": "oraclePrices"}).decode())

                    active: dict[str, str] = {}
                    await self._sync_subs(ws, active)
                    self._sub_changed.clear()

                    async def _watch_subs() -> None:
                        while True:
                            await self._sub_changed.wait()
                            self._sub_changed.clear()
                            await self._sync_subs(ws, active)

                    sync_task = asyncio.create_task(_watch_subs())

                    async for raw in ws:
                        if stop_event.is_set():
                            break
                        local_ts = time.time_ns()
                        msg = orjson.loads(raw)
                        row = parse_arcus_book_msg(msg, active, local_ts)
                        if row is not None:
                            self.emit_book(row)
                            continue
                        for stats in parse_arcus_stats_msg(msg, active, local_ts):
                            self.emit_stats(stats)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[arcus Error] {e}, {backoff:.1f}s 后重连...")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
            finally:
                if sync_task:
                    sync_task.cancel()
                    await asyncio.gather(sync_task, return_exceptions=True)