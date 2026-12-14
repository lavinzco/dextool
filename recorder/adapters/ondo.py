"""Ondo Perps 公开行情 Adapter（全量快照首路 + markPricesPerps + fundingRatesPerps）。"""

import asyncio
import time
from typing import Any

import httpx
import orjson
import websockets

from recorder.adapters.base import BaseAdapter, MarketInfo
from recorder.core import BOOK_BUFFER, DEPTH_LEVELS, STATS_BUFFER, make_book_row, make_stats_row, to_float, to_ns
from recorder.normalize import norm_base

ONDO_MARKETS_URL = "https://api.ondoperps.xyz/v1/markets"
ONDO_WS_URL = "wss://api.ondoperps.xyz/ws"


def parse_ondo_book_msg(msg: dict[str, Any], active: dict[str, str], local_ts_ns: int) -> list[dict[str, Any]]:
    """解析 Ondo depthBooksPerps 帧（按全量快照处理，缺单侧则跳过）。"""
    if msg.get("channel") != "depthBooksPerps":
        return []
    items = msg.get("data", [])
    if isinstance(items, dict):
        items = [items]
    rows: list[dict[str, Any]] = []
    for item in items:
        market = item.get("market")
        if market not in active:
            continue
        raw_bids = item.get("bids") or []
        raw_asks = item.get("asks") or []
        bids = [(float(p), float(q)) for p, q in raw_bids[:DEPTH_LEVELS] if float(q) > 0]
        asks = [(float(p), float(q)) for p, q in raw_asks[:DEPTH_LEVELS] if float(q) > 0]
        row = make_book_row(
            exch="ondo",
            symbol=active[market],
            local_ts_ns=local_ts_ns,
            exch_ts_ns=to_ns(item.get("time")),
            bids=bids,
            asks=asks,
        )
        if row is not None:
            rows.append(row)
    return rows


def parse_ondo_stats_msg(msg: dict[str, Any], active: dict[str, str], local_ts_ns: int) -> list[dict[str, Any]]:
    """解析 Ondo markPricesPerps 与 fundingRatesPerps。"""
    ch = msg.get("channel")
    if ch not in ("markPricesPerps", "fundingRatesPerps"):
        return []
    items = msg.get("data", [])
    if isinstance(items, dict):
        items = [items]
    rows: list[dict[str, Any]] = []
    for item in items:
        market = item.get("market")
        if market not in active:
            continue
        if ch == "markPricesPerps":
            rows.append(
                make_stats_row(
                    exch="ondo",
                    symbol=active[market],
                    local_ts_ns=local_ts_ns,
                    exch_ts_ns=to_ns(item.get("time")),
                    mark_px=to_float(item.get("markPrice")),
                    index_px=None,
                )
            )
        elif ch == "fundingRatesPerps":
            rows.append(
                make_stats_row(
                    exch="ondo",
                    symbol=active[market],
                    local_ts_ns=local_ts_ns,
                    exch_ts_ns=to_ns(item.get("time")),
                    current_funding_rate=to_float(item.get("rate")),
                    funding_rate=None,
                    funding_timestamp_ns=to_ns(item.get("intervalEnds")),
                )
            )
    return rows


class OndoAdapter(BaseAdapter):
    exch = "ondo"

    async def discover(self, client: httpx.AsyncClient) -> dict[str, MarketInfo]:
        resp = await client.get(ONDO_MARKETS_URL)
        resp.raise_for_status()
        pairs = resp.json().get("result", {}).get("perps", {}).get("tradingPairs", [])
        result: dict[str, MarketInfo] = {}
        for item in pairs:
            # 以 disabled 为准，不以 tradingState==TRADING 放行
            if item.get("disabled") is True:
                continue
            raw_sym = item.get("market")
            if not raw_sym:
                continue
            base = norm_base(raw_sym)
            result[base] = MarketInfo(base=base, raw_symbol=raw_sym)
        return result

    async def _heartbeat(self, ws) -> None:
        # 文档空闲 180 秒断开，这里每 60 秒发应用层 ping
        while True:
            await asyncio.sleep(60)
            await ws.send(orjson.dumps({"op": "ping"}).decode())

    async def _sync_subs(self, ws, active: dict[str, str]) -> None:
        desired_map = {info.raw_symbol: base for base, info in self._desired.items()}
        to_unsub = [m for m in active if m not in desired_map]
        to_sub = [m for m in desired_map if m not in active]

        if to_unsub:
            for ch in ("depthBooksPerps", "markPricesPerps", "fundingRatesPerps"):
                await ws.send(orjson.dumps({"op": "unsubscribe", "channel": ch, "markets": to_unsub}).decode())
            for m in to_unsub:
                del active[m]
            print(f"[ondo] 退订 {to_unsub}")

        if to_sub:
            await ws.send(orjson.dumps({"op": "subscribe", "channel": "depthBooksPerps", "markets": to_sub, "limit": DEPTH_LEVELS}).decode())
            await ws.send(orjson.dumps({"op": "subscribe", "channel": "markPricesPerps", "markets": to_sub}).decode())
            await ws.send(orjson.dumps({"op": "subscribe", "channel": "fundingRatesPerps", "markets": to_sub}).decode())
            for m in to_sub:
                active[m] = desired_map[m]
            print(f"[ondo] 订阅 {to_sub}")

    async def run(self, stop_event: asyncio.Event) -> None:
        backoff = 1.0
        while not stop_event.is_set():
            hb_task = None
            sync_task = None
            try:
                async with websockets.connect(ONDO_WS_URL, ping_interval=None) as ws:
                    backoff = 1.0
                    active: dict[str, str] = {}
                    await self._sync_subs(ws, active)
                    self._sub_changed.clear()

                    hb_task = asyncio.create_task(self._heartbeat(ws))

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
                        for row in parse_ondo_book_msg(msg, active, local_ts):
                            self.emit_book(row)
                        for stats in parse_ondo_stats_msg(msg, active, local_ts):
                            self.emit_stats(stats)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[ondo Error] {e}, {backoff:.1f}s 后重连...")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
            finally:
                if hb_task:
                    hb_task.cancel()
                if sync_task:
                    sync_task.cancel()
                tasks_to_clean = [t for t in (hb_task, sync_task) if t is not None]
                if tasks_to_clean:
                    await asyncio.gather(*tasks_to_clean, return_exceptions=True)