"""BULK 公开行情 Adapter（l2Snapshot + ticker；不订 l2Delta）。"""

import asyncio
import time
from typing import Any

import httpx
import orjson
import websockets

from recorder.adapters.base import BaseAdapter, MarketInfo
from recorder.core import BOOK_BUFFER, DEPTH_LEVELS, STATS_BUFFER, make_book_row, make_stats_row, to_float, to_ns
from recorder.normalize import norm_base

BULK_EXCHANGE_INFO_URL = "https://mainnet-api1.bulk.trade/api/v1/exchangeInfo"
BULK_WS_URL = "wss://mainnet-ws1.bulk.trade"


def parse_bulk_book_msg(msg: dict[str, Any], active: dict[str, str], local_ts_ns: int) -> dict[str, Any] | None:
    if msg.get("type") != "l2Snapshot":
        return None
    data = msg.get("data", {})
    book = data.get("book", data)
    symbol = book.get("symbol") or data.get("symbol")
    if symbol not in active:
        return None
    levels = book.get("levels", [[], []])
    if len(levels) < 2 or not levels[0] or not levels[1]:
        return None
    bids = [(float(lvl["px"]), float(lvl["sz"])) for lvl in levels[0][:DEPTH_LEVELS]]
    asks = [(float(lvl["px"]), float(lvl["sz"])) for lvl in levels[1][:DEPTH_LEVELS]]
    return make_book_row(
        exch="bulk",
        symbol=active[symbol],
        local_ts_ns=local_ts_ns,
        exch_ts_ns=to_ns(book.get("timestamp") or data.get("timestamp")),
        bids=bids,
        asks=asks,
    )


def parse_bulk_ticker_msg(msg: dict[str, Any], active: dict[str, str], local_ts_ns: int) -> dict[str, Any] | None:
    if msg.get("type") != "ticker":
        return None
    data = msg.get("data", {})
    ticker = data.get("ticker", data)
    symbol = ticker.get("symbol") or data.get("symbol")
    if symbol not in active:
        return None
    return make_stats_row(
        exch="bulk",
        symbol=active[symbol],
        local_ts_ns=local_ts_ns,
        exch_ts_ns=to_ns(ticker.get("timestamp") or data.get("timestamp")),
        mark_px=to_float(ticker.get("markPrice")),
        index_px=to_float(ticker.get("oraclePrice")),
        current_funding_rate=to_float(ticker.get("fundingRate")),
        funding_rate=None,
        funding_timestamp_ns=None,
        open_interest=to_float(ticker.get("openInterest")),
    )


class BulkAdapter(BaseAdapter):
    exch = "bulk"

    async def discover(self, client: httpx.AsyncClient) -> dict[str, MarketInfo]:
        resp = await client.get(BULK_EXCHANGE_INFO_URL)
        resp.raise_for_status()
        payload = resp.json()
        markets = payload if isinstance(payload, list) else payload.get("symbols", payload.get("markets", []))
        result: dict[str, MarketInfo] = {}
        for item in markets:
            if item.get("status") != "TRADING":
                continue
            raw_sym = item.get("symbol")
            if not raw_sym:
                continue
            base = norm_base(raw_sym)
            result[base] = MarketInfo(base=base, raw_symbol=raw_sym)
        return result

    async def _sync_subs(self, ws, active: dict[str, str]) -> None:
        desired_map = {info.raw_symbol: base for base, info in self._desired.items()}
        to_unsub = [s for s in active if s not in desired_map]
        to_sub = [s for s in desired_map if s not in active]

        if to_unsub:
            subs = []
            for sym in to_unsub:
                subs.append({"type": "l2Snapshot", "symbol": sym, "nlevels": DEPTH_LEVELS})
                subs.append({"type": "ticker", "symbol": sym})
                del active[sym]
            await ws.send(orjson.dumps({"method": "unsubscribe", "subscription": subs}).decode())
            print(f"[bulk] 退订 {to_unsub}")

        if to_sub:
            subs = []
            for sym in to_sub:
                # 不传 aggregation 以保留原始价格粒度
                subs.append({"type": "l2Snapshot", "symbol": sym, "nlevels": DEPTH_LEVELS})
                subs.append({"type": "ticker", "symbol": sym})
                active[sym] = desired_map[sym]
            await ws.send(orjson.dumps({"method": "subscribe", "subscription": subs}).decode())
            print(f"[bulk] 订阅 {to_sub}")

    async def run(self, stop_event: asyncio.Event) -> None:
        backoff = 2.0
        while not stop_event.is_set():
            sync_task = None
            try:
                # 服务器每 30 秒发传输层 ping，websockets 自动回复 pong
                async with websockets.connect(BULK_WS_URL, ping_interval=None) as ws:
                    backoff = 2.0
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
                        row = parse_bulk_book_msg(msg, active, local_ts)
                        if row is not None:
                            self.emit_book(row)
                            continue
                        stats = parse_bulk_ticker_msg(msg, active, local_ts)
                        if stats is not None:
                            self.emit_stats(stats)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[bulk Error] {e}, {backoff:.1f}s 后重连...")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60.0)
            finally:
                if sync_task:
                    sync_task.cancel()
                    await asyncio.gather(sync_task, return_exceptions=True)