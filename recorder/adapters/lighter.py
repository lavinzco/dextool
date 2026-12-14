"""Lighter 公开行情 Adapter（保留本地订单簿快照+增量与 nonce 断序重订语义）。"""

import asyncio
import time
from typing import Any

import httpx
import orjson
import websockets

from recorder.adapters.base import BaseAdapter, MarketInfo
from recorder.core import BOOK_BUFFER, DEPTH_LEVELS, STATS_BUFFER, make_book_row, make_stats_row, to_float, to_ns
from recorder.normalize import norm_base

LIGHTER_DETAILS_URL = "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails"
LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"


class LighterBookState:
    """Lighter 单个市场的本地订单簿状态机（价格用 str 做 key，严格校验 nonce）。"""

    def __init__(self) -> None:
        self.bids: dict[str, float] = {}
        self.asks: dict[str, float] = {}
        self.nonce: int | None = None
        self.synced: bool = False

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.nonce = None
        self.synced = False

    def apply(self, msg_type: str, ob: dict[str, Any]) -> str:
        """
        返回状态: 'ok' | 'gap' | 'ignore'
        """
        if msg_type == "subscribed/order_book":
            self.bids.clear()
            self.asks.clear()
            for side in ("bids", "asks"):
                target = self.bids if side == "bids" else self.asks
                for lvl in ob.get(side, []):
                    px_str = str(lvl["price"])
                    sz = float(lvl["size"])
                    if sz > 0.0:
                        target[px_str] = sz
            self.nonce = ob.get("nonce")
            self.synced = True
            return "ok"

        if msg_type == "update/order_book":
            if not self.synced:
                return "ignore"
            if ob.get("begin_nonce") != self.nonce:
                self.reset()
                return "gap"
            for side in ("bids", "asks"):
                target = self.bids if side == "bids" else self.asks
                for lvl in ob.get(side, []):
                    px_str = str(lvl["price"])
                    sz = float(lvl["size"])
                    if sz == 0.0:
                        target.pop(px_str, None)
                    else:
                        target[px_str] = sz
            self.nonce = ob.get("nonce")
            return "ok"

        return "ignore"

    def top_levels(self, depth: int = DEPTH_LEVELS) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
        top_bids = [
            (float(px), sz)
            for px, sz in sorted(self.bids.items(), key=lambda x: float(x[0]), reverse=True)[:depth]
        ]
        top_asks = [
            (float(px), sz)
            for px, sz in sorted(self.asks.items(), key=lambda x: float(x[0]))[:depth]
        ]
        return top_bids, top_asks


class LighterAdapter(BaseAdapter):
    exch = "lighter"

    async def discover(self, client: httpx.AsyncClient) -> dict[str, MarketInfo]:
        resp = await client.get(LIGHTER_DETAILS_URL)
        resp.raise_for_status()
        result: dict[str, MarketInfo] = {}
        for item in resp.json().get("order_book_details", []):
            if item.get("status") not in (None, "active"):
                continue
            raw_sym = item["symbol"]
            base = norm_base(raw_sym)
            result[base] = MarketInfo(base=base, raw_symbol=raw_sym, market_id=int(item["market_id"]))
        return result

    async def _sync_subs(self, ws, active: dict[int, str], books: dict[int, LighterBookState]) -> None:
        desired_map = {int(info.market_id): base for base, info in self._desired.items()}
        for m_id in list(active.keys()):
            if m_id not in desired_map:
                await ws.send(orjson.dumps({"type": "unsubscribe", "channel": f"order_book/{m_id}"}).decode())
                await ws.send(orjson.dumps({"type": "unsubscribe", "channel": f"market_stats/{m_id}"}).decode())
                del active[m_id]
                books.pop(m_id, None)
                print(f"[lighter] 退订 market_id={m_id}")
        for m_id, base in desired_map.items():
            if m_id not in active:
                active[m_id] = base
                books[m_id] = LighterBookState()
                await ws.send(orjson.dumps({"type": "subscribe", "channel": f"order_book/{m_id}"}).decode())
                await ws.send(orjson.dumps({"type": "subscribe", "channel": f"market_stats/{m_id}"}).decode())
                print(f"[lighter] 订阅 market_id={m_id} ({base})")

    async def run(self, stop_event: asyncio.Event) -> None:
        backoff = 1.0
        while not stop_event.is_set():
            sync_task = None
            try:
                async with websockets.connect(LIGHTER_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                    backoff = 1.0
                    active: dict[int, str] = {}
                    books: dict[int, LighterBookState] = {}
                    await self._sync_subs(ws, active, books)
                    self._sub_changed.clear()

                    async def _watch_subs() -> None:
                        while True:
                            await self._sub_changed.wait()
                            self._sub_changed.clear()
                            await self._sync_subs(ws, active, books)

                    sync_task = asyncio.create_task(_watch_subs())

                    async for raw in ws:
                        if stop_event.is_set():
                            break
                        local_ts = time.time_ns()
                        msg = orjson.loads(raw)
                        msg_type = msg.get("type", "")
                        channel = msg.get("channel", "")

                        if channel.startswith("order_book:"):
                            m_id = int(channel.split(":")[1])
                            if m_id not in books:
                                continue
                            ob = msg.get("order_book", {})
                            status = books[m_id].apply(msg_type, ob)
                            if status == "gap":
                                print(f"[lighter Nonce Gap] market_id={m_id}，退订重订...")
                                await ws.send(orjson.dumps({"type": "unsubscribe", "channel": f"order_book/{m_id}"}).decode())
                                await ws.send(orjson.dumps({"type": "subscribe", "channel": f"order_book/{m_id}"}).decode())
                                continue
                            if status != "ok":
                                continue
                            top_bids, top_asks = books[m_id].top_levels(DEPTH_LEVELS)
                            row = make_book_row(
                                exch="lighter",
                                symbol=active[m_id],
                                local_ts_ns=local_ts,
                                exch_ts_ns=to_ns(msg.get("timestamp")),
                                bids=top_bids,
                                asks=top_asks,
                                last_updated_at_ns=to_ns(ob.get("last_updated_at")),
                            )
                            if row is not None:
                                self.emit_book(row)

                        elif channel.startswith("market_stats:"):
                            stats = msg.get("market_stats", {})
                            m_id = stats.get("market_id")
                            if m_id is None:
                                m_id = int(channel.split(":")[1])
                            m_id = int(m_id)
                            if m_id not in active:
                                continue
                            self.emit_stats(
                                make_stats_row(
                                    exch="lighter",
                                    symbol=active[m_id],
                                    local_ts_ns=local_ts,
                                    exch_ts_ns=to_ns(msg.get("timestamp")),
                                    mark_px=to_float(stats.get("mark_price")),
                                    index_px=to_float(stats.get("index_price")),
                                    current_funding_rate=to_float(stats.get("current_funding_rate")),
                                    funding_rate=to_float(stats.get("funding_rate")),
                                    funding_timestamp_ns=to_ns(stats.get("funding_timestamp")),
                                    open_interest=to_float(stats.get("open_interest")),
                                )
                            )
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[lighter Error] {e}, {backoff:.1f}s 后重连...")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
            finally:
                if sync_task:
                    sync_task.cancel()
                    await asyncio.gather(sync_task, return_exceptions=True)