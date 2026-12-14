"""Entropy (Hyperliquid HIP-3, dex='io') 公开行情 Adapter。"""

import asyncio
import time
from typing import Any

import httpx
import orjson
import websockets

from recorder.adapters.base import BaseAdapter, MarketInfo
from recorder.core import BOOK_BUFFER, DEPTH_LEVELS, STATS_BUFFER, make_book_row, make_stats_row, to_float, to_ns
from recorder.normalize import norm_base

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
HL_WS_URL = "wss://api.hyperliquid.xyz/ws"
ENTROPY_DEX = "io"


def parse_hl_l2_book(msg: dict[str, Any], rev_map: dict[str, str], local_ts_ns: int) -> dict[str, Any] | None:
    if msg.get("channel") != "l2Book":
        return None
    data = msg.get("data", {})
    coin = data.get("coin")
    if coin not in rev_map:
        return None
    levels = data.get("levels", [[], []])
    if len(levels) < 2 or not levels[0] or not levels[1]:
        return None
    bids = [(float(lvl["px"]), float(lvl["sz"])) for lvl in levels[0][:DEPTH_LEVELS]]
    asks = [(float(lvl["px"]), float(lvl["sz"])) for lvl in levels[1][:DEPTH_LEVELS]]
    return make_book_row(
        exch="entropy_hl",
        symbol=rev_map[coin],
        local_ts_ns=local_ts_ns,
        exch_ts_ns=to_ns(data.get("time")),
        bids=bids,
        asks=asks,
    )


def parse_hl_asset_ctx(msg: dict[str, Any], rev_map: dict[str, str], local_ts_ns: int) -> dict[str, Any] | None:
    if msg.get("channel") != "activeAssetCtx":
        return None
    data = msg.get("data", {})
    coin = data.get("coin")
    if coin not in rev_map:
        return None
    ctx = data.get("ctx", {})
    return make_stats_row(
        exch="entropy_hl",
        symbol=rev_map[coin],
        local_ts_ns=local_ts_ns,
        exch_ts_ns=None,
        mark_px=to_float(ctx.get("markPx")),
        index_px=to_float(ctx.get("oraclePx")),
        current_funding_rate=to_float(ctx.get("funding")),
        funding_rate=None,
        funding_timestamp_ns=None,
        open_interest=to_float(ctx.get("openInterest")),
    )


class EntropyAdapter(BaseAdapter):
    exch = "entropy_hl"

    async def discover(self, client: httpx.AsyncClient) -> dict[str, MarketInfo]:
        resp = await client.post(HL_INFO_URL, json={"type": "meta", "dex": ENTROPY_DEX})
        resp.raise_for_status()
        result: dict[str, MarketInfo] = {}
        for asset in resp.json().get("universe", []):
            if asset.get("isDelisted"):
                continue
            raw_name = asset["name"]
            hl_coin = raw_name if ":" in raw_name else f"{ENTROPY_DEX}:{raw_name}"
            base = norm_base(hl_coin)
            result[base] = MarketInfo(base=base, raw_symbol=hl_coin)
        return result

    async def _heartbeat(self, ws) -> None:
        while True:
            await asyncio.sleep(30)
            await ws.send(orjson.dumps({"method": "ping"}).decode())

    async def _sync_subs(self, ws, active: dict[str, str]) -> None:
        desired_map = {info.raw_symbol: base for base, info in self._desired.items()}
        for coin in list(active.keys()):
            if coin not in desired_map:
                await ws.send(orjson.dumps({"method": "unsubscribe", "subscription": {"type": "l2Book", "coin": coin}}).decode())
                await ws.send(orjson.dumps({"method": "unsubscribe", "subscription": {"type": "activeAssetCtx", "coin": coin}}).decode())
                del active[coin]
                print(f"[entropy_hl] 退订 {coin}")
        for coin, base in desired_map.items():
            if coin not in active:
                await ws.send(orjson.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin}}).decode())
                await ws.send(orjson.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": coin}}).decode())
                active[coin] = base
                print(f"[entropy_hl] 订阅 {coin} ({base})")

    async def run(self, stop_event: asyncio.Event) -> None:
        backoff = 1.0
        while not stop_event.is_set():
            hb_task = None
            sync_task = None
            try:
                async with websockets.connect(HL_WS_URL, ping_interval=None) as ws:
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
                        row = parse_hl_l2_book(msg, active, local_ts)
                        if row is not None:
                            self.emit_book(row)
                            continue
                        stats = parse_hl_asset_ctx(msg, active, local_ts)
                        if stats is not None:
                            self.emit_stats(stats)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[entropy_hl Error] {e}, {backoff:.1f}s 后重连...")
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