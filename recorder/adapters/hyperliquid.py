"""Hyperliquid 原生永续适配器（不含 HIP-3 dex 前缀标的）。"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable

import httpx
import websockets

from recorder.core import to_float, to_ns

log = logging.getLogger(__name__)

EXCH = "hyperliquid"
INFO_URL = "https://api.hyperliquid.xyz/info"
WS_URL = "wss://api.hyperliquid.xyz/ws"


def parse_hyperliquid_msg(
    msg: dict[str, Any],
    coin_to_base: dict[str, str],
    local_ts_ns: int,
) -> tuple[str, dict[str, Any]] | None:
    """解析单条 Hyperliquid 原生永续 WS 帧，返回 ('book', event) / ('stats', event) / None。"""
    ch = msg.get("channel")
    d = msg.get("data")
    if not isinstance(d, dict):
        return None
    coin = d.get("coin")
    base = coin_to_base.get(coin)
    if not base:
        return None

    if ch == "l2Book":
        levels = d.get("levels", [[], []])
        if len(levels) < 2:
            return None
        bids = [(float(x["px"]), float(x["sz"])) for x in levels[0][:5]]
        asks = [(float(x["px"]), float(x["sz"])) for x in levels[1][:5]]
        if bids and asks:
            return (
                "book",
                {
                    "local_ts_ns": local_ts_ns,
                    "exch_ts_ns": to_ns(d.get("time")),
                    "exch": EXCH,
                    "symbol": base,
                    "bids": bids,
                    "asks": asks,
                },
            )
    elif ch == "activeAssetCtx":
        ctx = d.get("ctx", {})
        return (
            "stats",
            {
                "local_ts_ns": local_ts_ns,
                "exch_ts_ns": None,  # activeAssetCtx 无交易所时间戳，严禁伪造
                "exch": EXCH,
                "symbol": base,
                "mark_px": to_float(ctx.get("markPx")),
                "index_px": to_float(ctx.get("oraclePx")),
                "current_funding_rate": to_float(ctx.get("funding")),
                "funding_interval_h": 1,
            },
        )
    return None


async def discover_symbols() -> dict[str, str]:
    """返回 {normalized_base: coin}，如 {'BTC': 'BTC'}。"""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(INFO_URL, json={"type": "meta"})
        resp.raise_for_status()
        universe = resp.json().get("universe", [])
    mapping: dict[str, str] = {}
    for item in universe:
        name = str(item.get("name", ""))
        if not name or ":" in name or item.get("isDelisted"):
            continue
        mapping[name.upper()] = name
    return mapping


async def stream_hyperliquid(
    symbol_map: dict[str, str],
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    coin_to_base = {v: k for k, v in symbol_map.items()}

    backoff = 1.5
    while not stop_event.is_set():
        ping_task = None
        try:
            async with websockets.connect(WS_URL, ping_interval=None, max_size=None) as ws:
                backoff = 1.5
                for coin in symbol_map.values():
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin}}))
                    await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": coin}}))

                async def _ping() -> None:
                    while not stop_event.is_set():
                        await asyncio.sleep(25)
                        await ws.send(json.dumps({"method": "ping"}))

                ping_task = asyncio.create_task(_ping())

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    local_ts_ns = time.time_ns()
                    msg = json.loads(raw_msg)
                    parsed = parse_hyperliquid_msg(msg, coin_to_base, local_ts_ns)
                    if parsed is None:
                        continue
                    kind, ev = parsed
                    if kind == "book":
                        on_book(ev)
                    else:
                        on_stats(ev)
        except Exception as exc:
            if not stop_event.is_set():
                log.warning("[hyperliquid] ws reconnect in %.1fs: %s", backoff, exc)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
        finally:
            if ping_task:
                ping_task.cancel()
                await asyncio.gather(ping_task, return_exceptions=True)