"""Hyperliquid 原生永续适配器（不含 HIP-3 dex 前缀标的）。"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Callable

import httpx
import websockets

EXCH = "hyperliquid"
INFO_URL = "https://api.hyperliquid.xyz/info"
WS_URL = "wss://api.hyperliquid.xyz/ws"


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

    while not stop_event.is_set():
        ping_task = None
        try:
            async with websockets.connect(WS_URL, ping_interval=None, max_size=None) as ws:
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
                    ch = msg.get("channel")
                    d = msg.get("data")
                    if not isinstance(d, dict):
                        continue

                    coin = d.get("coin")
                    base = coin_to_base.get(coin)
                    if not base:
                        continue

                    if ch == "l2Book":
                        levels = d.get("levels", [[], []])
                        bids = [(float(x["px"]), float(x["sz"])) for x in levels[0][:5]]
                        asks = [(float(x["px"]), float(x["sz"])) for x in levels[1][:5]]
                        exch_ts_ns = int(d["time"]) * 1_000_000 if d.get("time") is not None else None
                        if bids and asks:
                            on_book({
                                "local_ts_ns": local_ts_ns,
                                "exch_ts_ns": exch_ts_ns,
                                "exch": EXCH,
                                "symbol": base,
                                "bids": bids,
                                "asks": asks,
                            })
                    elif ch == "activeAssetCtx":
                        ctx = d.get("ctx", {})
                        on_stats({
                            "local_ts_ns": local_ts_ns,
                            "exch_ts_ns": None,  # activeAssetCtx 无交易所时间戳，严禁伪造
                            "exch": EXCH,
                            "symbol": base,
                            "mark_px": float(ctx["markPx"]) if ctx.get("markPx") else None,
                            "index_px": float(ctx["oraclePx"]) if ctx.get("oraclePx") else None,
                            "current_funding_rate": float(ctx["funding"]) if ctx.get("funding") else None,
                            "funding_interval_h": 1,
                        })
        except Exception:
            if not stop_event.is_set():
                await asyncio.sleep(1.5)
        finally:
            if ping_task:
                ping_task.cancel()