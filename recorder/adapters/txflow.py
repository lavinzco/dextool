"""TxFlow 主网永续适配器（REST /info + WS /api-ws，10s 心跳）。"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Callable

import httpx
import websockets

EXCH = "txflow"
INFO_URL = "https://rpc.txflow.com/info"
WS_URL = "wss://rpc.txflow.com/api-ws"
HEADERS = {"x-api-version": "2026-08-16"}


async def discover_symbols() -> dict[str, str]:
    """
    通过 POST /info 获取永续市场列表，返回 {normalized_base: asset_id_str}（如 {'BTC': '0', 'ETH': '1'}）。
    """
    async with httpx.AsyncClient(timeout=15.0, headers=HEADERS) as client:
        resp = await client.post(INFO_URL, json={"type": "meta"})
        resp.raise_for_status()
        data = resp.json()

    universe = data.get("universe", []) if isinstance(data, dict) else []
    mapping: dict[str, str] = {}
    for idx, item in enumerate(universe):
        name = str(item.get("name", "")).strip()
        if not name or item.get("isDelisted"):
            continue
        # 优先使用字段内显式 assetId/id，否则回退数组索引字符串
        asset_id = str(item.get("assetId", item.get("id", idx)))
        base = name.split("-")[0].split("/")[0].upper()
        mapping[base] = asset_id
    return mapping


async def stream_txflow(
    symbol_map: dict[str, str],  # {base: asset_id_str}
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    id_to_base = {v: k for k, v in symbol_map.items()}

    while not stop_event.is_set():
        ping_task = None
        try:
            async with websockets.connect(
                WS_URL, additional_headers=HEADERS, ping_interval=None, max_size=None
            ) as ws:
                for asset_id in symbol_map.values():
                    await ws.send(json.dumps({
                        "method": "subscribe",
                        "subscription": {"type": "l2Book", "coin": asset_id},
                    }))
                    await ws.send(json.dumps({
                        "method": "subscribe",
                        "subscription": {"type": "activeAssetCtx", "coin": asset_id},
                    }))

                async def _ping() -> None:
                    while not stop_event.is_set():
                        await asyncio.sleep(10)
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

                    coin_id = str(d.get("coin", ""))
                    base = id_to_base.get(coin_id)
                    if not base:
                        continue

                    if ch == "l2Book":
                        levels = d.get("levels", [[], []])
                        bids = [(float(x["px"]), float(x["sz"])) for x in levels[0][:5]]
                        asks = [(float(x["px"]), float(x["sz"])) for x in levels[1][:5]]
                        raw_t = d.get("time")
                        exch_ts_ns = int(raw_t) * 1_000_000 if raw_t is not None else None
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
                        ctx = d.get("ctx", d)
                        on_stats({
                            "local_ts_ns": local_ts_ns,
                            "exch_ts_ns": None,
                            "exch": EXCH,
                            "symbol": base,
                            "mark_px": float(ctx["markPx"]) if ctx.get("markPx") is not None else None,
                            "index_px": float(ctx["oraclePx"]) if ctx.get("oraclePx") is not None else None,
                            "current_funding_rate": float(ctx["funding"]) if ctx.get("funding") is not None else None,
                            "funding_interval_h": 1,
                        })
        except Exception:
            if not stop_event.is_set():
                await asyncio.sleep(1.5)
        finally:
            if ping_task:
                ping_task.cancel()