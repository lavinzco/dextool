"""Binance USDM 永续适配器（作为加密 Leader 常驻源）。"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Callable

import httpx
import websockets

EXCH = "binance_usdm"
REST_URL = "https://fapi.binance.com/fapi/v1/exchangeInfo"
WS_BASE = "wss://fstream.binance.com/stream?streams="


async def discover_symbols() -> dict[str, str]:
    """返回 {normalized_base: raw_symbol}，如 {'BTC': 'BTCUSDT'}。"""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(REST_URL)
        resp.raise_for_status()
        data = resp.json()
    mapping: dict[str, str] = {}
    for s in data.get("symbols", []):
        if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING":
            mapping[s["baseAsset"].upper()] = s["symbol"]
    return mapping


async def stream_binance_usdm(
    symbol_map: dict[str, str],  # {base: raw_symbol}
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    raw_to_base = {v.upper(): k for k, v in symbol_map.items()}
    streams = []
    for raw in symbol_map.values():
        low = raw.lower()
        streams.append(f"{low}@depth5@100ms")
        streams.append(f"{low}@markPrice@1s")

    # 单连接最多 200 条 stream，超出时自动分片
    chunk_size = 180
    chunks = [streams[i : i + chunk_size] for i in range(0, len(streams), chunk_size)]

    async def _run_chunk(chunk: list[str]) -> None:
        url = WS_BASE + "/".join(chunk)
        while not stop_event.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=10, max_size=None) as ws:
                    async for raw_msg in ws:
                        if stop_event.is_set():
                            break
                        local_ts_ns = time.time_ns()
                        msg = json.loads(raw_msg)
                        stream_name = msg.get("stream", "")
                        d = msg.get("data", {})
                        sym_raw = str(d.get("s", "")).upper()
                        base = raw_to_base.get(sym_raw)
                        if not base:
                            continue

                        exch_ts_ns = int(d["E"]) * 1_000_000 if d.get("E") is not None else None
                        if "@depth5" in stream_name:
                            bids = [(float(p), float(q)) for p, q in d.get("b", [])[:5]]
                            asks = [(float(p), float(q)) for p, q in d.get("a", [])[:5]]
                            if bids and asks:
                                on_book({
                                    "local_ts_ns": local_ts_ns,
                                    "exch_ts_ns": exch_ts_ns,
                                    "exch": EXCH,
                                    "symbol": base,
                                    "bids": bids,
                                    "asks": asks,
                                })
                        elif "@markPrice" in stream_name:
                            on_stats({
                                "local_ts_ns": local_ts_ns,
                                "exch_ts_ns": exch_ts_ns,
                                "exch": EXCH,
                                "symbol": base,
                                "mark_px": float(d["p"]) if d.get("p") else None,
                                "index_px": float(d["i"]) if d.get("i") else None,
                                "current_funding_rate": float(d["r"]) if d.get("r") else None,
                                "funding_interval_h": 8,
                            })
            except Exception:
                if not stop_event.is_set():
                    await asyncio.sleep(1.5)

    await asyncio.gather(*[_run_chunk(c) for c in chunks])