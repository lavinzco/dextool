"""PopDEX 主网永续适配器（基于已核实 REST 字段：code='200'，13 位毫秒时间戳）。"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Callable

import httpx

EXCH = "popdex"
REST_BASE = "https://api.popdex.xyz"
TICKERS_URL = f"{REST_BASE}/api/v1/public/market/tickers"
ORDERBOOK_URL = f"{REST_BASE}/api/v1/public/market/orderbook"


def _extract_list(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, dict) or str(payload.get("code")) != "200":
        return []
    data = payload.get("data")
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for k in ("list", "tickers", "rows", "items"):
            if isinstance(data.get(k), list):
                return data[k]
    return []


async def discover_symbols() -> dict[str, str]:
    """返回 {normalized_base: raw_symbol}，如 {'BTC': 'BTCUSDT', 'SNDK': 'SNDKUSDT'}。"""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(TICKERS_URL, params={"category": "Futures", "limit": 200})
        resp.raise_for_status()
        items = _extract_list(resp.json())

    mapping: dict[str, str] = {}
    for it in items:
        sym = str(it.get("symbol", "")).strip().upper()
        if not sym or not sym.endswith("USDT"):
            continue
        base = sym[:-4]
        if base:
            mapping[base] = sym
    return mapping


async def _poll_stats_loop(
    client: httpx.AsyncClient,
    raw_to_base: dict[str, str],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
    interval_s: float = 2.0,
) -> None:
    """每 2s 拉一次全市场 Futures tickers，落盘 fundingRate / markPrice / updatedTime。"""
    while not stop_event.is_set():
        try:
            resp = await client.get(TICKERS_URL, params={"category": "Futures", "limit": 200})
            local_ts_ns = time.time_ns()
            if resp.status_code == 200:
                for it in _extract_list(resp.json()):
                    sym = str(it.get("symbol", "")).upper()
                    base = raw_to_base.get(sym)
                    if not base:
                        continue
                    upd = it.get("updatedTime")
                    exch_ts_ns = int(upd) * 1_000_000 if upd is not None else None
                    on_stats({
                        "local_ts_ns": local_ts_ns,
                        "exch_ts_ns": exch_ts_ns,
                        "exch": EXCH,
                        "symbol": base,
                        "mark_px": float(it["markPrice"]) if it.get("markPrice") is not None else None,
                        "index_px": float(it["indexPrice"]) if it.get("indexPrice") is not None else None,
                        "current_funding_rate": float(it["fundingRate"]) if it.get("fundingRate") is not None else None,
                        "funding_interval_h": 1,
                    })
        except Exception:
            pass
        await asyncio.sleep(interval_s)


async def _poll_orderbook_loop(
    client: httpx.AsyncClient,
    symbol_map: dict[str, str],
    on_book: Callable[[dict], None],
    stop_event: asyncio.Event,
    interval_s: float = 0.5,
    max_concurrency: int = 8,
) -> None:
    """受限并发轮询前 5 档盘口（asks/bids 为 ['px','sz']，blockTime 为 13 位毫秒）。"""
    sem = asyncio.Semaphore(max_concurrency)

    async def _fetch_one(base: str, raw_sym: str) -> None:
        async with sem:
            resp = await client.get(
                ORDERBOOK_URL,
                params={"category": "Futures", "symbol": raw_sym, "limit": 5},
            )
            local_ts_ns = time.time_ns()
            if resp.status_code != 200:
                return
            payload = resp.json()
            if str(payload.get("code")) != "200":
                return
            d = payload.get("data", {})
            if not isinstance(d, dict):
                return
            bids = [(float(px), float(sz)) for px, sz in d.get("bids", [])[:5]]
            asks = [(float(px), float(sz)) for px, sz in d.get("asks", [])[:5]]
            bt = d.get("blockTime")
            exch_ts_ns = int(bt) * 1_000_000 if bt is not None else None
            if bids and asks:
                on_book({
                    "local_ts_ns": local_ts_ns,
                    "exch_ts_ns": exch_ts_ns,
                    "exch": EXCH,
                    "symbol": base,
                    "bids": bids,
                    "asks": asks,
                })

    while not stop_event.is_set():
        t0 = time.monotonic()
        tasks = [_fetch_one(base, raw) for base, raw in symbol_map.items()]
        await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.monotonic() - t0
        await asyncio.sleep(max(0.05, interval_s - elapsed))


async def stream_popdex(
    symbol_map: dict[str, str],  # {base: 'BTCUSDT'}
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    raw_to_base = {v.upper(): k for k, v in symbol_map.items()}
    async with httpx.AsyncClient(timeout=10.0) as client:
        await asyncio.gather(
            _poll_stats_loop(client, raw_to_base, on_stats, stop_event),
            _poll_orderbook_loop(client, symbol_map, on_book, stop_event),
        )