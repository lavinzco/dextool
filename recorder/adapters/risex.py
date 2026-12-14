"""RISEx 主网永续公开行情适配器（WS 本地增量簿 + 1e18 Oracle + REST 资金费率）。"""
from __future__ import annotations

import asyncio
import heapq
import json
import logging
import time
from decimal import Decimal
from typing import Any, Callable

import httpx
import websockets

from recorder.core import to_float, to_ns

log = logging.getLogger(__name__)

EXCH = "risex"
MARKETS_URL = "https://api.rise.trade/v1/markets"
WS_URL = "wss://ws.rise.trade/ws"
WAD = Decimal("1e18")


def _parse_ts_ns(raw_ts: Any) -> int | None:
    return to_ns(raw_ts)


def extract_market_id(msg: dict[str, Any], data: dict[str, Any]) -> str:
    """安全提取 market_id，确保 market_id == 0 不会被当成 falsy 跳过。"""
    raw_mid = msg.get("market_id")
    if raw_mid is None:
        raw_mid = data.get("market_id")
    return "" if raw_mid is None else str(raw_mid)


def _wad_to_float(val: Any) -> float | None:
    """将 RISEx Oracle 的 18 位 wei 整数字符串解码为浮点价格。"""
    if val in (None, ""):
        return None
    return float(Decimal(str(val)) / WAD)


def _extract_base(m: dict[str, Any]) -> str:
    cfg = m.get("config") if isinstance(m.get("config"), dict) else {}
    raw = str(
        cfg.get("name")
        or m.get("display_name")
        or m.get("base_asset_symbol")
        or m.get("underlying")
        or ""
    ).strip()
    if not raw:
        return ""
    return raw.split("/")[0].split("-")[0].strip().upper()


async def discover_symbols() -> dict[str, str]:
    """
    GET https://api.rise.trade/v1/markets -> 返回 {normalized_base: market_id_str}，如 {'BTC': '1'}。
    """
    async with httpx.AsyncClient(timeout=15.0, headers={"accept": "application/json"}) as client:
        resp = await client.get(MARKETS_URL)
        resp.raise_for_status()
        payload = resp.json()

    markets = payload.get("data", {}).get("markets", []) if isinstance(payload, dict) else []
    mapping: dict[str, str] = {}
    for m in markets:
        if not isinstance(m, dict):
            continue
        mid = m.get("market_id")
        if mid is None:
            continue
        base = _extract_base(m)
        if base:
            mapping[base] = str(mid)
    return mapping


def extract_risex_funding_stats(
    m: dict[str, Any],
    base: str,
    local_ts_ns: int,
) -> tuple[dict[str, Any], float | None, int]:
    """
    从 RISEx /v1/markets 单条记录提取资金费率与统计字段。
    实测 2026-12-14: predicted_funding_rate 恒为 "0"，真实每小时小数费率位于 current_funding_rate。
    """
    fr = to_float(m.get("current_funding_rate"))
    if fr is None:
        fr = to_float(m.get("predicted_funding_rate"))
    iv_ns = m.get("funding_interval")
    iv_h = max(1, int(iv_ns) // 3_600_000_000_000) if iv_ns else 1
    ev = {
        "local_ts_ns": local_ts_ns,
        "exch_ts_ns": None,
        "exch": EXCH,
        "symbol": base,
        "mark_px": to_float(m.get("mark_price")),
        "index_px": to_float(m.get("index_price")),
        "current_funding_rate": fr,
        "funding_timestamp_ns": to_ns(m.get("next_funding_time")),
        "open_interest": to_float(m.get("open_interest")),
        "funding_interval_h": iv_h,
    }
    return ev, fr, iv_h


async def _poll_funding_loop(
    id_to_base: dict[str, str],
    funding_cache: dict[str, tuple[float | None, int]],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
    interval_s: float = 5.0,
) -> None:
    """低频轮询 /v1/markets 获取 current_funding_rate（每小时小数）与 funding_interval。"""
    async with httpx.AsyncClient(timeout=10.0, headers={"accept": "application/json"}) as client:
        while not stop_event.is_set():
            try:
                resp = await client.get(MARKETS_URL)
                local_ts_ns = time.time_ns()
                if resp.status_code == 200:
                    markets = resp.json().get("data", {}).get("markets", [])
                    for m in markets:
                        mid = str(m.get("market_id", ""))
                        base = id_to_base.get(mid)
                        if not base:
                            continue
                        ev, fr, iv_h = extract_risex_funding_stats(m, base, local_ts_ns)
                        funding_cache[mid] = (fr, iv_h)
                        on_stats(ev)
            except Exception as exc:
                log.warning("[risex] /v1/markets poll error: %s", exc)
            await asyncio.sleep(interval_s)


async def _ws_loop(
    symbol_map: dict[str, str],
    id_to_base: dict[str, str],
    funding_cache: dict[str, tuple[float | None, int]],
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    market_ids_int = [int(mid) for mid in symbol_map.values()]

    while not stop_event.is_set():
        # mid_str -> {"bids": {float_px: float_qty}, "asks": {float_px: float_qty}}
        books: dict[str, dict[str, dict[float, float]]] = {}
        cutoffs: dict[str, list[float]] = {}  # mid_str -> [min_top5_bid, max_top5_ask]

        try:
            async with websockets.connect(
                WS_URL, ping_interval=20, ping_timeout=15, max_size=None
            ) as ws:
                await ws.send(json.dumps({
                    "method": "subscribe",
                    "params": {"channel": "orderbook", "market_ids": market_ids_int},
                }))
                await ws.send(json.dumps({
                    "method": "subscribe",
                    "params": {"channel": "oracle", "market_ids": market_ids_int},
                }))

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    local_ts_ns = time.time_ns()
                    msg = json.loads(raw_msg)
                    ch = msg.get("channel")
                    mtype = msg.get("type")
                    data = msg.get("data")
                    if not isinstance(data, dict):
                        continue

                    if ch == "orderbook":
                        mid = extract_market_id(msg, data)
                        base = id_to_base.get(mid)
                        if not base:
                            continue

                        is_snapshot = (mtype == "snapshot" or msg.get("method") == "snapshot")
                        if is_snapshot:
                            books[mid] = {"bids": {}, "asks": {}}
                            cutoffs[mid] = [0.0, float("inf")]
                        elif mid not in books:
                            continue

                        book = books[mid]
                        bid_cut, ask_cut = cutoffs[mid]
                        top5_dirty = is_snapshot

                        for side_key in ("bids", "asks"):
                            side_book = book[side_key]
                            for lvl in data.get(side_key) or []:
                                px_s = lvl.get("price")
                                qty_s = lvl.get("quantity")
                                if px_s is None or qty_s is None:
                                    continue
                                px, qty = float(px_s), float(qty_s)
                                if qty <= 0.0:
                                    side_book.pop(px, None)
                                else:
                                    side_book[px] = qty

                                if not top5_dirty:
                                    if side_key == "bids" and px >= bid_cut:
                                        top5_dirty = True
                                    elif side_key == "asks" and px <= ask_cut:
                                        top5_dirty = True

                        if not top5_dirty or not book["bids"] or not book["asks"]:
                            continue

                        top_bids = heapq.nlargest(5, book["bids"].items(), key=lambda x: x[0])
                        top_asks = heapq.nsmallest(5, book["asks"].items(), key=lambda x: x[0])
                        if top_bids[0][0] >= top_asks[0][0]:
                            continue

                        cutoffs[mid] = [
                            top_bids[-1][0] if len(top_bids) == 5 else 0.0,
                            top_asks[-1][0] if len(top_asks) == 5 else float("inf"),
                        ]
                        on_book({
                            "local_ts_ns": local_ts_ns,
                            "exch_ts_ns": _parse_ts_ns(data.get("timestamp") or msg.get("timestamp")),
                            "exch": EXCH,
                            "symbol": base,
                            "bids": top_bids,
                            "asks": top_asks,
                        })

                    elif ch == "oracle":
                        prices = data.get("prices")
                        if not isinstance(prices, dict):
                            continue
                        exch_ts_ns = _parse_ts_ns(data.get("timestamp"))
                        for mid, pinfo in prices.items():
                            base = id_to_base.get(str(mid))
                            if not base or not isinstance(pinfo, dict):
                                continue
                            fr, iv_h = funding_cache.get(str(mid), (None, 1))
                            on_stats({
                                "local_ts_ns": local_ts_ns,
                                "exch_ts_ns": exch_ts_ns,
                                "exch": EXCH,
                                "symbol": base,
                                "mark_px": _wad_to_float(pinfo.get("mark_price")),
                                "index_px": _wad_to_float(pinfo.get("index_price")),
                                "current_funding_rate": fr,
                                "funding_interval_h": iv_h,
                            })
        except Exception as exc:
            if not stop_event.is_set():
                log.warning("[risex] ws reconnect: %s", exc)
                await asyncio.sleep(2.0)


async def stream_risex(
    symbol_map: dict[str, str],  # {base: '1'}
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    id_to_base = {str(v): k for k, v in symbol_map.items()}
    funding_cache: dict[str, tuple[float | None, int]] = {}
    await asyncio.gather(
        _poll_funding_loop(id_to_base, funding_cache, on_stats, stop_event),
        _ws_loop(symbol_map, id_to_base, funding_cache, on_book, on_stats, stop_event),
    )