"""QFEX 主网公开行情适配器（已按实测 /refdata 与 wss://mds.qfex.com 首帧校准）。"""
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

EXCH = "qfex"
REFDATA_URL = "https://api.qfex.com/refdata"
WS_URL = "wss://mds.qfex.com"


def _parse_ts_ns(raw_ts: Any) -> int | None:
    """兼容 ISO-8601 字符串与 epoch 数值（s/ms/us/ns）；缺失严格返回 None。"""
    return to_ns(raw_ts)


def _parse_levels(raw_levels: Any, limit: int = 5) -> list[tuple[float, float]]:
    """解析实测二维数组 [['348', '4.022'], ...]，过滤非正值。"""
    out: list[tuple[float, float]] = []
    if not isinstance(raw_levels, list):
        return out
    for lvl in raw_levels[:limit]:
        if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
            px, sz = float(lvl[0]), float(lvl[1])
            if px > 0 and sz > 0:
                out.append((px, sz))
    return out


async def discover_symbols() -> dict[str, str]:
    """
    从 GET https://api.qfex.com/refdata 解析全部合约。
    实测结构: {"type": "refdata", "data": [{"symbol": "CL-USD", "base_asset": "CL", ...}]}
    返回: {normalized_base: raw_symbol}
    """
    async with httpx.AsyncClient(timeout=15.0, headers={"User-Agent": "Mozilla/5.0"}) as client:
        resp = await client.get(REFDATA_URL)
        resp.raise_for_status()
        payload = resp.json()

    items = payload.get("data", []) if isinstance(payload, dict) else []
    if not isinstance(items, list) or not items:
        log.warning("[qfex] /refdata data 为空: %s", str(payload)[:300])
        return {}

    mapping: dict[str, str] = {}
    for it in items:
        if not isinstance(it, dict):
            continue
        raw_sym = str(it.get("symbol", "")).strip()
        if not raw_sym:
            continue
        # 实测无 status 字段，仅在未来显式下架时过滤
        status = str(it.get("status", "")).upper()
        if status in ("DELISTED", "INACTIVE", "DISABLED"):
            continue
        base = str(it.get("base_asset") or raw_sym.split("-")[0]).strip().upper()
        if base:
            mapping[base] = raw_sym
    return mapping


async def stream_qfex(
    symbol_map: dict[str, str],  # {base: 'AAPL-USD'}
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    raw_to_base = {v.upper(): k for k, v in symbol_map.items()}
    symbols = list(symbol_map.values())

    backoff = 1.0
    while not stop_event.is_set():
        # 每次重连必须重置单边盘口与统计缓存，防止断线前陈旧单边与重连后首帧拼接
        latest_stats: dict[str, dict[str, Any]] = {
            base: {"mark_px": None, "index_px": None, "current_funding_rate": None}
            for base in symbol_map
        }
        last_book_sides: dict[str, dict[str, list[tuple[float, float]]]] = {
            base: {"bid": [], "ask": []} for base in symbol_map
        }
        try:
            async with websockets.connect(
                WS_URL, ping_interval=20, ping_timeout=15, max_size=None
            ) as ws:
                backoff = 1.0
                # 仅订已验证的 level2 / funding / market_stats（不混订 bbo，防止 5 档与 1 档闪烁）
                await ws.send(json.dumps({
                    "type": "subscribe",
                    "channels": ["level2", "funding", "market_stats"],
                    "symbols": symbols,
                }))
                # 独立订阅 underlier（若不被服务端支持，仅报单条 error，不影响主订阅）
                await ws.send(json.dumps({
                    "type": "subscribe",
                    "channels": ["underlier"],
                    "symbols": symbols,
                }))

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    local_ts_ns = time.time_ns()
                    msg = json.loads(raw_msg)
                    mtype = str(msg.get("type", ""))

                    if mtype == "error":
                        log.warning("[qfex] server error: %s", msg)
                        continue

                    if mtype == "level2":
                        raw_sym = str(msg.get("symbol", "")).upper()
                        base = raw_to_base.get(raw_sym)
                        if not base:
                            continue
                        state = last_book_sides[base]
                        if "bid" in msg:
                            state["bid"] = _parse_levels(msg.get("bid"))
                        if "ask" in msg:
                            state["ask"] = _parse_levels(msg.get("ask"))

                        bids, asks = state["bid"], state["ask"]
                        if bids and asks and bids[0][0] < asks[0][0]:
                            on_book({
                                "local_ts_ns": local_ts_ns,
                                "exch_ts_ns": _parse_ts_ns(msg.get("time") or msg.get("timestamp")),
                                "exch": EXCH,
                                "symbol": base,
                                "bids": bids,
                                "asks": asks,
                            })

                    elif mtype == "funding":
                        raw_sym = str(msg.get("symbol", "")).upper()
                        base = raw_to_base.get(raw_sym)
                        fr_val = to_float(msg.get("funding_rate"))
                        if not base or fr_val is None:
                            continue
                        st = latest_stats[base]
                        st["current_funding_rate"] = fr_val
                        on_stats({
                            "local_ts_ns": local_ts_ns,
                            "exch_ts_ns": _parse_ts_ns(msg.get("time") or msg.get("timestamp")),
                            "exch": EXCH,
                            "symbol": base,
                            "mark_px": st["mark_px"],
                            "index_px": st["index_px"],
                            "current_funding_rate": st["current_funding_rate"],
                            "funding_interval_h": 1,
                        })

                    elif mtype == "underlier":
                        raw_sym = str(msg.get("symbol", "")).upper()
                        base = raw_to_base.get(raw_sym)
                        px_val = to_float(msg.get("price", msg.get("underlier_price")))
                        if not base or px_val is None:
                            continue
                        latest_stats[base]["index_px"] = px_val

                    elif mtype == "market_stats":
                        for mp in msg.get("mark_prices", []):
                            raw_sym = str(mp.get("symbol", "")).upper()
                            base = raw_to_base.get(raw_sym)
                            px_val = to_float(mp.get("price", mp.get("mark_price")))
                            if not base or px_val is None:
                                continue
                            st = latest_stats[base]
                            st["mark_px"] = px_val
                            on_stats({
                                "local_ts_ns": local_ts_ns,
                                "exch_ts_ns": _parse_ts_ns(mp.get("time") or msg.get("time")),
                                "exch": EXCH,
                                "symbol": base,
                                "mark_px": st["mark_px"],
                                "index_px": st["index_px"],
                                "current_funding_rate": st["current_funding_rate"],
                                "funding_interval_h": 1,
                            })
        except Exception as exc:
            if not stop_event.is_set():
                log.warning("[qfex] ws reconnect in %.1fs: %s", backoff, exc)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)