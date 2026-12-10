"""QFEX 主网公开行情适配器（已按实测 /refdata 与 wss://mds.qfex.com 首帧校准）。"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime
from typing import Any, Callable

import httpx
import websockets

log = logging.getLogger(__name__)

EXCH = "qfex"
REFDATA_URL = "https://api.qfex.com/refdata"
WS_URL = "wss://mds.qfex.com"


def _parse_ts_ns(raw_ts: Any) -> int | None:
    """兼容 ISO-8601 字符串与 epoch 数值；缺失严格返回 None。"""
    if raw_ts is None:
        return None
    if isinstance(raw_ts, (int, float)):
        v = int(raw_ts)
        if v > 10**16:
            return v
        if 10**11 < v < 10**15:
            return v * 1_000_000
        return None
    if isinstance(raw_ts, str):
        try:
            s = raw_ts.rstrip("Z")
            if "." in s:
                head, frac = s.split(".", 1)
                frac_ns = int((frac + "000000000")[:9])
                dt = datetime.fromisoformat(head + "+00:00")
                return int(dt.timestamp()) * 1_000_000_000 + frac_ns
            dt = datetime.fromisoformat(s + "+00:00")
            return int(dt.timestamp()) * 1_000_000_000
        except Exception:
            return None
    return None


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

    # 缓存各标的最新状态，用于合并不同频道推送的 stats 字段
    latest_stats: dict[str, dict[str, Any]] = {
        base: {"mark_px": None, "index_px": None, "current_funding_rate": None}
        for base in symbol_map
    }
    # 缓存各标的最近一次完整单边盘口（若某帧 level2 仅含单边，避免丢失另一边）
    last_book_sides: dict[str, dict[str, list[tuple[float, float]]]] = {
        base: {"bid": [], "ask": []} for base in symbol_map
    }

    while not stop_event.is_set():
        try:
            async with websockets.connect(
                WS_URL, ping_interval=20, ping_timeout=15, max_size=None
            ) as ws:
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
                        if not base or msg.get("funding_rate") is None:
                            continue
                        st = latest_stats[base]
                        st["current_funding_rate"] = float(msg["funding_rate"])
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
                        px_val = msg.get("price", msg.get("underlier_price"))
                        if not base or px_val is None:
                            continue
                        latest_stats[base]["index_px"] = float(px_val)

                    elif mtype == "market_stats":
                        for mp in msg.get("mark_prices", []):
                            raw_sym = str(mp.get("symbol", "")).upper()
                            base = raw_to_base.get(raw_sym)
                            px_val = mp.get("price", mp.get("mark_price"))
                            if not base or px_val is None:
                                continue
                            st = latest_stats[base]
                            st["mark_px"] = float(px_val)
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
                log.warning("[qfex] ws reconnect: %s", exc)
                await asyncio.sleep(2.0)