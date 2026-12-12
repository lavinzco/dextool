"""Derive v3 永续合约公开行情适配器（WS JSON-RPC，已校准 method='subscribe'）。"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Callable

import websockets

log = logging.getLogger(__name__)

EXCH = "derive_perp"
WS_URL = "wss://api.derive.xyz/v3/ws"


def _parse_ts_ns(raw_ts: Any) -> int | None:
    if raw_ts is None:
        return None
    try:
        v = int(raw_ts)
    except (TypeError, ValueError):
        return None
    if v > 10**16:
        return v
    if 10**11 < v < 10**15:
        return v * 1_000_000
    if 10**8 < v < 10**11:
        return v * 1_000_000_000
    return None


def _parse_perp_base(inst: str) -> str | None:
    """仅接受标准永续 '<BASE>-PERP'（排除期权、现货及带风险域后缀的隔离合约）。"""
    parts = inst.strip().upper().split("-")
    if len(parts) == 2 and parts[1] == "PERP" and parts[0]:
        return parts[0]
    return None


def _parse_levels(raw_levels: Any, limit: int = 5) -> list[tuple[float, float]]:
    out: list[tuple[float, float]] = []
    if not isinstance(raw_levels, list):
        return out
    for lvl in raw_levels[:limit]:
        if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
            px, sz = float(lvl[0]), float(lvl[1])
            if px > 0.0 and sz > 0.0:
                out.append((px, sz))
    return out


async def discover_symbols() -> dict[str, str]:
    """
    通过 WS public/get_all_live_instruments 拉取全量活跃合约并筛出 *-PERP。
    返回 {normalized_base: instrument_name}，如 {'BTC': 'BTC-PERP'}。
    """
    mapping: dict[str, str] = {}
    async with websockets.connect(WS_URL, open_timeout=10, close_timeout=5, max_size=None) as ws:
        await ws.send(json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "public/get_all_live_instruments",
            "params": {"instrument_type": "perp"},
        }))
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=10.0)
            msg = json.loads(raw)
            if msg.get("id") != 1:
                continue
            if "error" in msg:
                raise RuntimeError(f"Derive RPC error: {msg['error']}")
            for item in msg.get("result", []):
                inst = item if isinstance(item, str) else (
                    item.get("instrument_name", "") if isinstance(item, dict) else ""
                )
                base = _parse_perp_base(inst)
                if base:
                    mapping[base] = inst
            break
    return mapping


async def stream_derive_perp(
    symbol_map: dict[str, str],  # {base: 'BTC-PERP'}
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    inst_to_base = {v.upper(): k for k, v in symbol_map.items()}
    channels: list[str] = []
    for inst in symbol_map.values():
        channels.append(f"orderbook.{inst}.1.10")
        channels.append(f"ticker_slim.{inst}.1000")

    while not stop_event.is_set():
        try:
            async with websockets.connect(
                WS_URL, ping_interval=20, ping_timeout=15, max_size=None
            ) as ws:
                for i in range(0, len(channels), 50):
                    await ws.send(json.dumps({
                        "jsonrpc": "2.0",
                        "id": 100 + i,
                        "method": "subscribe",  # Derive v3 订阅不带 public/ 前缀
                        "params": {"channels": channels[i : i + 50]},
                    }))

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    local_ts_ns = time.time_ns()
                    msg = json.loads(raw_msg)

                    if "error" in msg:
                        log.warning("[derive_perp] rpc error: %s", msg["error"])
                        continue
                    if msg.get("method") != "subscription":
                        continue

                    params = msg.get("params") or {}
                    ch = str(params.get("channel", ""))
                    data = params.get("data")
                    if not isinstance(data, dict):
                        continue

                    if ch.startswith("orderbook."):
                        parts = ch.split(".")
                        inst = str(data.get("instrument_name") or (parts[1] if len(parts) > 1 else "")).upper()
                        base = inst_to_base.get(inst)
                        if not base:
                            continue
                        bids = _parse_levels(data.get("bids"))
                        asks = _parse_levels(data.get("asks"))
                        if bids and asks and bids[0][0] < asks[0][0]:
                            on_book({
                                "local_ts_ns": local_ts_ns,
                                "exch_ts_ns": _parse_ts_ns(data.get("timestamp")),
                                "exch": EXCH,
                                "symbol": base,
                                "bids": bids,
                                "asks": asks,
                            })

                    elif ch.startswith("ticker_slim."):
                        parts = ch.split(".")
                        inst = str(data.get("instrument_name") or (parts[1] if len(parts) > 1 else "")).upper()
                        base = inst_to_base.get(inst)
                        if not base:
                            continue
                        tk = data.get("instrument_ticker")
                        if not isinstance(tk, dict):
                            tk = data
                        mark_v = tk.get("M")
                        idx_v = tk.get("I")
                        fund_v = tk.get("f")
                        if mark_v is None and idx_v is None and fund_v is None:
                            continue
                        on_stats({
                            "local_ts_ns": local_ts_ns,
                            "exch_ts_ns": _parse_ts_ns(tk.get("t") or data.get("timestamp")),
                            "exch": EXCH,
                            "symbol": base,
                            "mark_px": float(mark_v) if mark_v not in (None, "") else None,
                            "index_px": float(idx_v) if idx_v not in (None, "") else None,
                            "current_funding_rate": float(fund_v) if fund_v not in (None, "") else None,
                            "funding_interval_h": 1,
                        })
        except Exception as exc:
            if not stop_event.is_set():
                log.warning("[derive_perp] ws reconnect: %s", exc)
                await asyncio.sleep(2.0)