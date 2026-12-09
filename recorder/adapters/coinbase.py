"""Coinbase Advanced Trade 公开现货适配器（USD 计价，美盘 Leader 源，无需密钥）。"""
from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime
from typing import Callable

import httpx
import websockets

EXCH = "coinbase"
PRODUCTS_URL = "https://api.coinbase.com/api/v3/brokerage/market/products"
WS_URL = "wss://advanced-trade-ws.coinbase.com"


def _iso_to_ns(ts_str: str | None) -> int | None:
    if not ts_str:
        return None
    try:
        # 兼容纳秒/微秒 ISO-8601 字符串（如 2026-12-09T13:00:00.123456789Z）
        s = ts_str.rstrip("Z")
        if "." in s:
            head, frac = s.split(".", 1)
            frac_ns = int((frac + "000000000")[:9])
            dt = datetime.fromisoformat(head + "+00:00")
            return int(dt.timestamp()) * 1_000_000_000 + frac_ns
        dt = datetime.fromisoformat(s + "+00:00")
        return int(dt.timestamp()) * 1_000_000_000
    except Exception:
        return None


async def discover_symbols() -> dict[str, str]:
    """返回 {normalized_base: product_id}，如 {'BTC': 'BTC-USD', 'ETH': 'ETH-USD'}。"""
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.get(PRODUCTS_URL, params={"product_type": "SPOT"})
        resp.raise_for_status()
        products = resp.json().get("products", [])
    mapping: dict[str, str] = {}
    for p in products:
        if (
            p.get("quote_currency_id") == "USD"
            and p.get("status") == "online"
            and not p.get("trading_disabled", False)
            and not p.get("is_disabled", False)
        ):
            base = str(p.get("base_currency_id", "")).upper()
            pid = str(p.get("product_id", ""))
            if base and pid:
                mapping[base] = pid
    return mapping


async def stream_coinbase(
    symbol_map: dict[str, str],  # {base: 'BTC-USD'}
    on_book: Callable[[dict], None],
    on_stats: Callable[[dict], None],  # 现货无资金费，保留统一签名
    stop_event: asyncio.Event,
) -> None:
    if not symbol_map:
        return
    pid_to_base = {v: k for k, v in symbol_map.items()}
    product_ids = list(symbol_map.values())

    while not stop_event.is_set():
        books: dict[str, dict[str, dict[str, float]]] = {}
        expected_seq: int | None = None
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=10, max_size=None) as ws:
                # Advanced Trade 要求每个 channel 单独发一条 subscribe
                await ws.send(json.dumps({
                    "type": "subscribe",
                    "product_ids": product_ids,
                    "channel": "heartbeats",
                }))
                await ws.send(json.dumps({
                    "type": "subscribe",
                    "product_ids": product_ids,
                    "channel": "level2",
                }))

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    local_ts_ns = time.time_ns()
                    msg = json.loads(raw_msg)

                    seq = msg.get("sequence_num")
                    if seq is not None:
                        if expected_seq is not None and seq != expected_seq:
                            # 序列号断层，主动断开重连拿新快照
                            break
                        expected_seq = seq + 1

                    if msg.get("channel") != "l2_data":
                        continue

                    exch_ts_ns = _iso_to_ns(msg.get("timestamp"))
                    for ev in msg.get("events", []):
                        pid = ev.get("product_id")
                        base = pid_to_base.get(pid)
                        if not base:
                            continue

                        ev_type = ev.get("type")
                        if ev_type == "snapshot":
                            books[pid] = {"bid": {}, "offer": {}}
                        elif pid not in books:
                            continue

                        book = books[pid]
                        for u in ev.get("updates", []):
                            side = u.get("side")  # "bid" or "offer"
                            px_s = str(u.get("price_level", ""))
                            qty = float(u.get("new_quantity", 0.0))
                            if side not in book or not px_s:
                                continue
                            if qty <= 0.0:
                                book[side].pop(px_s, None)
                            else:
                                book[side][px_s] = qty

                        if book["bid"] and book["offer"]:
                            top_bids = sorted(
                                ((float(p), q) for p, q in book["bid"].items()),
                                key=lambda x: x[0],
                                reverse=True,
                            )[:5]
                            top_asks = sorted(
                                ((float(p), q) for p, q in book["offer"].items()),
                                key=lambda x: x[0],
                            )[:5]
                            on_book({
                                "local_ts_ns": local_ts_ns,
                                "exch_ts_ns": exch_ts_ns,
                                "exch": EXCH,
                                "symbol": base,
                                "bids": top_bids,
                                "asks": top_asks,
                            })
        except Exception:
            if not stop_event.is_set():
                await asyncio.sleep(1.5)