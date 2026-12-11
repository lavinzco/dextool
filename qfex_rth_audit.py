#!/usr/bin/env python3
"""
Tokyo-2 Unthrottled 3-Venue (QFEX + BULK + Arcus) US-RTH Recorder & Markout Auditor
Read-only public market data. Zero private keys, zero order endpoints, stdlib + websockets only.
"""
from __future__ import annotations

import argparse
import asyncio
import bisect
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import gzip
import json
import math
from pathlib import Path
import resource
import signal
import sys
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.request

QFEX_REFDATA_URL = "https://api.qfex.com/refdata"
QFEX_WS_URL = "wss://mds.qfex.com"

BULK_REST_EXINFO = "https://mainnet-api1.bulk.trade/api/v1/exchangeInfo"
BULK_WS_URL = "wss://mainnet-ws1.bulk.trade"

ARCUS_MARKETS_URL = "https://api.arcus.xyz/v1/markets"
ARCUS_WS_URL = "wss://api.arcus.xyz/v1/ws"

DEFAULT_SYMBOLS = ["CRCL", "MSTR", "NBIS", "INTC", "US500"]
SYM_ALIASES: Dict[str, List[str]] = {
    "US500": ["US500-USD", "USA500-USD", "US500", "USA500", "SP500-USD"],
    "US100": ["US100-USD", "NAS100-USD", "US100"],
}


def now_ns() -> int:
    return time.time_ns()


def rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def normalize_ts_ns(raw_ts: Any) -> Optional[int]:
    if raw_ts is None or raw_ts == "":
        return None
    if isinstance(raw_ts, str):
        s = raw_ts.strip()
        if not s:
            return None
        if s.isdigit():
            raw_ts = int(s)
        else:
            try:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
                v = int(dt.timestamp() * 1_000_000_000)
                return v if v > 0 else None
            except ValueError:
                return None
    try:
        v = int(float(raw_ts))
    except (TypeError, ValueError):
        return None
    if v <= 0:
        return None
    if v < 10_000_000_000:
        return v * 1_000_000_000
    if v < 10_000_000_000_000:
        return v * 1_000_000
    if v < 10_000_000_000_000_000:
        return v * 1_000
    return v


def extract_ts_ns(node: Any, outer: Optional[Dict[str, Any]] = None) -> Optional[int]:
    for src in (node, outer):
        if isinstance(src, dict):
            for k in ("timestamp", "ts", "time", "updatedAt", "createdAt", "t", "T"):
                if src.get(k) is not None:
                    v = normalize_ts_ns(src[k])
                    if v is not None:
                        return v
    return None


def http_get_json(url: str, timeout: float = 8.0) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": "qfex-rth-audit/1.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def candidate_names(base_sym: str) -> List[str]:
    u = base_sym.strip().upper()
    return SYM_ALIASES[u] if u in SYM_ALIASES else [f"{u}-USD", u, f"{u}-USD-PERP", f"{u}USD"]


def resolve_venue_symbols(targets: List[str]) -> Dict[str, Dict[str, str]]:
    resolved: Dict[str, Dict[str, str]] = {"qfex": {}, "bulk": {}, "arcus": {}}

    try:
        ref = http_get_json(QFEX_REFDATA_URL)
        items = ref if isinstance(ref, list) else (ref.get("data") or ref.get("instruments") or ref.get("symbols") or [])
        avail = {str(x.get("symbol") or x.get("name") or "").upper(): str(x.get("symbol") or x.get("name") or "") for x in items}
        for t in targets:
            for c in candidate_names(t):
                if c.upper() in avail:
                    resolved["qfex"][avail[c.upper()]] = t
                    break
    except Exception as e:
        print(f"[WARN] QFEX /refdata failed ({e}), using -USD fallback", file=sys.stderr)
        for t in targets:
            resolved["qfex"][f"{t}-USD"] = t

    try:
        exinfo = http_get_json(BULK_REST_EXINFO)
        items = exinfo if isinstance(exinfo, list) else (exinfo.get("markets") or exinfo.get("symbols") or exinfo.get("data") or [])
        avail = {str(x.get("symbol") or x.get("name") or "").upper(): str(x.get("symbol") or x.get("name") or "") for x in items if x.get("symbol") or x.get("name")}
        for t in targets:
            for c in candidate_names(t):
                if c.upper() in avail:
                    resolved["bulk"][avail[c.upper()]] = t
                    break
    except Exception as e:
        print(f"[WARN] BULK /exchangeInfo failed ({e}), using verified fallback", file=sys.stderr)
        for t in targets:
            if t in ("CRCL", "MSTR", "US500", "NVDA", "SNDK", "MU", "TSLA", "META", "AAPL"):
                resolved["bulk"][f"{t}-USD"] = t

    try:
        mkt = http_get_json(ARCUS_MARKETS_URL)
        items = mkt if isinstance(mkt, list) else (mkt.get("markets") or mkt.get("data") or [])
        avail = {}
        for x in items:
            raw = str(x.get("marketDisplayName") or x.get("symbol") or x.get("name") or "")
            if raw:
                avail[raw.upper()] = raw
        for t in targets:
            for c in candidate_names(t):
                if c.upper() in avail:
                    resolved["arcus"][avail[c.upper()]] = t
                    break
    except Exception as e:
        print(f"[WARN] Arcus /v1/markets failed ({e}), using verified fallback", file=sys.stderr)
        for t in targets:
            if t != "US500":
                resolved["arcus"][f"{t}-USD"] = t

    return resolved


class BulkBook:
    """BULK L2 本地订单簿：严格仅在 sz <= 0.0 时清档（不按 n==0），含快照幽灵单自愈。"""

    def __init__(self) -> None:
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}
        self.initialized = False
        self.last_ex_ns = 0
        self.last_snap_ex_ns = 0
        self.has_delta_since_snap = False

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.initialized = False
        self.last_ex_ns = 0
        self.last_snap_ex_ns = 0
        self.has_delta_since_snap = False

    @staticmethod
    def _px_sz(lvl: Any) -> Tuple[float, float]:
        return (float(lvl["px"]), float(lvl["sz"])) if isinstance(lvl, dict) else (float(lvl[0]), float(lvl[1]))

    def apply_snapshot(self, book: Dict[str, Any]) -> bool:
        ex_ns = normalize_ts_ns(book.get("timestamp")) or 0
        if self.initialized and ex_ns < self.last_ex_ns:
            return False
        if self.initialized and ex_ns == self.last_snap_ex_ns and not self.has_delta_since_snap:
            return False
        levels = book.get("levels")
        if not levels or len(levels) < 2:
            return False
        self.bids.clear()
        self.asks.clear()
        for lvl in levels[0]:
            px, sz = self._px_sz(lvl)
            if px > 0.0 and sz > 0.0:
                self.bids[px] = sz
        for lvl in levels[1]:
            px, sz = self._px_sz(lvl)
            if px > 0.0 and sz > 0.0:
                self.asks[px] = sz
        self.initialized = True
        self.last_snap_ex_ns = ex_ns
        self.last_ex_ns = max(self.last_ex_ns, ex_ns)
        self.has_delta_since_snap = False
        return True

    def apply_delta(self, book: Dict[str, Any]) -> bool:
        if not self.initialized:
            return False
        ex_ns = normalize_ts_ns(book.get("timestamp")) or 0
        if ex_ns < self.last_ex_ns:
            return False
        levels = book.get("levels")
        if not levels or len(levels) < 2:
            return False
        for lvl in levels[0]:
            px, sz = self._px_sz(lvl)
            if sz <= 0.0:
                self.bids.pop(px, None)
            elif px > 0.0:
                self.bids[px] = sz
        for lvl in levels[1]:
            px, sz = self._px_sz(lvl)
            if sz <= 0.0:
                self.asks.pop(px, None)
            elif px > 0.0:
                self.asks[px] = sz
        self.last_ex_ns = max(self.last_ex_ns, ex_ns)
        self.has_delta_since_snap = True
        return True

    def bbo(self) -> Optional[Tuple[float, float, float, float]]:
        if not self.bids or not self.asks:
            return None
        bid, ask = max(self.bids.keys()), min(self.asks.keys())
        return (bid, self.bids[bid], ask, self.asks[ask]) if (bid > 0.0 and ask > bid) else None


def parse_qfex_levels(side_raw: Any) -> List[Tuple[float, float]]:
    out: List[Tuple[float, float]] = []
    if not isinstance(side_raw, list):
        return out
    for lvl in side_raw:
        try:
            if isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                px, sz = float(lvl[0]), float(lvl[1])
            elif isinstance(lvl, dict):
                px = float(lvl.get("price") or lvl.get("px") or lvl.get("p") or 0.0)
                sz = float(lvl.get("quantity") or lvl.get("size") or lvl.get("sz") or lvl.get("q") or 0.0)
            else:
                continue
            if px > 0.0 and sz > 0.0:
                out.append((px, sz))
        except (TypeError, ValueError):
            continue
    return out


class CompactWriter:
    def __init__(self, path: Path, use_gzip: bool) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._f = gzip.open(self.path, "at", encoding="utf-8", compresslevel=3) if use_gzip else self.path.open("a", encoding="utf-8", buffering=1)
        self.counts: Dict[str, int] = defaultdict(int)
        self._last_flush = time.monotonic()

    def write(self, rec: Dict[str, Any]) -> None:
        self._f.write(json.dumps(rec, separators=(",", ":")) + "\n")
        self.counts[f"{rec.get('v')}:{rec.get('k')}"] += 1
        now = time.monotonic()
        if now - self._last_flush >= 10.0:
            self._f.flush()
            self._last_flush = now

    def close(self) -> None:
        self._f.flush()
        self._f.close()


async def collect_qfex(sym_map: Dict[str, str], writer: CompactWriter, stop_event: asyncio.Event, log_samples: bool = False) -> None:
    import websockets

    if not sym_map:
        return
    raw_syms = list(sym_map.keys())
    last_bbo: Dict[str, Tuple[float, float, float, float]] = {}
    seen_types: set[str] = set()

    while not stop_event.is_set():
        last_bbo.clear()
        try:
            async with websockets.connect(QFEX_WS_URL, ping_interval=20, ping_timeout=10, max_size=4 * 1024 * 1024) as ws:
                await ws.send(json.dumps({"type": "subscribe", "channels": ["level2", "trades"], "symbols": raw_syms}))
                writer.write({"v": "qfex", "k": "meta", "ev": "connected", "t": now_ns(), "syms": raw_syms})

                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    t_ns = now_ns()
                    msg = json.loads(raw)
                    if not isinstance(msg, dict):
                        continue
                    mtype = str(msg.get("type") or msg.get("channel") or "")
                    if log_samples and mtype not in seen_types:
                        seen_types.add(mtype)
                        print(f"[SAMPLE QFEX type={mtype}] {raw[:260]}", flush=True)

                    if mtype == "level2":
                        csym = sym_map.get(str(msg.get("symbol") or ""))
                        if not csym:
                            continue
                        bids = parse_qfex_levels(msg.get("bids") or msg.get("bid"))
                        asks = parse_qfex_levels(msg.get("asks") or msg.get("ask"))
                        if not bids or not asks:
                            continue
                        bids.sort(key=lambda x: x[0], reverse=True)
                        asks.sort(key=lambda x: x[0])
                        b1p, b1q = bids[0]
                        a1p, a1q = asks[0]
                        if a1p <= b1p:
                            continue
                        bbo = (b1p, b1q, a1p, a1q)
                        if bbo == last_bbo.get(csym):
                            continue
                        last_bbo[csym] = bbo
                        rec = {
                            "v": "qfex", "k": "bbo", "s": csym, "t": t_ns,
                            "b": b1p, "bq": b1q, "a": a1p, "aq": a1q,
                            "b5": round(sum(p * q for p, q in bids[:5]), 1),
                            "a5": round(sum(p * q for p, q in asks[:5]), 1),
                        }
                        ex_ns = extract_ts_ns(msg)
                        if ex_ns is not None:
                            rec["ex"] = ex_ns
                        writer.write(rec)

                    elif "trade" in mtype.lower():
                        items = msg.get("trades") or msg.get("data") or [msg]
                        if isinstance(items, dict):
                            items = [items]
                        for tr in items:
                            if not isinstance(tr, dict):
                                continue
                            csym = sym_map.get(str(tr.get("symbol") or msg.get("symbol") or ""))
                            if not csym:
                                continue
                            px = float(tr.get("price") or tr.get("px") or tr.get("p") or 0.0)
                            sz = float(tr.get("quantity") or tr.get("size") or tr.get("sz") or tr.get("q") or 0.0)
                            if px <= 0.0 or sz <= 0.0:
                                continue
                            rec = {
                                "v": "qfex", "k": "trd", "s": csym, "t": t_ns,
                                "p": px, "q": sz,
                                "sd": tr.get("side") or tr.get("aggressor_side") or tr.get("taker_side"),
                            }
                            ex_ns = extract_ts_ns(tr, msg)
                            if ex_ns is not None:
                                rec["ex"] = ex_ns
                            writer.write(rec)
                    elif "error" in mtype.lower():
                        writer.write({"v": "qfex", "k": "meta", "ev": "ws_err", "t": t_ns, "msg": raw[:240]})
                        if log_samples:
                            print(f"[QFEX WS ERR] {raw[:240]}", flush=True)
        except Exception as e:
            writer.write({"v": "qfex", "k": "meta", "ev": "reconnect", "t": now_ns(), "err": str(e)[:180]})
            await asyncio.sleep(1.0)


async def collect_bulk(sym_map: Dict[str, str], writer: CompactWriter, stop_event: asyncio.Event, log_samples: bool = False) -> None:
    import websockets

    if not sym_map:
        return
    raw_syms = list(sym_map.keys())
    books: Dict[str, BulkBook] = {csym: BulkBook() for csym in sym_map.values()}
    last_bbo: Dict[str, Tuple[float, float, float, float]] = {}
    seen_types: set[str] = set()

    while not stop_event.is_set():
        for b in books.values():
            b.clear()
        last_bbo.clear()
        try:
            async with websockets.connect(BULK_WS_URL, ping_interval=15, ping_timeout=10, max_size=4 * 1024 * 1024) as ws:
                subs = []
                for rsym in raw_syms:
                    subs.extend([
                        {"type": "l2Snapshot", "symbol": rsym},
                        {"type": "l2Delta", "symbol": rsym},
                        {"type": "trades", "symbol": rsym},
                    ])
                await ws.send(json.dumps({"method": "subscribe", "subscription": subs}))
                writer.write({"v": "bulk", "k": "meta", "ev": "connected", "t": now_ns(), "syms": raw_syms})

                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    t_ns = now_ns()
                    msg = json.loads(raw)
                    if not isinstance(msg, dict):
                        continue
                    ty = str(msg.get("type") or "")
                    if log_samples and ty not in seen_types:
                        seen_types.add(ty)
                        print(f"[SAMPLE BULK type={ty}] {raw[:240]}", flush=True)
                    data = msg.get("data") or {}

                    if ty in ("l2Snapshot", "l2Delta"):
                        b = data.get("book")
                        if not isinstance(b, dict):
                            continue
                        csym = sym_map.get(str(b.get("symbol") or data.get("symbol") or msg.get("symbol") or ""))
                        if not csym:
                            continue
                        bk = books[csym]
                        ok = bk.apply_snapshot(b) if ty == "l2Snapshot" else bk.apply_delta(b)
                        if not ok:
                            continue
                        bbo = bk.bbo()
                        if not bbo or bbo == last_bbo.get(csym):
                            continue
                        last_bbo[csym] = bbo
                        b1p, b1q, a1p, a1q = bbo
                        rec = {"v": "bulk", "k": "bbo", "s": csym, "t": t_ns, "src": ty, "b": b1p, "bq": b1q, "a": a1p, "aq": a1q}
                        ex_ns = normalize_ts_ns(b.get("timestamp"))
                        if ex_ns is not None:
                            rec["ex"] = ex_ns
                        writer.write(rec)

                    elif ty == "trades":
                        rsym_outer = str(data.get("symbol") or msg.get("symbol") or "")
                        for tr in data.get("trades", []):
                            csym = sym_map.get(str(tr.get("symbol") or rsym_outer))
                            if not csym:
                                continue
                            px, sz = float(tr.get("px", 0.0)), float(tr.get("sz", 0.0))
                            if px <= 0.0 or sz <= 0.0:
                                continue
                            rec = {"v": "bulk", "k": "trd", "s": csym, "t": t_ns, "p": px, "q": sz, "sd": tr.get("side")}
                            ex_ns = normalize_ts_ns(tr.get("time"))
                            if ex_ns is not None:
                                rec["ex"] = ex_ns
                            writer.write(rec)
        except Exception as e:
            writer.write({"v": "bulk", "k": "meta", "ev": "reconnect", "t": now_ns(), "err": str(e)[:180]})
            await asyncio.sleep(1.0)


async def collect_arcus(sym_map: Dict[str, str], writer: CompactWriter, stop_event: asyncio.Event, log_samples: bool = False) -> None:
    import websockets

    if not sym_map:
        return
    raw_syms = list(sym_map.keys())
    last_bbo: Dict[str, Tuple[float, float, float, float]] = {}
    seen_ch: set[str] = set()

    while not stop_event.is_set():
        last_bbo.clear()
        try:
            async with websockets.connect(ARCUS_WS_URL, ping_interval=20, ping_timeout=10, max_size=4 * 1024 * 1024) as ws:
                for rsym in raw_syms:
                    await ws.send(json.dumps({"type": "subscribe", "channel": "bbo", "id": rsym}))
                    await ws.send(json.dumps({"type": "subscribe", "channel": "trades", "id": rsym}))
                writer.write({"v": "arcus", "k": "meta", "ev": "connected", "t": now_ns(), "syms": raw_syms})

                while not stop_event.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    except asyncio.TimeoutError:
                        continue
                    t_ns = now_ns()
                    msg = json.loads(raw)
                    if not isinstance(msg, dict):
                        continue
                    ch = str(msg.get("channel") or "")
                    if log_samples and ch and ch not in seen_ch:
                        seen_ch.add(ch)
                        print(f"[SAMPLE ARCUS ch={ch}] {raw[:240]}", flush=True)

                    if ch == "bbo":
                        csym = sym_map.get(str(msg.get("id") or ""))
                        if not csym:
                            continue
                        body = msg.get("contents", msg.get("data", msg))
                        items = body if isinstance(body, list) else [body]
                        for it in items:
                            if not isinstance(it, dict):
                                continue
                            b1p = float(it.get("bestBidPrice") or it.get("bidPrice") or it.get("bid") or 0.0)
                            b1q = float(it.get("bestBidSize") or it.get("bidSize") or it.get("bidQty") or 0.0)
                            a1p = float(it.get("bestAskPrice") or it.get("askPrice") or it.get("ask") or 0.0)
                            a1q = float(it.get("bestAskSize") or it.get("askSize") or it.get("askQty") or 0.0)
                            if b1p <= 0.0 or a1p <= b1p:
                                continue
                            bbo = (b1p, b1q, a1p, a1q)
                            if bbo == last_bbo.get(csym):
                                continue
                            last_bbo[csym] = bbo
                            rec = {"v": "arcus", "k": "bbo", "s": csym, "t": t_ns, "b": b1p, "bq": b1q, "a": a1p, "aq": a1q}
                            ex_ns = extract_ts_ns(it, msg)
                            if ex_ns is not None:
                                rec["ex"] = ex_ns
                            writer.write(rec)

                    elif ch == "trades":
                        csym = sym_map.get(str(msg.get("id") or ""))
                        if not csym:
                            continue
                        body = msg.get("contents", msg.get("data", msg))
                        items = body.get("trades", []) if isinstance(body, dict) and "trades" in body else (body if isinstance(body, list) else [body])
                        for tr in items:
                            if not isinstance(tr, dict):
                                continue
                            px = float(tr.get("price") or tr.get("px") or 0.0)
                            sz = float(tr.get("size") or tr.get("quantity") or tr.get("sz") or 0.0)
                            if px <= 0.0 or sz <= 0.0:
                                continue
                            rec = {"v": "arcus", "k": "trd", "s": csym, "t": t_ns, "p": px, "q": sz, "sd": tr.get("side") or tr.get("aggressorSide")}
                            ex_ns = extract_ts_ns(tr, msg)
                            if ex_ns is not None:
                                rec["ex"] = ex_ns
                            writer.write(rec)
        except Exception as e:
            writer.write({"v": "arcus", "k": "meta", "ev": "reconnect", "t": now_ns(), "err": str(e)[:180]})
            await asyncio.sleep(1.0)


async def run_recorder(symbols: List[str], duration_mins: float, out_path: Path, use_gzip: bool, preflight: bool = False) -> None:
    sym_maps = resolve_venue_symbols(symbols)
    print(f"[RESOLVED SYMBOL MAPS] targets={symbols}", flush=True)
    for v in ("qfex", "bulk", "arcus"):
        print(f"  {v:<6}: {sym_maps[v]}", flush=True)

    writer = CompactWriter(out_path, use_gzip=use_gzip)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    async def timer_reporter() -> None:
        t0 = time.monotonic()
        deadline = t0 + duration_mins * 60.0
        interval = 5.0 if preflight else 60.0
        while not stop_event.is_set():
            rem = deadline - time.monotonic()
            if rem <= 0:
                stop_event.set()
                break
            await asyncio.sleep(min(interval, max(0.5, rem)))
            elapsed = (time.monotonic() - t0) / 60.0
            sz_mb = out_path.stat().st_size / (1024 * 1024) if out_path.exists() else 0.0
            print(f"[{elapsed:5.1f}m] rss={rss_mb():.0f}MB file={sz_mb:.2f}MB counts={dict(writer.counts)}", flush=True)

    tasks = [
        asyncio.create_task(collect_qfex(sym_maps["qfex"], writer, stop_event, log_samples=preflight)),
        asyncio.create_task(collect_bulk(sym_maps["bulk"], writer, stop_event, log_samples=preflight)),
        asyncio.create_task(collect_arcus(sym_maps["arcus"], writer, stop_event, log_samples=preflight)),
        asyncio.create_task(timer_reporter()),
    ]
    await asyncio.gather(*tasks, return_exceptions=True)
    writer.close()
    sz_mb = out_path.stat().st_size / (1024 * 1024) if out_path.exists() else 0.0
    print(f"[DONE] out={out_path} ({sz_mb:.2f}MB) rss={rss_mb():.0f}MB counts={dict(writer.counts)}", flush=True)


# ============================================================
# Pure-Stdlib Offline Markout & Speed-Bump Auditor (--analyze)
# ============================================================

EST_TZ = timezone(timedelta(hours=-5))  # December = US EST (UTC-5)


def is_us_rth(ts_ns: int) -> bool:
    dt = datetime.fromtimestamp(ts_ns / 1e9, tz=EST_TZ)
    if dt.weekday() >= 5:
        return False
    mins = dt.hour * 60 + dt.minute
    return (9 * 60 + 30) <= mins < (16 * 60)


def qtl(vals: List[float], p: float) -> float:
    if not vals:
        return float("nan")
    s = sorted(vals)
    idx = (len(s) - 1) * p
    lo, hi = int(math.floor(idx)), int(math.ceil(idx))
    return s[lo] if lo == hi else s[lo] + (s[hi] - s[lo]) * (idx - lo)


def pearson(xs: List[float], ys: List[float]) -> float:
    n = len(xs)
    if n < 20:
        return float("nan")
    mx, my = sum(xs) / n, sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    return num / (dx * dy) if dx > 0 and dy > 0 else float("nan")


def open_jsonl(path: Path):
    return gzip.open(path, "rt", encoding="utf-8", errors="replace") if path.suffix == ".gz" else path.open("r", encoding="utf-8", errors="replace")


def parse_taker_side(raw_sd: Any, px: float, pre_mid: Optional[float]) -> Tuple[Optional[int], str]:
    if raw_sd is not None:
        s = str(raw_sd).strip().lower()
        if s in ("buy", "b", "bid", "long", "true", "1"):
            return +1, "explicit"
        if s in ("sell", "s", "ask", "short", "false", "0"):
            return -1, "explicit"
    if pre_mid is not None and pre_mid > 0.0:
        if px > pre_mid:
            return +1, "lee_ready"
        if px < pre_mid:
            return -1, "lee_ready"
    return None, "unknown"


def analyze_file(path: Path) -> None:
    t0 = time.monotonic()
    bbo_ts: Dict[Tuple[str, str], List[int]] = defaultdict(list)
    bbo_mid: Dict[Tuple[str, str], List[float]] = defaultdict(list)
    bbo_spd: Dict[Tuple[str, str], List[float]] = defaultdict(list)
    bbo_t1: Dict[Tuple[str, str], List[float]] = defaultdict(list)
    bbo_t5: Dict[Tuple[str, str], List[float]] = defaultdict(list)
    lat_ms: Dict[Tuple[str, str], List[float]] = defaultdict(list)
    qfex_trades: Dict[str, List[Tuple[int, float, float, Any]]] = defaultdict(list)
    trade_counts: Dict[Tuple[str, str], int] = defaultdict(int)
    meta_counts: Dict[str, int] = defaultdict(int)

    with open_jsonl(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            v, k = rec.get("v"), rec.get("k")
            if k == "meta":
                meta_counts[f"{v}:{rec.get('ev')}"] += 1
                continue
            s = rec.get("s")
            if not v or not s:
                continue
            t = int(rec["t"])
            key = (v, s)
            if k == "bbo":
                b, a = float(rec["b"]), float(rec["a"])
                bq, aq = float(rec.get("bq", 0.0)), float(rec.get("aq", 0.0))
                if b <= 0.0 or a <= b:
                    continue
                mid = 0.5 * (b + a)
                bbo_ts[key].append(t)
                bbo_mid[key].append(mid)
                bbo_spd[key].append((a - b) / mid * 10_000.0)
                bbo_t1[key].append(min(b * bq, a * aq))
                if "b5" in rec and "a5" in rec:
                    bbo_t5[key].append(min(float(rec["b5"]), float(rec["a5"])))
                ex = rec.get("ex")
                if ex is not None and (v != "bulk" or rec.get("src") == "l2Delta"):
                    d = (t - int(ex)) / 1e6
                    if -50.0 < d < 5000.0:
                        lat_ms[key].append(d)
            elif k == "trd":
                trade_counts[key] += 1
                if v == "qfex":
                    qfex_trades[s].append((t, float(rec["p"]), float(rec["q"]), rec.get("sd")))

    print("=" * 84)
    print(f"QFEX + BULK + ARCUS UNTHROTTLED RTH AUDIT | file={path.name}")
    print(f"Meta events: {dict(meta_counts)}")
    print("=" * 84)

    print("\n[1] UNTHROTTLED CADENCE, GAPS (>5s) & ONE-WAY LATENCY (recv - ex)")
    print(f"{'VENUE':<7} {'SYM':<7} {'BBO_N':>8} {'TRD_N':>7} {'HRS':>5} {'GAP_P50':>8} {'GAP_P95':>8} {'GAPS>5s':>7} {'LAT_P50':>8} {'LAT_P95':>8}")
    print("-" * 82)
    all_syms = sorted({s for _, s in bbo_ts.keys()})
    for s in all_syms:
        for v in ("qfex", "bulk", "arcus"):
            key = (v, s)
            ts = bbo_ts.get(key)
            if not ts:
                continue
            hrs = (ts[-1] - ts[0]) / 3.6e12 if len(ts) >= 2 else 0.0
            gaps = [(ts[i] - ts[i - 1]) / 1e6 for i in range(1, len(ts))]
            big_gaps = sum(1 for g in gaps if g > 5000.0)
            act_gaps = [g for g in gaps if g <= 5000.0]
            lats = lat_ms.get(key, [])
            lp50 = f"{qtl(lats, 0.50):.1f}" if lats else "N/A"
            lp95 = f"{qtl(lats, 0.95):.1f}" if lats else "N/A"
            print(
                f"{v:<7} {s:<7} {len(ts):>8} {trade_counts.get(key, 0):>7} {hrs:>5.2f} "
                f"{qtl(act_gaps, 0.50):>8.1f} {qtl(act_gaps, 0.95):>8.1f} {big_gaps:>7} {lp50:>8} {lp95:>8}"
            )

    print("\n[2] QFEX TURNOVER, SPREAD (bps) & DEPTH (USD) BY SESSION (EST 09:30-16:00 = US_RTH)")
    print(f"{'SYM':<7} {'SESS':<8} {'TRD_N':>6} {'TRD/H':>6} {'NOTL($)':>11} {'SZ_P50':>7} {'SPD_P50':>7} {'SPD_P95':>7} {'T1_USD':>7} {'T5_USD':>8}")
    print("-" * 86)
    for s in all_syms:
        key = ("qfex", s)
        ts = bbo_ts.get(key)
        if not ts:
            continue
        spds, t1s, t5s = bbo_spd[key], bbo_t1[key], bbo_t5.get(key, [])
        trds = qfex_trades.get(s, [])
        for sess_name, filt in [("ALL", lambda t: True), ("US_RTH", is_us_rth), ("NON_RTH", lambda t: not is_us_rth(t))]:
            s_idx = [i for i, t in enumerate(ts) if filt(t)]
            if not s_idx:
                continue
            hrs = max(len({ts[i] // 60_000_000_000 for i in s_idx}) / 60.0, 1e-3)
            s_trds = [tr for tr in trds if filt(tr[0])]
            notls = [tr[1] * tr[2] for tr in s_trds]
            print(
                f"{s:<7} {sess_name:<8} {len(s_trds):>6} {len(s_trds)/hrs:>6.1f} {sum(notls):>11,.0f} "
                f"{qtl(notls, 0.50) if notls else 0.0:>7.0f} {qtl([spds[i] for i in s_idx], 0.50):>7.2f} "
                f"{qtl([spds[i] for i in s_idx], 0.95):>7.2f} {qtl([t1s[i] for i in s_idx], 0.50):>7.0f} "
                f"{qtl([t5s[i] for i in s_idx], 0.50) if len(t5s) == len(ts) else 0.0:>8.0f}"
            )

    print("\n[3] UNTHROTTLED WALL-CLOCK LEAD-LAG (Anchor -> QFEX, 50ms grid, 200ms returns)")
    print("    lag_ms > 0 => Anchor leads QFEX on Tokyo-2 wall clock | jump: 1.0bp (US500) / 2.0bp (Equities)")
    print(f"{'SYM':<7} {'ANCHOR':<7} {'PEAK_LAG':>9} {'PEAK_R':>7} {'JUMPS':>6} {'+50ms':>7} {'+150ms':>7} {'+300ms':>7} {'+500ms':>7} {'+1000ms':>8} {'+30s':>7}")
    print("-" * 92)
    for s in all_syms:
        qkey = ("qfex", s)
        if len(bbo_ts.get(qkey, [])) < 50:
            continue
        q_ts, q_mid = bbo_ts[qkey], bbo_mid[qkey]
        trig_bps = 1.0 if s == "US500" else 2.0

        for anc in ("bulk", "arcus"):
            akey = (anc, s)
            if len(bbo_ts.get(akey, [])) < 50:
                continue
            a_ts, a_mid, a_spd = bbo_ts[akey], bbo_mid[akey], bbo_spd[akey]
            st_ns, ed_ns = max(q_ts[0], a_ts[0]), min(q_ts[-1], a_ts[-1])
            if ed_ns - st_ns < 60_000_000_000:
                continue

            ga, gq, ia, iq, na, nq = [], [], 0, 0, len(a_ts), len(q_ts)
            t = st_ns
            while t <= ed_ns:
                while ia + 1 < na and a_ts[ia + 1] <= t:
                    ia += 1
                while iq + 1 < nq and q_ts[iq + 1] <= t:
                    iq += 1
                ga.append(a_mid[ia])
                gq.append(q_mid[iq])
                t += 50_000_000

            k_ret = 4
            ra = [(ga[i] - ga[i - k_ret]) / ga[i - k_ret] * 1e4 for i in range(k_ret, len(ga))]
            rq = [(gq[i] - gq[i - k_ret]) / gq[i - k_ret] * 1e4 for i in range(k_ret, len(gq))]
            best_lag, best_r = 0, -2.0
            for ls in range(-10, 11):
                x, y = (ra[:len(ra) - ls] if ls > 0 else ra, rq[ls:]) if ls >= 0 else (ra[-ls:], rq[:len(rq) + ls])
                c = pearson(x, y)
                if not math.isnan(c) and c > best_r:
                    best_r, best_lag = c, ls * 50

            horizons_ms = [50, 150, 300, 500, 1000, 30000]
            follows: Dict[int, List[float]] = {h: [] for h in horizons_ms}
            last_ev = -1
            for i in range(1, na):
                ti = a_ts[i]
                if ti < st_ns + 1_000_000_000 or ti > ed_ns - 30_000_000_000:
                    continue
                if (last_ev >= 0 and ti - last_ev < 2_000_000_000) or a_spd[i] > 6.0:
                    continue
                j_prev = bisect.bisect_right(a_ts, ti - 200_000_000) - 1
                if j_prev < 0:
                    continue
                ret = (a_mid[i] / a_mid[j_prev] - 1.0) * 1e4
                if abs(ret) < trig_bps or abs(ret) > 15.0:
                    continue
                iq0 = bisect.bisect_right(q_ts, ti) - 1
                if iq0 < 0 or ti - q_ts[iq0] > 5_000_000_000:
                    continue
                sgn, qm0 = (1.0 if ret > 0 else -1.0), q_mid[iq0]
                for h in horizons_ms:
                    iqh = bisect.bisect_right(q_ts, ti + h * 1_000_000) - 1
                    follows[h].append((q_mid[iqh] / qm0 - 1.0) * 1e4 * sgn)
                last_ev = ti

            nj = len(follows[50])
            vals = [f"{(sum(follows[h])/nj):+7.2f}" if nj else "    N/A" for h in horizons_ms]
            print(f"{s:<7} {anc:<7} {best_lag:>+7d}ms {best_r:>+7.3f} {nj:>6} {vals[0]} {vals[1]} {vals[2]} {vals[3]} {vals[4]:>8} {vals[5]}")

    print("\n[4] QFEX PASSIVE ALO MAKER MARKOUT & 500ms SPEED-BUMP FAST-ANCHOR INTERCEPTION (0 bps Maker)")
    print("    Causal rule: if BULK or Arcus moves adversely >= TH bps in [t_fill - 500ms, t_fill - 15ms],")
    print("    5.2ms Tokyo ALO cancel beats 500ms Taker Speed Bump -> toxic fill BLOCKED.")
    for s in all_syms:
        qkey = ("qfex", s)
        trds, q_ts = qfex_trades.get(s, []), bbo_ts.get(qkey, [])
        if not trds or len(q_ts) < 20:
            continue
        q_mid = bbo_mid[qkey]
        # Pre-index QFEX WS gaps (> 5s silence) to exclude fills near disconnect boundaries
        q_gaps = [(q_ts[i - 1], q_ts[i]) for i in range(1, len(q_ts)) if q_ts[i] - q_ts[i - 1] > 5_000_000_000]
        anchors = [(anc, bbo_ts[(anc, s)], bbo_mid[(anc, s)], bbo_spd[(anc, s)])
                   for anc in ("bulk", "arcus") if len(bbo_ts.get((anc, s), [])) >= 20]
        anc_names = "+".join(a[0] for a in anchors) if anchors else "NONE"

        evals, side_src_counts = [], defaultdict(int)
        for t_tr, px, sz, raw_sd in trds:
            if t_tr > q_ts[-1] - 60_000_000_000:
                continue
            if any(g0 - 5_000_000_000 <= t_tr <= g1 + 5_000_000_000 for g0, g1 in q_gaps):
                continue
            ipre = bisect.bisect_right(q_ts, t_tr - 1_000_000) - 1
            if ipre < 0:
                ipre = bisect.bisect_right(q_ts, t_tr) - 1
            if ipre < 0 or t_tr - q_ts[ipre] > 5_000_000_000:
                continue
            pre_mid = q_mid[ipre]
            t_side, ssrc = parse_taker_side(raw_sd, px, pre_mid)
            side_src_counts[ssrc] += 1
            if t_side is None:
                continue
            m_side = -t_side
            notl = px * sz
            sc_bps = m_side * (pre_mid - px) / pre_mid * 1e4
            m1, m5, m30, m60 = [
                m_side * (q_mid[bisect.bisect_right(q_ts, t_tr + h * 1_000_000_000) - 1] - px) / px * 1e4
                for h in (1, 5, 30, 60)
            ]

            max_adv = -999.0
            for _, a_ts, a_mid, a_spd in anchors:
                ic = bisect.bisect_right(a_ts, t_tr - 15_000_000) - 1
                if ic < 0 or (t_tr - a_ts[ic]) > 1_000_000_000 or a_spd[ic] > 6.0:
                    continue
                for lb_ms in (200, 500):
                    i0 = bisect.bisect_right(a_ts, t_tr - lb_ms * 1_000_000) - 1
                    if i0 >= 0:
                        ret_bps = (a_mid[ic] / a_mid[i0] - 1.0) * 1e4
                        if abs(ret_bps) <= 15.0:
                            max_adv = max(max_adv, -m_side * ret_bps)

            evals.append((notl, sc_bps, m1, m5, m30, m60, max_adv, is_us_rth(t_tr)))

        if not evals:
            print(f"\n  [{s}] No evaluable QFEX trades (side_src={dict(side_src_counts)}).")
            continue

        print(f"\n  >>> {s} | Anchor={anc_names} | Fills={len(evals)} (RTH={sum(1 for e in evals if e[7])}) | SideSrc={dict(side_src_counts)}")
        print(f"  {'FILTER':<22} {'FILLS':>6} {'NOTL($)':>10} {'SC_VW':>7} {'M1_VW':>7} {'M5_VW':>7} {'M30_VW':>7} {'M60_VW':>7} {'M30_P50':>8} {'PNL30($)':>9}")
        print("  " + "-" * 94)

        def print_bucket(label: str, rows: List[Tuple]) -> None:
            if not rows:
                print(f"  {label:<22} {0:>6}")
                return
            tot_n = sum(r[0] for r in rows)
            vw = lambda idx: sum(r[0] * r[idx] for r in rows) / tot_n if tot_n > 0 else 0.0
            print(
                f"  {label:<22} {len(rows):>6} {tot_n:>10,.0f} "
                f"{vw(1):>+7.2f} {vw(2):>+7.2f} {vw(3):>+7.2f} {vw(4):>+7.2f} {vw(5):>+7.2f} "
                f"{qtl([r[4] for r in rows], 0.50):>+8.2f} {sum(r[0] * r[4] / 1e4 for r in rows):>+9.2f}"
            )

        print_bucket("RAW_ALL (Blind ALO)", evals)
        rth_ev = [e for e in evals if e[7]]
        if rth_ev and len(rth_ev) < len(evals):
            print_bucket("RAW_US_RTH Only", rth_ev)
        if anchors:
            for th in (1.0, 1.5, 2.0, 3.0):
                kept = [e for e in evals if e[6] < th]
                blocked = [e for e in evals if e[6] >= th]
                print_bucket(f"KEPT (adv < {th:.1f}bp)", kept)
                if blocked:
                    print_bucket(f"  blocked ({len(blocked)/len(evals)*100:4.1f}%)", blocked)

    print(f"\n[AUDIT COMPLETE] elapsed={time.monotonic() - t0:.2f}s | peak_rss={rss_mb():.0f}MB")


def main() -> None:
    ap = argparse.ArgumentParser(description="Tokyo-2 Unthrottled 3-Venue (QFEX+BULK+Arcus) RTH Recorder & Auditor")
    ap.add_argument("--preflight", action="store_true", help="15s preflight: resolve symbols & print raw WS samples")
    ap.add_argument("--record", action="store_true", help="Run unthrottled 3-venue public recorder")
    ap.add_argument("--analyze", type=Path, help="Analyze recorded .jsonl or .jsonl.gz file")
    ap.add_argument("--symbols", default=",".join(DEFAULT_SYMBOLS), help="Comma-separated canonical symbols")
    ap.add_argument("--duration-mins", type=float, default=420.0, help="Recording duration in minutes (default 420m)")
    ap.add_argument("--out", type=Path, default=Path("/tmp/qfex_rth_audit.jsonl.gz"))
    ap.add_argument("--no-gzip", action="store_true", help="Write plain .jsonl instead of .jsonl.gz")
    args = ap.parse_args()

    if args.analyze:
        analyze_file(args.analyze)
        return

    syms = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if args.preflight:
        out_p = Path("/tmp/qfex_rth_preflight.jsonl.gz")
        if out_p.exists():
            out_p.unlink()
        asyncio.run(run_recorder(syms, duration_mins=0.25, out_path=out_p, use_gzip=True, preflight=True))
        return

    if args.record:
        asyncio.run(run_recorder(syms, duration_mins=args.duration_mins, out_path=args.out, use_gzip=not args.no_gzip))
        return

    ap.print_help()


if __name__ == "__main__":
    main()