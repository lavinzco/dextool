import asyncio
import itertools
import os
import signal
import time
from collections import deque
from pathlib import Path
from typing import Any

import httpx
import orjson
import pandas as pd
import websockets

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
HL_WS_URL = "wss://api.hyperliquid.xyz/ws"
LIGHTER_DETAILS_URL = "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails"
LIGHTER_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"

ENTROPY_DEX = "io"
DEPTH_LEVELS = 5          # 记录前 5 档深度
FLUSH_INTERVAL = 30       # 落盘周期（秒）
DISCOVERY_INTERVAL = 1800 # 每 30 分钟重新扫描新上市重叠标的
DATA_DIR = Path("data")

BOOK_BUFFER = deque()
STATS_BUFFER = deque()
STOP_EVENT = asyncio.Event()


def _to_ns(ts: Any) -> int | None:
    """按数量级安全转为纳秒时间戳；缺失或非法值严格返回 None，不填 0"""
    if ts is None or ts == "":
        return None
    try:
        val = int(ts)
    except (ValueError, TypeError):
        return None
    if val <= 0:
        return None
    if val < 10**11:        # 秒 (s)
        return val * 1_000_000_000
    if val < 10**14:        # 毫秒 (ms)
        return val * 1_000_000
    if val < 10**17:        # 微秒 (us)
        return val * 1_000
    return val              # 纳秒 (ns)


def _f(v):
    """缺失或空值返回 None，0 是合法数值，予以保留"""
    return float(v) if v not in (None, "") else None


def _norm_base(sym: str) -> str:
    """
    安全归一化标的名称：
    - 去除 HIP-3 部署方前缀（如 io:TSLA -> TSLA）
    - 仅剥离带明确分隔符的计价后缀，不剥离裸 USD（防止 NZDUSD / HYUNDAIUSD 误匹配）
    """
    s = sym.split(":")[-1].strip().upper()
    for suffix in ("-PERP", "_PERP", "-USDC", "_USDC", "/USDC", "-USD", "_USD", "/USD"):
        if s.endswith(suffix) and len(s) > len(suffix):
            s = s[: -len(suffix)]
            break
    return s


async def discover_overlapping_pairs() -> dict[str, dict[str, Any]]:
    """拉取 Entropy (io) 与 Lighter 官方市场列表，返回重叠标的及原始名称"""
    async with httpx.AsyncClient(timeout=15.0) as client:
        hl_resp, lt_resp = await asyncio.gather(
            client.post(HL_INFO_URL, json={"type": "meta", "dex": ENTROPY_DEX}),
            client.get(LIGHTER_DETAILS_URL),
        )
        hl_resp.raise_for_status()
        lt_resp.raise_for_status()

    hl_map: dict[str, str] = {}
    for asset in hl_resp.json().get("universe", []):
        raw_name = asset["name"]
        hl_coin = raw_name if ":" in raw_name else f"{ENTROPY_DEX}:{raw_name}"
        hl_map[_norm_base(hl_coin)] = hl_coin

    lt_map: dict[str, tuple[int, str]] = {}
    for item in lt_resp.json().get("order_book_details", []):
        if item.get("status") not in (None, "active"):
            continue
        raw_sym = item["symbol"]
        lt_map[_norm_base(raw_sym)] = (int(item["market_id"]), raw_sym)

    pairs = {}
    for base in sorted(hl_map.keys() & lt_map.keys()):
        m_id, lt_raw = lt_map[base]
        pairs[base] = {
            "hl_coin": hl_map[base],
            "lt_id": m_id,
            "lt_raw": lt_raw,
        }

    print(f"[Discovery] 共匹配 {len(pairs)} 个重叠标的（请核对两边原始名称）:")
    for base, info in pairs.items():
        print(f"  - {base:<12} | Entropy: {info['hl_coin']:<16} | Lighter: {info['lt_raw']} (market_id={info['lt_id']})")
    return pairs


async def _hl_heartbeat(ws):
    """Hyperliquid 官方应用层心跳（每 30 秒一次）"""
    while True:
        await asyncio.sleep(30)
        await ws.send(orjson.dumps({"method": "ping"}).decode())


async def record_hyperliquid(pairs: dict[str, dict[str, Any]], new_pairs_q: asyncio.Queue):
    while not STOP_EVENT.is_set():
        hb_task = None
        sub_task = None
        try:
            async with websockets.connect(HL_WS_URL, ping_interval=None) as ws:
                hb_task = asyncio.create_task(_hl_heartbeat(ws))
                rev_map = {info["hl_coin"]: base for base, info in pairs.items()}

                async def _subscribe_coin(hl_coin: str):
                    await ws.send(orjson.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": hl_coin}}).decode())
                    await ws.send(orjson.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": hl_coin}}).decode())

                for hl_coin in list(rev_map.keys()):
                    await _subscribe_coin(hl_coin)

                async def _watch_new_pairs():
                    while True:
                        base, info = await new_pairs_q.get()
                        hl_coin = info["hl_coin"]
                        if hl_coin not in rev_map:
                            rev_map[hl_coin] = base
                            await _subscribe_coin(hl_coin)
                            print(f"[HL Hot-Sub] 新增订阅 {hl_coin}")

                sub_task = asyncio.create_task(_watch_new_pairs())

                async for raw in ws:
                    if STOP_EVENT.is_set():
                        break
                    local_ts = time.time_ns()
                    msg = orjson.loads(raw)
                    ch = msg.get("channel")

                    if ch == "l2Book":
                        data = msg["data"]
                        coin = data.get("coin")
                        levels = data.get("levels", [[], []])
                        if coin not in rev_map or not levels[0] or not levels[1]:
                            continue

                        row = {
                            "exch": "entropy_hl",
                            "symbol": rev_map[coin],
                            "local_ts_ns": local_ts,
                            "exch_ts_ns": _to_ns(data.get("time")),
                            "last_updated_at_ns": None,
                        }
                        bids, asks = levels[0], levels[1]
                        for i in range(DEPTH_LEVELS):
                            row[f"bid{i+1}_p"] = float(bids[i]["px"]) if i < len(bids) else None
                            row[f"bid{i+1}_q"] = float(bids[i]["sz"]) if i < len(bids) else None
                            row[f"ask{i+1}_p"] = float(asks[i]["px"]) if i < len(asks) else None
                            row[f"ask{i+1}_q"] = float(asks[i]["sz"]) if i < len(asks) else None
                        BOOK_BUFFER.append(row)

                    elif ch == "activeAssetCtx":
                        data = msg["data"]
                        coin = data.get("coin")
                        ctx = data.get("ctx", {})
                        if coin not in rev_map:
                            continue
                        STATS_BUFFER.append({
                            "exch": "entropy_hl",
                            "symbol": rev_map[coin],
                            "local_ts_ns": local_ts,
                            "exch_ts_ns": None,
                            "mark_px": _f(ctx.get("markPx")),
                            "index_px": _f(ctx.get("oraclePx")),
                            "current_funding_rate": _f(ctx.get("funding")),
                            "funding_rate": None,
                            "funding_timestamp_ns": None,
                            "open_interest": _f(ctx.get("openInterest")),
                        })
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[HL Error] {e}, reconnecting in 1s...")
            await asyncio.sleep(1)
        finally:
            if hb_task:
                hb_task.cancel()
            if sub_task:
                sub_task.cancel()


async def record_lighter(pairs: dict[str, dict[str, Any]], new_pairs_q: asyncio.Queue):
    while not STOP_EVENT.is_set():
        sub_task = None
        rev_map = {info["lt_id"]: base for base, info in pairs.items()}
        books = {
            m_id: {"bids": {}, "asks": {}, "nonce": None, "synced": False}
            for m_id in rev_map
        }

        try:
            async with websockets.connect(LIGHTER_WS_URL, ping_interval=20, ping_timeout=10) as ws:
                async def _subscribe_market(m_id: int):
                    await ws.send(orjson.dumps({"type": "subscribe", "channel": f"order_book/{m_id}"}).decode())
                    await ws.send(orjson.dumps({"type": "subscribe", "channel": f"market_stats/{m_id}"}).decode())

                for m_id in list(rev_map.keys()):
                    await _subscribe_market(m_id)

                async def _watch_new_pairs():
                    while True:
                        base, info = await new_pairs_q.get()
                        m_id = info["lt_id"]
                        if m_id not in rev_map:
                            rev_map[m_id] = base
                            books[m_id] = {"bids": {}, "asks": {}, "nonce": None, "synced": False}
                            await _subscribe_market(m_id)
                            print(f"[Lighter Hot-Sub] 新增订阅 market_id={m_id} ({base})")

                sub_task = asyncio.create_task(_watch_new_pairs())

                async for raw in ws:
                    if STOP_EVENT.is_set():
                        break
                    local_ts = time.time_ns()
                    msg = orjson.loads(raw)
                    msg_type = msg.get("type", "")
                    channel = msg.get("channel", "")

                    # 1. 处理订单簿快照与增量
                    if channel.startswith("order_book:"):
                        m_id = int(channel.split(":")[1])
                        if m_id not in books:
                            continue
                        ob = msg.get("order_book", {})
                        book = books[m_id]

                        if msg_type == "subscribed/order_book":
                            book["bids"].clear()
                            book["asks"].clear()
                            for side in ("bids", "asks"):
                                for lvl in ob.get(side, []):
                                    px_str = str(lvl["price"])
                                    sz = float(lvl["size"])
                                    if sz > 0.0:
                                        book[side][px_str] = sz
                            book["nonce"] = ob.get("nonce")
                            book["synced"] = True

                        elif msg_type == "update/order_book":
                            if not book["synced"]:
                                continue
                            begin_nonce = ob.get("begin_nonce")
                            if begin_nonce != book["nonce"]:
                                print(f"[Lighter Nonce Gap] market={m_id} expected={book['nonce']} got={begin_nonce}, resubscribing...")
                                book["bids"].clear()
                                book["asks"].clear()
                                book["nonce"] = None
                                book["synced"] = False
                                await ws.send(orjson.dumps({"type": "unsubscribe", "channel": f"order_book/{m_id}"}).decode())
                                await ws.send(orjson.dumps({"type": "subscribe", "channel": f"order_book/{m_id}"}).decode())
                                continue

                            for side in ("bids", "asks"):
                                for lvl in ob.get(side, []):
                                    px_str = str(lvl["price"])
                                    sz = float(lvl["size"])
                                    if sz == 0.0:
                                        book[side].pop(px_str, None)
                                    else:
                                        book[side][px_str] = sz
                            book["nonce"] = ob.get("nonce")
                        else:
                            continue

                        if not book["bids"] or not book["asks"]:
                            continue

                        top_bids = sorted(book["bids"].items(), key=lambda x: float(x[0]), reverse=True)[:DEPTH_LEVELS]
                        top_asks = sorted(book["asks"].items(), key=lambda x: float(x[0]))[:DEPTH_LEVELS]

                        row = {
                            "exch": "lighter",
                            "symbol": rev_map[m_id],
                            "local_ts_ns": local_ts,
                            "exch_ts_ns": _to_ns(msg.get("timestamp")),
                            "last_updated_at_ns": _to_ns(ob.get("last_updated_at")),
                        }
                        for i in range(DEPTH_LEVELS):
                            row[f"bid{i+1}_p"] = float(top_bids[i][0]) if i < len(top_bids) else None
                            row[f"bid{i+1}_q"] = top_bids[i][1] if i < len(top_bids) else None
                            row[f"ask{i+1}_p"] = float(top_asks[i][0]) if i < len(top_asks) else None
                            row[f"ask{i+1}_q"] = top_asks[i][1] if i < len(top_asks) else None
                        BOOK_BUFFER.append(row)

                    # 2. 处理 market_stats (funding / mark / index)
                    elif channel.startswith("market_stats:"):
                        stats = msg.get("market_stats", {})
                        m_id = stats.get("market_id")
                        if m_id is None:
                            m_id = int(channel.split(":")[1])
                        if m_id not in rev_map:
                            continue

                        STATS_BUFFER.append({
                            "exch": "lighter",
                            "symbol": rev_map[m_id],
                            "local_ts_ns": local_ts,
                            "exch_ts_ns": _to_ns(msg.get("timestamp")),
                            "mark_px": _f(stats.get("mark_price")),
                            "index_px": _f(stats.get("index_price")),
                            "current_funding_rate": _f(stats.get("current_funding_rate")),
                            "funding_rate": _f(stats.get("funding_rate")),
                            "funding_timestamp_ns": _to_ns(stats.get("funding_timestamp")),
                            "open_interest": _f(stats.get("open_interest")),
                        })
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[Lighter Error] {e}, reconnecting in 1s...")
            await asyncio.sleep(1)
        finally:
            if sub_task:
                sub_task.cancel()


async def discovery_loop(pairs: dict[str, dict[str, Any]], hl_q: asyncio.Queue, lt_q: asyncio.Queue):
    """定期扫描新上市的重叠标的并热订阅"""
    while not STOP_EVENT.is_set():
        try:
            await asyncio.wait_for(STOP_EVENT.wait(), timeout=DISCOVERY_INTERVAL)
        except asyncio.TimeoutError:
            try:
                latest = await discover_overlapping_pairs()
                for base, info in latest.items():
                    if base not in pairs:
                        pairs[base] = info
                        await hl_q.put((base, info))
                        await lt_q.put((base, info))
            except Exception as e:
                print(f"[Discovery Error] {e}")


async def _flush_buffer(buf: deque, prefix: str):
    n = len(buf)
    if n == 0:
        return
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    batch = list(itertools.islice(buf, n))
    ts = int(time.time() * 1000)
    tmp_path = DATA_DIR / f".{prefix}_{ts}.parquet.tmp"
    final_path = DATA_DIR / f"{prefix}_{ts}.parquet"

    def _write():
        pd.DataFrame(batch).to_parquet(tmp_path, index=False, engine="pyarrow")
        os.replace(tmp_path, final_path)

    try:
        await asyncio.to_thread(_write)
        for _ in range(n):
            buf.popleft()
        print(f"[Flush] {prefix}: 写入 {n} 条 -> {final_path}")
    except Exception as e:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        print(f"[Flush Error] {prefix} 失败，保留 {n} 条待重试: {e}")


async def flush_all():
    await _flush_buffer(BOOK_BUFFER, "book")
    await _flush_buffer(STATS_BUFFER, "stats")


async def flush_loop():
    while not STOP_EVENT.is_set():
        try:
            await asyncio.wait_for(STOP_EVENT.wait(), timeout=FLUSH_INTERVAL)
        except asyncio.TimeoutError:
            await flush_all()


async def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    pairs = await discover_overlapping_pairs()
    if not pairs:
        print("[Exit] 未找到重叠标的，请检查接口返回。")
        return

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, STOP_EVENT.set)
        except NotImplementedError:
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(STOP_EVENT.set))

    hl_q, lt_q = asyncio.Queue(), asyncio.Queue()
    tasks = [
        asyncio.create_task(record_hyperliquid(pairs, hl_q)),
        asyncio.create_task(record_lighter(pairs, lt_q)),
        asyncio.create_task(discovery_loop(pairs, hl_q, lt_q)),
        asyncio.create_task(flush_loop()),
    ]

    await STOP_EVENT.wait()
    print("[Shutdown] 收到退出信号，停止协程并强制刷盘...")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await flush_all()
    print("[Shutdown] 完成。")


if __name__ == "__main__":
    asyncio.run(main())