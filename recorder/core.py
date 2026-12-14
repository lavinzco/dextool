"""共享录制骨架：常量、时间戳/数值转换、行构造、缓冲与原子刷盘。"""

import asyncio
import itertools
import os
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEPTH_LEVELS = 5
FLUSH_INTERVAL = 30
DISCOVERY_INTERVAL = 1800
DATA_DIR = Path("data")

BOOK_BUFFER: deque[dict[str, Any]] = deque()
STATS_BUFFER: deque[dict[str, Any]] = deque()


def to_ns(ts: Any) -> int | None:
    """
    将整数时间戳（s/ms/us/ns）或 RFC 3339 / ISO 8601 字符串转为 Unix 纳秒。
    缺失、<=0 或非法值严格返回 None，不填 0。
    """
    if ts is None or ts == "":
        return None

    if isinstance(ts, str):
        s = ts.strip()
        if not s:
            return None
        try:
            val = int(s)
        except ValueError:
            try:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                ns = int(dt.timestamp() * 1_000_000_000)
                return ns if ns > 0 else None
            except ValueError:
                return None
    elif isinstance(ts, (int, float)) and not isinstance(ts, bool):
        val = int(ts)
    else:
        return None

    if val <= 0:
        return None
    if val < 10**11:       # 秒 (s)
        return val * 1_000_000_000
    if val < 10**14:       # 毫秒 (ms)
        return val * 1_000_000
    if val < 10**17:       # 微秒 (us)
        return val * 1_000
    return val             # 纳秒 (ns)


def to_float(v: Any) -> float | None:
    """空值返回 None；0 / '0' 保留为 0.0。"""
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (ValueError, TypeError):
        return None


def make_book_row(
    exch: str,
    symbol: str,
    local_ts_ns: int,
    exch_ts_ns: int | None,
    bids: list[tuple[float, float]],
    asks: list[tuple[float, float]],
    last_updated_at_ns: int | None = None,
) -> dict[str, Any] | None:
    """构造现行 book_*.parquet 行契约；任一侧为空则丢弃返回 None。"""
    if not bids or not asks:
        return None
    row: dict[str, Any] = {
        "exch": exch,
        "symbol": symbol,
        "local_ts_ns": local_ts_ns,
        "exch_ts_ns": exch_ts_ns,
        "last_updated_at_ns": last_updated_at_ns,
    }
    for i in range(DEPTH_LEVELS):
        row[f"bid{i+1}_p"] = bids[i][0] if i < len(bids) else None
        row[f"bid{i+1}_q"] = bids[i][1] if i < len(bids) else None
        row[f"ask{i+1}_p"] = asks[i][0] if i < len(asks) else None
        row[f"ask{i+1}_q"] = asks[i][1] if i < len(asks) else None
    return row


def make_stats_row(
    exch: str,
    symbol: str,
    local_ts_ns: int,
    exch_ts_ns: int | None = None,
    mark_px: float | None = None,
    index_px: float | None = None,
    current_funding_rate: float | None = None,
    funding_rate: float | None = None,
    funding_timestamp_ns: int | None = None,
    open_interest: float | None = None,
) -> dict[str, Any]:
    """构造现行 stats_*.parquet 行契约。"""
    return {
        "exch": exch,
        "symbol": symbol,
        "local_ts_ns": local_ts_ns,
        "exch_ts_ns": exch_ts_ns,
        "mark_px": mark_px,
        "index_px": index_px,
        "current_funding_rate": current_funding_rate,
        "funding_rate": funding_rate,
        "funding_timestamp_ns": funding_timestamp_ns,
        "open_interest": open_interest,
    }


async def flush_buffer(buf: deque[dict[str, Any]], prefix: str, data_dir: Path = DATA_DIR) -> None:
    """先写临时文件再原子重命名，写成功后再从队列 pop。"""
    n = len(buf)
    if n == 0:
        return
    data_dir.mkdir(parents=True, exist_ok=True)
    batch = list(itertools.islice(buf, n))
    ts = int(time.time() * 1000)
    tmp_path = data_dir / f".{prefix}_{ts}.parquet.tmp"
    final_path = data_dir / f"{prefix}_{ts}.parquet"

    def _write() -> None:
        import pandas as pd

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
        print(f"[Flush Error] {prefix} 写入失败，保留 {n} 条待重试: {e}")


async def flush_all(data_dir: Path = DATA_DIR) -> None:
    await flush_buffer(BOOK_BUFFER, "book", data_dir)
    await flush_buffer(STATS_BUFFER, "stats", data_dir)


async def flush_loop(stop_event: asyncio.Event, data_dir: Path = DATA_DIR) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=FLUSH_INTERVAL)
        except asyncio.TimeoutError:
            await flush_all(data_dir)