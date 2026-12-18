"""dextool 低内存、去重、异步线程刷盘、ZSTD 分区 Parquet 写入器。"""
from __future__ import annotations

import asyncio
import itertools
import logging
import os
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from recorder.core import DEPTH_LEVELS, to_float
from recorder.storage import StorageGuard

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover - 允许无 pyarrow 环境做轻量逻辑测试
    pa = None  # type: ignore[assignment]
    pq = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

# 统一后的 book / stats Schema（同时兼容旧 core.py 与新函数式适配器及全部分析脚本）
BOOK_SCHEMA = (
    pa.schema([
        ("local_ts_ns", pa.int64()),
        ("exch_ts_ns", pa.int64()),
        ("last_updated_at_ns", pa.int64()),
        ("exch", pa.string()),
        ("symbol", pa.string()),
        ("bid1_p", pa.float64()), ("bid1_q", pa.float64()),
        ("bid2_p", pa.float64()), ("bid2_q", pa.float64()),
        ("bid3_p", pa.float64()), ("bid3_q", pa.float64()),
        ("bid4_p", pa.float64()), ("bid4_q", pa.float64()),
        ("bid5_p", pa.float64()), ("bid5_q", pa.float64()),
        ("ask1_p", pa.float64()), ("ask1_q", pa.float64()),
        ("ask2_p", pa.float64()), ("ask2_q", pa.float64()),
        ("ask3_p", pa.float64()), ("ask3_q", pa.float64()),
        ("ask4_p", pa.float64()), ("ask4_q", pa.float64()),
        ("ask5_p", pa.float64()), ("ask5_q", pa.float64()),
    ])
    if pa is not None
    else None
)

STATS_SCHEMA = (
    pa.schema([
        ("local_ts_ns", pa.int64()),
        ("exch_ts_ns", pa.int64()),
        ("exch", pa.string()),
        ("symbol", pa.string()),
        ("mark_px", pa.float64()),
        ("index_px", pa.float64()),
        ("current_funding_rate", pa.float64()),
        ("funding_rate", pa.float64()),
        ("funding_timestamp_ns", pa.int64()),
        ("open_interest", pa.float64()),
        ("funding_interval_h", pa.int32()),
    ])
    if pa is not None
    else None
)


def _to_opt_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _extract_book_sides(
    event: dict[str, Any],
) -> tuple[tuple[tuple[float, float], ...], tuple[tuple[float, float], ...]]:
    """同时兼容新适配器 {'bids': [...], 'asks': [...]} 与旧 make_book_row 扁平 bid1..5_p/q 格式。"""
    if "bids" in event or "asks" in event:
        bids = tuple((float(p), float(q)) for p, q in event.get("bids", [])[:DEPTH_LEVELS])
        asks = tuple((float(p), float(q)) for p, q in event.get("asks", [])[:DEPTH_LEVELS])
        return bids, asks

    bids_list: list[tuple[float, float]] = []
    asks_list: list[tuple[float, float]] = []
    for idx in range(1, DEPTH_LEVELS + 1):
        bp, bq = event.get(f"bid{idx}_p"), event.get(f"bid{idx}_q")
        if bp is not None and bq is not None:
            bids_list.append((float(bp), float(bq)))
        ap, aq = event.get(f"ask{idx}_p"), event.get(f"ask{idx}_q")
        if ap is not None and aq is not None:
            asks_list.append((float(ap), float(aq)))
    return tuple(bids_list), tuple(asks_list)


class PartitionedParquetWriter:
    """带盘口去重、ZSTD 压缩、dt/hr 分区与异步非阻塞刷盘的落盘器。"""

    def __init__(
        self,
        base_dir: str | Path,
        flush_interval_s: float = 30.0,
        max_buffer_rows: int = 50_000,
        heartbeat_keep_s: float = 30.0,
        zstd_level: int = 3,
        guard: StorageGuard | None = None,
    ) -> None:
        self.base_dir = Path(base_dir)
        self.flush_interval_s = flush_interval_s
        self.max_buffer_rows = max_buffer_rows
        self.heartbeat_keep_ns = int(heartbeat_keep_s * 1_000_000_000)
        self.zstd_level = zstd_level
        self.guard = guard
        self.skipped = {"book": 0, "stats": 0}
        self._last_stats: dict[tuple[str, str], tuple[tuple, int]] = {}

        self._book_buf: deque[dict[str, Any]] = deque()
        self._stats_buf: deque[dict[str, Any]] = deque()
        self._last_book_flush = time.monotonic()
        self._last_stats_flush = time.monotonic()
        self._file_seq = itertools.count(1)
        self._flush_needed = asyncio.Event()
        self._book_lock = asyncio.Lock()
        self._stats_lock = asyncio.Lock()

        # (exch, symbol) -> (top5_bids_tuple, top5_asks_tuple, last_written_ts_ns)
        self._last_bbo_state: dict[tuple[str, str], tuple[tuple, tuple, int]] = {}
        self.dropped_dup_books = 0

    def _accept(self, table: str, size: int) -> bool:
        if size >= self.max_buffer_rows * 2 or (self.guard and not self.guard.allowed(table)):
            self.skipped[table] += 1
            if self.skipped[table] == 1:
                log.warning("%s 暂停接收，磁盘空间不足或缓存已满", table)
            return False
        if self.skipped[table]:
            log.warning("%s 恢复接收，期间丢弃 %d 条", table, self.skipped[table])
            self.skipped[table] = 0
        return True

    def add_book(self, event: dict[str, Any]) -> None:
        """非阻塞接收 book 事件（兼容嵌套与扁平格式），仅在盘口变化或超过心跳间隔时入队。"""
        if not self._accept("book", len(self._book_buf)):
            return
        exch = str(event["exch"])
        sym = str(event["symbol"])
        ts_ns = int(event["local_ts_ns"])
        bids, asks = _extract_book_sides(event)
        if not bids or not asks:
            return

        key = (exch, sym)
        prev = self._last_bbo_state.get(key)
        if prev is not None:
            prev_bids, prev_asks, prev_ts = prev
            if bids == prev_bids and asks == prev_asks and 0 <= ts_ns - prev_ts < self.heartbeat_keep_ns:
                self.dropped_dup_books += 1
                return

        self._last_bbo_state[key] = (bids, asks, ts_ns)

        row: dict[str, Any] = {
            "local_ts_ns": ts_ns,
            "exch_ts_ns": _to_opt_int(event.get("exch_ts_ns")),
            "last_updated_at_ns": _to_opt_int(event.get("last_updated_at_ns")),
            "exch": exch,
            "symbol": sym,
        }
        for idx in range(DEPTH_LEVELS):
            row[f"bid{idx + 1}_p"] = bids[idx][0] if idx < len(bids) else None
            row[f"bid{idx + 1}_q"] = bids[idx][1] if idx < len(bids) else None
            row[f"ask{idx + 1}_p"] = asks[idx][0] if idx < len(asks) else None
            row[f"ask{idx + 1}_q"] = asks[idx][1] if idx < len(asks) else None

        self._book_buf.append(row)
        if len(self._book_buf) >= self.max_buffer_rows:
            self._flush_needed.set()

    def add_stats(self, event: dict[str, Any]) -> None:
        """非阻塞接收 stats 事件（资金费率/标记价），严格保留 0.0。"""
        if not self._accept("stats", len(self._stats_buf)):
            return
        exch = str(event["exch"])
        default_iv = 8 if exch == "binance_usdm" else 1
        row = {
            "local_ts_ns": int(event["local_ts_ns"]),
            "exch_ts_ns": _to_opt_int(event.get("exch_ts_ns")),
            "exch": exch,
            "symbol": str(event["symbol"]),
            "mark_px": to_float(event.get("mark_px")),
            "index_px": to_float(event.get("index_px")),
            "current_funding_rate": to_float(event.get("current_funding_rate")),
            "funding_rate": to_float(event.get("funding_rate")),
            "funding_timestamp_ns": _to_opt_int(event.get("funding_timestamp_ns")),
            "open_interest": to_float(event.get("open_interest")),
            "funding_interval_h": int(event.get("funding_interval_h") or default_iv),
        }
        key = (exch, row["symbol"])
        values = tuple(v for k, v in row.items() if k not in ("local_ts_ns", "exch_ts_ns"))
        previous = self._last_stats.get(key)
        if previous and previous[0] == values and 0 <= row["local_ts_ns"] - previous[1] < self.heartbeat_keep_ns:
            return
        self._last_stats[key] = (values, row["local_ts_ns"])
        self._stats_buf.append(row)
        if len(self._stats_buf) >= self.max_buffer_rows:
            self._flush_needed.set()

    def _write_partitioned(self, rows: list[dict[str, Any]], table_name: str, schema: Any) -> int:
        if not rows:
            return 0
        if pa is None or pq is None:
            raise ImportError("pyarrow is required to write Parquet files")

        # 按 UTC 日期与小时分桶，避免单文件跨区
        buckets: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for r in rows:
            dt = datetime.fromtimestamp(r["local_ts_ns"] / 1e9, tz=timezone.utc)
            buckets.setdefault((dt.strftime("%Y-%m-%d"), dt.strftime("%H")), []).append(r)

        written = 0
        for (dt_str, hr_str), part_rows in buckets.items():
            out_dir = self.base_dir / table_name / f"dt={dt_str}" / f"hr={hr_str}"
            out_dir.mkdir(parents=True, exist_ok=True)
            ts_tag = part_rows[0]["local_ts_ns"]
            seq = next(self._file_seq)
            tmp_path = out_dir / f".tmp_{table_name}_{ts_tag}_{os.getpid()}_{seq}.parquet"
            final_path = out_dir / f"{table_name}_{ts_tag}_{seq}.parquet"

            try:
                tbl = pa.Table.from_pylist(part_rows, schema=schema)
                pq.write_table(
                    tbl,
                    tmp_path,
                    compression="zstd",
                    compression_level=self.zstd_level,
                    use_dictionary=["exch", "symbol"],
                )
                os.replace(tmp_path, final_path)
                written += len(part_rows)
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise
        return written

    def _flush_deque_sync(self, buf: deque[dict[str, Any]], table_name: str, schema: Any) -> int:
        n = len(buf)
        if n == 0 or (self.guard and not self.guard.allowed(table_name)):
            return 0
        batch = list(itertools.islice(buf, n))
        try:
            self._write_partitioned(batch, table_name, schema)
            for _ in range(n):
                buf.popleft()
            return n
        except Exception as exc:
            log.error("[Flush Error] %s 同步写入失败，保留 %d 条待重试: %s", table_name, n, exc)
            return 0

    async def _flush_deque_async(
        self,
        buf: deque[dict[str, Any]],
        lock: asyncio.Lock,
        table_name: str,
        schema: Any,
    ) -> int:
        async with lock:
            n = len(buf)
            if n == 0 or (self.guard and not self.guard.allowed(table_name)):
                return 0
            batch = list(itertools.islice(buf, n))
            try:
                await asyncio.to_thread(self._write_partitioned, batch, table_name, schema)
                for _ in range(n):
                    buf.popleft()
                log.info("[Flush] %s: 写入 %d 条 (累计去重丢弃 book=%d)", table_name, n, self.dropped_dup_books)
                return n
            except Exception as exc:
                log.error("[Flush Error] %s 异步写入失败，保留 %d 条待重试: %s", table_name, n, exc)
                return 0

    def flush_book(self) -> int:
        n = self._flush_deque_sync(self._book_buf, "book", BOOK_SCHEMA)
        self._last_book_flush = time.monotonic()
        return n

    def flush_stats(self) -> int:
        n = self._flush_deque_sync(self._stats_buf, "stats", STATS_SCHEMA)
        self._last_stats_flush = time.monotonic()
        return n

    async def flush_book_async(self) -> int:
        n = await self._flush_deque_async(self._book_buf, self._book_lock, "book", BOOK_SCHEMA)
        self._last_book_flush = time.monotonic()
        return n

    async def flush_stats_async(self) -> int:
        n = await self._flush_deque_async(self._stats_buf, self._stats_lock, "stats", STATS_SCHEMA)
        self._last_stats_flush = time.monotonic()
        return n

    async def flush_all_async(self) -> None:
        if self.guard:
            await asyncio.to_thread(self.guard.refresh)
        await self.flush_book_async()
        await self.flush_stats_async()

    async def flush_loop(self, stop_event: asyncio.Event) -> None:
        """后台定时或阈值触发的异步刷盘循环，不阻塞 WS 事件循环。"""
        while not stop_event.is_set():
            stop_task = asyncio.create_task(stop_event.wait())
            need_task = asyncio.create_task(self._flush_needed.wait())
            try:
                done, pending = await asyncio.wait(
                    (stop_task, need_task),
                    timeout=self.flush_interval_s,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for t in pending:
                    t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            except asyncio.CancelledError:
                stop_task.cancel()
                need_task.cancel()
                await asyncio.gather(stop_task, need_task, return_exceptions=True)
                break

            self._flush_needed.clear()
            if stop_event.is_set():
                break
            await self.flush_all_async()

    def close(self) -> None:
        self.flush_book()
        self.flush_stats()
