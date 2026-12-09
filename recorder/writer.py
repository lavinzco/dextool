"""dextool 低内存、去重、ZSTD 分区 Parquet 写入器。"""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

BOOK_SCHEMA = pa.schema([
    ("local_ts_ns", pa.int64()),
    ("exch_ts_ns", pa.int64()),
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

STATS_SCHEMA = pa.schema([
    ("local_ts_ns", pa.int64()),
    ("exch_ts_ns", pa.int64()),
    ("exch", pa.string()),
    ("symbol", pa.string()),
    ("mark_px", pa.float64()),
    ("index_px", pa.float64()),
    ("current_funding_rate", pa.float64()),
    ("funding_interval_h", pa.int32()),
])


class PartitionedParquetWriter:
    """带盘口去重、ZSTD 压缩与 dt/hr 分区的批处理落盘器。"""

    def __init__(
        self,
        base_dir: str | Path,
        flush_interval_s: float = 30.0,
        max_buffer_rows: int = 50_000,
        heartbeat_keep_s: float = 30.0,
        zstd_level: int = 3,
    ) -> None:
        self.base_dir = Path(base_dir)
        self.flush_interval_s = flush_interval_s
        self.max_buffer_rows = max_buffer_rows
        self.heartbeat_keep_ns = int(heartbeat_keep_s * 1_000_000_000)
        self.zstd_level = zstd_level

        self._book_buf: list[dict[str, Any]] = []
        self._stats_buf: list[dict[str, Any]] = []
        self._last_book_flush = time.monotonic()
        self._last_stats_flush = time.monotonic()

        # (exch, symbol) -> (top5_bids_tuple, top5_asks_tuple, last_written_ts_ns)
        self._last_bbo_state: dict[tuple[str, str], tuple[tuple, tuple, int]] = {}
        self.dropped_dup_books = 0

    def add_book(self, event: dict[str, Any]) -> None:
        """接收适配器产出的 book 事件，仅在盘口变化或超过心跳间隔时入队。"""
        exch = str(event["exch"])
        sym = str(event["symbol"])
        ts_ns = int(event["local_ts_ns"])
        bids = tuple((float(p), float(q)) for p, q in event.get("bids", [])[:5])
        asks = tuple((float(p), float(q)) for p, q in event.get("asks", [])[:5])
        if not bids or not asks:
            return

        key = (exch, sym)
        prev = self._last_bbo_state.get(key)
        if prev is not None:
            prev_bids, prev_asks, prev_ts = prev
            if bids == prev_bids and asks == prev_asks and (ts_ns - prev_ts) < self.heartbeat_keep_ns:
                self.dropped_dup_books += 1
                return

        self._last_bbo_state[key] = (bids, asks, ts_ns)

        row: dict[str, Any] = {
            "local_ts_ns": ts_ns,
            "exch_ts_ns": int(event["exch_ts_ns"]) if event.get("exch_ts_ns") is not None else None,
            "exch": exch,
            "symbol": sym,
        }
        for idx in range(5):
            row[f"bid{idx + 1}_p"] = bids[idx][0] if idx < len(bids) else None
            row[f"bid{idx + 1}_q"] = bids[idx][1] if idx < len(bids) else None
            row[f"ask{idx + 1}_p"] = asks[idx][0] if idx < len(asks) else None
            row[f"ask{idx + 1}_q"] = asks[idx][1] if idx < len(asks) else None

        self._book_buf.append(row)
        if len(self._book_buf) >= self.max_buffer_rows or (time.monotonic() - self._last_book_flush) >= self.flush_interval_s:
            self.flush_book()

    def add_stats(self, event: dict[str, Any]) -> None:
        """接收适配器产出的 stats 事件（资金费率/标记价）。"""
        row = {
            "local_ts_ns": int(event["local_ts_ns"]),
            "exch_ts_ns": int(event["exch_ts_ns"]) if event.get("exch_ts_ns") is not None else None,
            "exch": str(event["exch"]),
            "symbol": str(event["symbol"]),
            "mark_px": float(event["mark_px"]) if event.get("mark_px") is not None else None,
            "index_px": float(event["index_px"]) if event.get("index_px") is not None else None,
            "current_funding_rate": float(event["current_funding_rate"]) if event.get("current_funding_rate") is not None else None,
            "funding_interval_h": int(event.get("funding_interval_h", 1)),
        }
        self._stats_buf.append(row)
        if len(self._stats_buf) >= self.max_buffer_rows or (time.monotonic() - self._last_stats_flush) >= self.flush_interval_s:
            self.flush_stats()

    def _write_partitioned(self, rows: list[dict[str, Any]], table_name: str, schema: pa.Schema) -> None:
        if not rows:
            return
        # 按 UTC 日期与小时分桶，避免单文件跨区
        buckets: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for r in rows:
            dt = datetime.fromtimestamp(r["local_ts_ns"] / 1e9, tz=timezone.utc)
            buckets.setdefault((dt.strftime("%Y-%m-%d"), dt.strftime("%H")), []).append(r)

        for (dt_str, hr_str), part_rows in buckets.items():
            out_dir = self.base_dir / table_name / f"dt={dt_str}" / f"hr={hr_str}"
            out_dir.mkdir(parents=True, exist_ok=True)
            ts_tag = part_rows[0]["local_ts_ns"]
            tmp_path = out_dir / f".tmp_{table_name}_{ts_tag}_{os.getpid()}.parquet"
            final_path = out_dir / f"{table_name}_{ts_tag}.parquet"

            tbl = pa.Table.from_pylist(part_rows, schema=schema)
            pq.write_table(
                tbl,
                tmp_path,
                compression="zstd",
                compression_level=self.zstd_level,
                use_dictionary=["exch", "symbol"],
            )
            os.replace(tmp_path, final_path)

    def flush_book(self) -> None:
        if self._book_buf:
            batch, self._book_buf = self._book_buf, []
            self._write_partitioned(batch, "book", BOOK_SCHEMA)
        self._last_book_flush = time.monotonic()

    def flush_stats(self) -> None:
        if self._stats_buf:
            batch, self._stats_buf = self._stats_buf, []
            self._write_partitioned(batch, "stats", STATS_SCHEMA)
        self._last_stats_flush = time.monotonic()

    def close(self) -> None:
        self.flush_book()
        self.flush_stats()