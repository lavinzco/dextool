"""UTC 小时分区的容量管理。只管理本录制器生成的文件。"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import os
import re
import shutil
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger(__name__)
GB = 10**9
HOUR = 3600


@dataclass(frozen=True)
class Policy:
    book_gb: float = 120
    stats_gb: float = 15
    rollup_gb: float = 15
    book_days: int = 7
    stats_days: int = 90
    warning_gb: float = 50
    cleanup_gb: float = 35
    pause_book_gb: float = 20
    pause_all_gb: float = 10
    check_seconds: int = 60

    def __post_init__(self):
        if any(type(x) not in (int, float) or not math.isfinite(x) for x in vars(self).values()):
            raise ValueError("策略配置必须是有限数值")
        if not (0 < self.pause_all_gb < self.pause_book_gb < self.cleanup_gb < self.warning_gb):
            raise ValueError("需要 0 < pause_all_gb < pause_book_gb < cleanup_gb < warning_gb")
        if min(self.book_gb, self.stats_gb, self.rollup_gb, self.book_days,
               self.stats_days, self.check_seconds) <= 0:
            raise ValueError("容量、天数和检查周期必须为正数")


@dataclass(frozen=True)
class Partition:
    table: str
    start: int
    files: tuple[Path, ...]
    size: int
    hashes: tuple[str, ...]
    output: Path

    def manifest(self) -> set[str]:
        marker = self.output.with_suffix(".sha256")
        if marker.is_symlink() or self.output.is_symlink():
            return set()
        try:
            stat = self.output.stat()
            lines = marker.read_text().splitlines()
            if stat.st_size and lines and lines[0] == f"{stat.st_size}:{stat.st_mtime_ns}":
                return set(lines[1:])
        except FileNotFoundError:
            pass
        return set()

    def ready(self) -> bool:
        # 清理中断时，已汇总清单仍覆盖剩下的原始文件。
        return self.manifest().issuperset(self.hashes)


def snapshot(root: Path, table: str, folder: Path) -> Partition:
    tag = folder.parent.name + "_" + folder.name
    start = datetime.strptime(tag, "dt=%Y-%m-%d_hr=%H").replace(tzinfo=timezone.utc)
    files = []
    size = 0
    hashes = []
    for path in sorted(folder.glob(f"{table}_*.parquet")):
        if not re.fullmatch(rf"{table}_[0-9]+_[0-9]+\.parquet", path.name) or path.is_symlink():
            continue
        st = path.stat()
        files.append(path)
        size += st.st_size
        hashes.append(hashlib.sha256(f"{path.name}:{st.st_size}:{st.st_mtime_ns}".encode()).hexdigest())
    output = root / "rollup_1m" / f"{table}_{tag}.parquet"
    return Partition(table, int(start.timestamp()), tuple(files), size, tuple(hashes), output)


def rollup(part: Partition) -> None:
    import duckdb
    from downsample_1m import aggregate

    out = part.output
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".parquet.tmp")
    marker = out.with_suffix(".sha256")
    if tmp.is_symlink() or marker.is_symlink() or out.is_symlink():
        raise ValueError("汇总文件不允许使用符号链接")
    if part.manifest().difference(part.hashes):
        raise ValueError("缺少原始文件，保留已有汇总并跳过覆盖")
    try:
        with duckdb.connect() as con:
            aggregate(con, part.table, [str(p) for p in part.files], tmp)
            if not con.execute("SELECT count(*) FROM read_parquet(?)", [str(tmp)]).fetchone()[0]:
                raise ValueError("分钟汇总为空，保留原始数据")
        marker.unlink(missing_ok=True)
        os.replace(tmp, out)
        stat = out.stat()
        marker.write_text(f"{stat.st_size}:{stat.st_mtime_ns}\n" + "\n".join(part.hashes))
    finally:
        tmp.unlink(missing_ok=True)


class StorageGuard:
    def __init__(self, root: Path, policy: Policy = Policy()):
        self.root = root.resolve()
        self.policy = policy
        self.pending: list[Partition] = []
        self.free = 0
        self.refresh()

    def refresh(self):
        try:
            self.free = shutil.disk_usage(self.root).free / GB
        except OSError:
            self.free = 0
            log.exception("无法读取剩余空间，暂停写入")

    def allowed(self, table: str) -> bool:
        limit = self.policy.pause_book_gb if table == "book" else self.policy.pause_all_gb
        return self.free >= limit

    def _scan(self, clean_temp=False):
        for table in ("book", "stats"):
            for folder in sorted((self.root / table).glob("dt=????-??-??/hr=??")):
                if folder.resolve() != folder or not folder.is_dir():
                    continue
                try:
                    if clean_temp:
                        for tmp in folder.glob(f".tmp_{table}_*.parquet"):
                            if (re.fullmatch(rf"\.tmp_{table}_\d+_\d+_\d+\.parquet", tmp.name)
                                    and not tmp.is_symlink() and time.time() - tmp.stat().st_mtime > 86400):
                                tmp.unlink()
                                log.warning("清理超过一天的临时文件 %s", tmp)
                    part = snapshot(self.root, table, folder)
                except (FileNotFoundError, ValueError):
                    continue
                if part.files:
                    yield part

    def maintain(self):
        self.refresh()
        policy = self.policy
        now = time.time()
        archive = self.root / "rollup_1m"
        if archive.resolve() != archive:
            raise ValueError("rollup_1m 不允许使用符号链接")
        parts = list(self._scan(clean_temp=self.free < policy.warning_gb))
        pending = []
        pressure = self.free < policy.cleanup_gb
        protected = {p.output for p in parts}
        for table in ("book", "stats"):
            total = sum(p.size for p in parts if p.table == table)
            limit = (policy.book_gb if table == "book" else policy.stats_gb) * GB
            age = (policy.book_days if table == "book" else policy.stats_days) * 86400
            for part in parts:
                if part.table != table or part.start + HOUR + 300 > now:
                    continue
                if not part.ready():
                    pending.append(part)
                    continue
                urgent = table == "book" and pressure and self.free < policy.warning_gb
                if total <= limit and part.start + HOUR > now - age and not urgent:
                    continue
                folder = part.files[0].parent
                if folder.resolve() != folder or snapshot(self.root, table, folder) != part or not part.ready():
                    continue
                for path in part.files:
                    path.unlink()
                total -= part.size
                protected.discard(part.output)
                if not any(folder.iterdir()):
                    folder.rmdir()
                self.refresh()
                log.warning("回收 %s %d bytes，剩余 %.2f GB", folder, part.size, self.free)
            if total > limit:
                log.warning("%s 超过预算，保留尚未完成汇总或仍在写入的分区", table)

        self.pending = pending
        outputs = sorted(
            (p for p in archive.glob("*.parquet") if not p.is_symlink() and
             re.fullmatch(r"(book|stats)_dt=\d{4}-\d\d-\d\d_hr=\d\d\.parquet", p.name)),
            key=lambda p: p.name.split("_", 1)[1],
        )
        total = sum(p.stat().st_size for p in outputs)
        for path in outputs:
            if total <= policy.rollup_gb * GB:
                break
            if path in protected or not path.with_suffix(".sha256").is_file():
                continue
            size = path.stat().st_size
            path.unlink()
            path.with_suffix(".sha256").unlink()
            total -= size
            log.warning("汇总超限，删除 %s", path)
        if total > policy.rollup_gb * GB:
            log.warning("汇总超限，仍有原始数据的小时汇总受到保护")
        self.refresh()
        if self.free < policy.warning_gb:
            log.warning("剩余 %.2f GB，允许写入 book=%s stats=%s", self.free,
                        self.allowed("book"), self.allowed("stats"))

    async def run(self, stop: asyncio.Event):
        worker = None
        try:
            while not stop.is_set():
                try:
                    await asyncio.to_thread(self.maintain)
                    if worker is None or worker.done():
                        worker = asyncio.create_task(self._aggregate(stop, self.pending))
                except Exception:
                    log.exception("磁盘维护失败，下一轮重试")
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self.policy.check_seconds)
                except asyncio.TimeoutError:
                    pass
        finally:
            if worker:
                await worker

    async def _aggregate(self, stop, pending):
        for part in pending:
            await asyncio.to_thread(self.refresh)
            if stop.is_set() or not self.allowed("stats"):
                return
            try:
                await asyncio.to_thread(rollup, part)
                log.info("已汇总 %s", part.output)
            except Exception:
                log.exception("汇总失败，保留原始数据 %s", part.output)
