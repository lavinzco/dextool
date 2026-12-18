"""多所公开行情并发录制主入口（全 14 所统一接入 PartitionedParquetWriter；纯只读，不下单）。"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
from pathlib import Path

from recorder.adapters.arcus import ArcusAdapter
from recorder.adapters.base import BaseAdapter, FunctionAdapter, MarketInfo
from recorder.adapters.binance_usdm import EXCH as BINANCE_EXCH
from recorder.adapters.binance_usdm import discover_symbols as discover_binance
from recorder.adapters.binance_usdm import stream_binance_usdm
from recorder.adapters.bulk import BulkAdapter
from recorder.adapters.coinbase import EXCH as COINBASE_EXCH
from recorder.adapters.coinbase import discover_symbols as discover_coinbase
from recorder.adapters.coinbase import stream_coinbase
from recorder.adapters.derive_perp import EXCH as DERIVE_EXCH
from recorder.adapters.derive_perp import discover_symbols as discover_derive
from recorder.adapters.derive_perp import stream_derive_perp
from recorder.adapters.entropy import EntropyAdapter
from recorder.adapters.hyperliquid import EXCH as HL_EXCH
from recorder.adapters.hyperliquid import discover_symbols as discover_hyperliquid
from recorder.adapters.hyperliquid import stream_hyperliquid
from recorder.adapters.lighter import LighterAdapter
from recorder.adapters.ondo import OndoAdapter
from recorder.adapters.popdex import EXCH as POPDEX_EXCH
from recorder.adapters.popdex import discover_symbols as discover_popdex
from recorder.adapters.popdex import stream_popdex
from recorder.adapters.qfex import EXCH as QFEX_EXCH
from recorder.adapters.qfex import discover_symbols as discover_qfex
from recorder.adapters.qfex import stream_qfex
from recorder.adapters.risex import EXCH as RISEX_EXCH
from recorder.adapters.risex import discover_symbols as discover_risex
from recorder.adapters.risex import stream_risex
from recorder.adapters.snapshots import AftermathAdapter, BulletAdapter
from recorder.core import DATA_DIR, FLUSH_INTERVAL
from recorder.discovery import discover_once, discovery_loop
from recorder.storage import Policy, StorageGuard
from recorder.writer import PartitionedParquetWriter


def build_adapters(selected_venues: list[str] | None = None) -> list[BaseAdapter]:
    """构造全部 14 家交易所统一 Adapter 列表，可选按 exch 名称过滤。"""
    all_adapters: list[BaseAdapter] = [
        EntropyAdapter(),
        LighterAdapter(),
        OndoAdapter(),
        BulkAdapter(),
        ArcusAdapter(),
        FunctionAdapter(BINANCE_EXCH, discover_binance, stream_binance_usdm),
        FunctionAdapter(COINBASE_EXCH, discover_coinbase, stream_coinbase),
        FunctionAdapter(HL_EXCH, discover_hyperliquid, stream_hyperliquid),
        FunctionAdapter(POPDEX_EXCH, discover_popdex, stream_popdex),
        FunctionAdapter(QFEX_EXCH, discover_qfex, stream_qfex),
        AftermathAdapter(),
        BulletAdapter(),
        FunctionAdapter(DERIVE_EXCH, discover_derive, stream_derive_perp),
        FunctionAdapter(RISEX_EXCH, discover_risex, stream_risex),
    ]
    if not selected_venues:
        return all_adapters

    wanted = {v.strip().lower() for v in selected_venues if v.strip()}
    known = {a.exch for a in all_adapters}
    unknown = sorted(wanted - known)
    if unknown:
        raise ValueError(f"未知交易所标识: {unknown}，支持列表: {sorted(known)}")
    return [a for a in all_adapters if a.exch in wanted]


async def main(data_dir: Path = DATA_DIR, selected_venues: list[str] | None = None,
               policy: Policy = Policy()) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    data_dir.mkdir(parents=True, exist_ok=True)
    guard = StorageGuard(data_dir, policy)
    writer = PartitionedParquetWriter(base_dir=data_dir, flush_interval_s=float(FLUSH_INTERVAL), guard=guard)
    logging.info("磁盘剩余 %.2f GB，自动清理策略 %s", guard.free, policy)
    adapters = build_adapters(selected_venues)
    for adapter in adapters:
        adapter.set_sinks(writer.add_book, writer.add_stats)

    catalog_cache: dict[str, dict[str, MarketInfo]] = {}
    per_base, per_venue = await discover_once(adapters, prev_catalogs=catalog_cache)
    if not per_base:
        print("[Exit] 未找到至少两场重叠的可交易标的，退出。")
        return

    for adapter in adapters:
        adapter.set_targets(per_venue.get(adapter.exch, {}))

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop_event.set))

    tasks = [asyncio.create_task(a.run(stop_event)) for a in adapters]
    tasks.append(asyncio.create_task(discovery_loop(adapters, stop_event, prev_catalogs=catalog_cache)))
    flush = asyncio.create_task(writer.flush_loop(stop_event))
    maintenance = asyncio.create_task(guard.run(stop_event))

    await stop_event.wait()
    print("[Shutdown] 收到退出信号，停止协程并强制刷盘...")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await flush
    await writer.flush_all_async()
    await maintenance
    if writer._book_buf or writer._stats_buf:
        logging.error("退出时仍有未写入数据 book=%d stats=%d", len(writer._book_buf), len(writer._stats_buf))
    print(f"[Shutdown] 完成（累计去重跳过 book={writer.dropped_dup_books}）。")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="dextool 多所公开行情并发录制器")
    p.add_argument("--storage-config", type=Path, help="磁盘策略 JSON，可只写需要覆盖的字段")
    p.add_argument("--data-dir", type=Path, default=DATA_DIR, help="Parquet 落盘根目录（默认 ./data）")
    p.add_argument("--venues", nargs="*", default=None, help="可选：仅录制指定 exch 列表（默认全部 14 所）")
    return p.parse_args()


if __name__ == "__main__":
    cli_args = parse_args()
    config = json.loads(cli_args.storage_config.read_text(encoding="utf-8-sig")) if cli_args.storage_config else {}
    asyncio.run(main(cli_args.data_dir, cli_args.venues, Policy(**config)))
