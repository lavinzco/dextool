"""多场市场发现：至少两场重叠即录，支持定期重扫、热增订与热退订（单场失败保留上次目录防抖动）。"""
from __future__ import annotations

import asyncio
from collections import defaultdict

import httpx

from recorder.adapters.base import BaseAdapter, MarketInfo
from recorder.core import DISCOVERY_INTERVAL


def compute_overlaps(
    catalogs: dict[str, dict[str, MarketInfo]],
    min_venues: int = 2,
) -> tuple[dict[str, dict[str, MarketInfo]], dict[str, dict[str, MarketInfo]]]:
    """
    输入: {exch: {base: MarketInfo}}
    返回:
      - per_base: {base: {exch: MarketInfo}}（仅保留 >= min_venues 的标的）
      - per_venue: {exch: {base: MarketInfo}}（供各 adapter 订阅）
    """
    base_map: dict[str, dict[str, MarketInfo]] = defaultdict(dict)
    for exch, markets in catalogs.items():
        for base, info in markets.items():
            base_map[base][exch] = info

    per_base = {base: venues for base, venues in sorted(base_map.items()) if len(venues) >= min_venues}
    per_venue: dict[str, dict[str, MarketInfo]] = {exch: {} for exch in catalogs}
    for base, venues in per_base.items():
        for exch, info in venues.items():
            per_venue[exch][base] = info
    return per_base, per_venue


async def discover_once(
    adapters: list[BaseAdapter],
    prev_catalogs: dict[str, dict[str, MarketInfo]] | None = None,
) -> tuple[dict[str, dict[str, MarketInfo]], dict[str, dict[str, MarketInfo]]]:
    """并发拉取各场目录；单场失败打印错误并回退上次缓存目录（若有），不阻断其余场所。"""
    catalogs: dict[str, dict[str, MarketInfo]] = {}
    async with httpx.AsyncClient(timeout=15.0) as client:
        results = await asyncio.gather(
            *(a.discover(client) for a in adapters),
            return_exceptions=True,
        )
    for adapter, res in zip(adapters, results):
        if isinstance(res, Exception):
            fallback = prev_catalogs.get(adapter.exch, {}) if prev_catalogs else {}
            catalogs[adapter.exch] = dict(fallback)
            if fallback:
                print(f"[Discovery Error] {adapter.exch} 拉取失败 ({res})，保留上次缓存 {len(fallback)} 个标的")
            else:
                print(f"[Discovery Error] {adapter.exch} 拉取失败: {res}")
        else:
            catalogs[adapter.exch] = res
            if prev_catalogs is not None:
                prev_catalogs[adapter.exch] = dict(res)
            print(f"[Discovery] {adapter.exch}: 获取 {len(res)} 个可交易标的")

    per_base, per_venue = compute_overlaps(catalogs, min_venues=2)
    print(f"[Discovery] 共匹配 {len(per_base)} 个重叠标的（>=2 场，请核对原始名称）:")
    for base, venues in per_base.items():
        detail = " | ".join(f"{exch}: {info.display()}" for exch, info in sorted(venues.items()))
        print(f"  - {base:<12} | {detail}")
    return per_base, per_venue


async def discovery_loop(
    adapters: list[BaseAdapter],
    stop_event: asyncio.Event,
    prev_catalogs: dict[str, dict[str, MarketInfo]] | None = None,
) -> None:
    cache = prev_catalogs if prev_catalogs is not None else {}
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=DISCOVERY_INTERVAL)
        except asyncio.TimeoutError:
            _, per_venue = await discover_once(adapters, prev_catalogs=cache)
            for adapter in adapters:
                adapter.set_targets(per_venue.get(adapter.exch, {}))
