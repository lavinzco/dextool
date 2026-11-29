"""交易所 Adapter 抽象基类。"""

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True)
class MarketInfo:
    base: str
    raw_symbol: str
    market_id: Any = None

    def display(self) -> str:
        if self.market_id is not None:
            return f"{self.raw_symbol} (id={self.market_id})"
        return self.raw_symbol


class BaseAdapter(ABC):
    exch: str = ""

    def __init__(self) -> None:
        self._desired: dict[str, MarketInfo] = {}
        self._sub_changed = asyncio.Event()

    @abstractmethod
    async def discover(self, client: httpx.AsyncClient) -> dict[str, MarketInfo]:
        """拉取该场可交易永续目录，返回 {norm_base: MarketInfo}。"""

    def set_targets(self, targets: dict[str, MarketInfo]) -> None:
        """由发现循环调用：更新本场应订阅的标的集合（支持增订与退订）。"""
        if targets != self._desired:
            self._desired = dict(targets)
            self._sub_changed.set()

    @abstractmethod
    async def run(self, stop_event: asyncio.Event) -> None:
        """连接公开 WS、维护心跳/重连、响应订阅变更并写入共享缓冲。"""