"""交易所 Adapter 抽象基类及函数式适配器桥接器。"""
from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from recorder.core import BOOK_BUFFER, STATS_BUFFER

log = logging.getLogger(__name__)

EventSink = Callable[[dict[str, Any]], None]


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

    def __init__(
        self,
        on_book: EventSink | None = None,
        on_stats: EventSink | None = None,
    ) -> None:
        self._desired: dict[str, MarketInfo] = {}
        self._sub_changed = asyncio.Event()
        self._on_book: EventSink | None = on_book
        self._on_stats: EventSink | None = on_stats

    def set_sinks(self, on_book: EventSink, on_stats: EventSink) -> None:
        """注入统一落盘回调（如 PartitionedParquetWriter.add_book / add_stats）。"""
        self._on_book = on_book
        self._on_stats = on_stats

    def emit_book(self, event: dict[str, Any]) -> None:
        if self._on_book is not None:
            self._on_book(event)
        else:
            BOOK_BUFFER.append(event)

    def emit_stats(self, event: dict[str, Any]) -> None:
        if self._on_stats is not None:
            self._on_stats(event)
        else:
            STATS_BUFFER.append(event)

    @abstractmethod
    async def discover(self, client: Any) -> dict[str, MarketInfo]:
        """拉取该场可交易永续/现货目录，返回 {norm_base: MarketInfo}。"""

    def set_targets(self, targets: dict[str, MarketInfo]) -> None:
        """由发现循环调用：更新本场应订阅的标的集合（支持增订与退订）。"""
        if targets != self._desired:
            self._desired = dict(targets)
            self._sub_changed.set()

    @abstractmethod
    async def run(self, stop_event: asyncio.Event) -> None:
        """连接公开行情源、维护心跳/重连、响应订阅变更并写入事件回调。"""


class FunctionAdapter(BaseAdapter):
    """将函数式适配器 (discover_symbols + stream_xxx) 桥接为统一 BaseAdapter。"""

    def __init__(
        self,
        exch: str,
        discover_fn: Callable[[], Awaitable[dict[str, str]]],
        stream_fn: Callable[[dict[str, str], EventSink, EventSink, asyncio.Event], Awaitable[None]],
        on_book: EventSink | None = None,
        on_stats: EventSink | None = None,
    ) -> None:
        super().__init__(on_book=on_book, on_stats=on_stats)
        self.exch = exch
        self._discover_fn = discover_fn
        self._stream_fn = stream_fn

    async def discover(self, client: Any) -> dict[str, MarketInfo]:
        raw_map = await self._discover_fn()
        return {
            base: MarketInfo(base=base, raw_symbol=raw_sym)
            for base, raw_sym in raw_map.items()
        }

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            self._sub_changed.clear()
            symbol_map = {base: info.raw_symbol for base, info in self._desired.items()}

            if not symbol_map:
                stop_task = asyncio.create_task(stop_event.wait())
                sub_task = asyncio.create_task(self._sub_changed.wait())
                _, pending = await asyncio.wait(
                    (stop_task, sub_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for t in pending:
                    t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                continue

            sub_stop = asyncio.Event()
            stream_task = asyncio.create_task(
                self._stream_fn(symbol_map, self.emit_book, self.emit_stats, sub_stop)
            )
            stop_task = asyncio.create_task(stop_event.wait())
            sub_task = asyncio.create_task(self._sub_changed.wait())

            try:
                done, pending = await asyncio.wait(
                    (stream_task, stop_task, sub_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if sub_task in done or stop_task in done:
                    sub_stop.set()
                    if not stream_task.done():
                        stream_task.cancel()
                for t in pending:
                    t.cancel()
                await asyncio.gather(stream_task, stop_task, sub_task, return_exceptions=True)
            except asyncio.CancelledError:
                sub_stop.set()
                stream_task.cancel()
                stop_task.cancel()
                sub_task.cancel()
                await asyncio.gather(stream_task, stop_task, sub_task, return_exceptions=True)
                break
            except Exception as exc:
                log.warning("[%s] FunctionAdapter loop error: %s", self.exch, exc)
                if not stop_event.is_set():
                    await asyncio.sleep(2.0)
