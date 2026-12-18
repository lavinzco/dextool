"""Aftermath 和 Bullet 公开 REST 快照。每个市场单独请求盘口，避免按数组位置错配。"""
from __future__ import annotations

import asyncio
import logging
import time
from abc import abstractmethod

import httpx

from recorder.adapters.base import BaseAdapter, MarketInfo
from recorder.core import DEPTH_LEVELS, to_float, to_ns
from recorder.normalize import norm_base

log = logging.getLogger(__name__)


class SnapshotAdapter(BaseAdapter):
    @abstractmethod
    async def book(self, client: httpx.AsyncClient, market: MarketInfo) -> dict:
        """返回单个市场的盘口事件。"""

    @abstractmethod
    async def stats(self, client: httpx.AsyncClient, targets: dict[str, MarketInfo]) -> None:
        """批量获取并发送统计事件。"""

    async def run(self, stop_event: asyncio.Event) -> None:
        async with httpx.AsyncClient(timeout=10.0) as client:
            async def poll_books():
                # 每轮最多四个并发请求，每批间隔至少 250ms。
                while not stop_event.is_set():
                    markets = list(self._desired.values())
                    for i in range(0, len(markets), 4):
                        if stop_event.is_set():
                            return
                        batch = markets[i:i + 4]
                        results = await asyncio.gather(
                            *(self.book(client, m) for m in batch), return_exceptions=True
                        )
                        for market, row in zip(batch, results):
                            if isinstance(row, BaseException):
                                log.warning("[%s] %s book: %s", self.exch, market.base, row)
                            elif (self._desired.get(market.base) == market
                                  and row["bids"] and row["asks"]):
                                self.emit_book(row)
                        await asyncio.sleep(0.25)
                    await asyncio.sleep(0.75)

            async def poll_stats():
                while not stop_event.is_set():
                    targets = self._desired.copy()
                    if targets:
                        try:
                            await self.stats(client, targets)
                        except (httpx.HTTPError, KeyError, TypeError, ValueError, IndexError) as exc:
                            log.warning("[%s] stats: %s", self.exch, exc)
                    await asyncio.sleep(5)

            tasks = [asyncio.create_task(fn()) for fn in (poll_books, poll_stats, stop_event.wait)]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


class BulletAdapter(SnapshotAdapter):
    exch = "bullet"
    url = "https://tradingapi.mainnet.bullet.xyz/fapi/v1"

    async def discover(self, client):
        response = await client.get(f"{self.url}/exchangeInfo")
        response.raise_for_status()
        markets = {}
        for item in response.json()["symbols"]:
            if item["status"] != "TRADING" or "perp" not in item["contractType"].lower():
                continue
            base = norm_base(item["baseAsset"])
            markets[base] = MarketInfo(base, item["symbol"])
        return markets

    async def book(self, client, market):
        response = await client.get(f"{self.url}/depth", params={
            "symbol": market.raw_symbol, "limit": DEPTH_LEVELS,
        })
        received = time.time_ns()
        response.raise_for_status()
        data = response.json()
        return {
            "exch": self.exch, "symbol": market.base, "local_ts_ns": received,
            "exch_ts_ns": to_ns(data.get("E")),
            "bids": [(float(p), float(q)) for p, q in data["bids"][:DEPTH_LEVELS]],
            "asks": [(float(p), float(q)) for p, q in data["asks"][:DEPTH_LEVELS]],
        }

    async def stats(self, client, targets):
        response = await client.get(f"{self.url}/premiumIndex")
        received = time.time_ns()
        response.raise_for_status()
        bases = {m.raw_symbol: base for base, m in targets.items()}
        for item in response.json():
            base = bases.get(item["symbol"])
            if base and self._desired.get(base) == targets[base]:
                self.emit_stats({
                    "exch": self.exch, "symbol": base, "local_ts_ns": received,
                    "exch_ts_ns": to_ns(item.get("time")),
                    "mark_px": to_float(item.get("markPrice")),
                    "index_px": to_float(item.get("indexPrice")),
                    "current_funding_rate": to_float(item.get("estimatedFundingRate")),
                    "funding_rate": to_float(item.get("lastFundingRate")),
                    "funding_timestamp_ns": to_ns(item.get("nextFundingTime")),
                    "funding_interval_h": 1,
                })


class AftermathAdapter(SnapshotAdapter):
    exch = "aftermath"
    url = "https://aftermath.finance/api/perpetuals"
    usdc = "0xdba34672e30cb065b1f93e3ab55318768fd6fef66c15942c9f7cb846e2f900e7::usdc::USDC"

    async def discover(self, client):
        response = await client.post(f"{self.url}/all-markets", json={"collateralCoinType": self.usdc})
        response.raise_for_status()
        ids = [m["objectId"] for m in response.json()["markets"]]
        if not ids:
            return {}
        response = await client.post(f"{self.url}/markets", json={"marketIds": ids})
        response.raise_for_status()
        markets = {}
        for entry in response.json()["marketDatas"]:
            item = entry["market"]
            raw = item["marketParams"]["baseAssetSymbol"]
            # baseAssetSymbol 是 BTCUSD 等交易对，metadata.symbol 才是 BTC。
            base = norm_base((entry.get("metadata") or {}).get("symbol") or raw)
            markets[base] = MarketInfo(base, raw, item["objectId"])
        return markets

    async def book(self, client, market):
        response = await client.post(f"{self.url}/markets/orderbooks", json={
            "marketIds": [market.market_id],
        })
        received = time.time_ns()
        response.raise_for_status()
        data = response.json()["orderbooks"][0]["orderbook"]

        def levels(side):
            return [(float(x["price"]), float(x["size"])) for x in data[side][:DEPTH_LEVELS]]

        return {
            "exch": self.exch, "symbol": market.base, "local_ts_ns": received,
            "exch_ts_ns": None, "bids": levels("bids"), "asks": levels("asks"),
        }

    async def stats(self, client, targets):
        bases = {m.market_id: base for base, m in targets.items()}
        response = await client.post(f"{self.url}/markets", json={"marketIds": list(bases)})
        received = time.time_ns()
        response.raise_for_status()
        for entry in response.json()["marketDatas"]:
            item = entry["market"]
            base = bases.get(item["objectId"])
            if not base or self._desired.get(base) != targets[base]:
                continue
            # SDK 的 bigint 在 JSON 中使用 "123n" 格式。
            frequency = str(item["marketParams"]["fundingFrequencyMs"]).removesuffix("n")
            hours, remainder = divmod(int(frequency), 3_600_000)
            self.emit_stats({
                "exch": self.exch, "symbol": base, "local_ts_ns": received,
                "exch_ts_ns": None, "mark_px": to_float(item.get("markPrice")),
                "index_px": to_float(item.get("indexPrice")),
                "open_interest": to_float(item["marketState"].get("openInterest")),
                "current_funding_rate": to_float(item.get("estimatedFundingRate")) if hours and not remainder else None,
                "funding_interval_h": hours or 1,
                "funding_timestamp_ns": to_ns(str(item.get("nextFundingTimestampMs", "")).removesuffix("n")),
            })
