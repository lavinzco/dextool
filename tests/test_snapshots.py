import unittest

import httpx

from recorder.adapters.snapshots import AftermathAdapter, BulletAdapter


class SnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def test_aftermath_metadata_and_bigints(self):
        market = {
            "objectId": "0x1",
            "marketParams": {"baseAssetSymbol": "BTCUSD", "fundingFrequencyMs": "3600000n"},
            "marketState": {"openInterest": 3},
            "nextFundingTimestampMs": "1797573600000n",
            "estimatedFundingRate": 0,
            "indexPrice": 100,
        }
        responses = {
            "all-markets": {"markets": [market]},
            "markets": {"marketDatas": [{"market": market, "metadata": {"symbol": "BTC"}}]},
            "orderbooks": {"orderbooks": [{"orderbook": {
                "bids": [{"price": 99, "size": 2}],
                "asks": [{"price": 101, "size": 1}],
            }}]},
        }

        def handle(request):
            self.assertEqual(request.method, "POST")
            return httpx.Response(200, json=responses[request.url.path.split("/")[-1]])

        stats = []
        adapter = AftermathAdapter(on_stats=stats.append)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            targets = await adapter.discover(client)
            adapter.set_targets(targets)
            book = await adapter.book(client, targets["BTC"])
            await adapter.stats(client, targets)
        self.assertEqual(book["bids"], [(99, 2)])
        self.assertIsNone(book["exch_ts_ns"])
        self.assertIsNone(stats[0]["mark_px"])
        self.assertEqual(stats[0]["current_funding_rate"], 0)
        self.assertEqual(stats[0]["funding_timestamp_ns"], 1797573600000000000)

    async def test_bullet_market_filter_and_timestamps(self):
        item = {"baseAsset": "BTC", "symbol": "BTC-USD", "contractType": "CryptoPerp", "status": "TRADING"}
        responses = {
            "exchangeInfo": {"symbols": [item, dict(item, baseAsset="ETH", status="HALT")]},
            "depth": {"bids": [["99", "1"]], "asks": [["101", "2"]], "E": 1797573356090967},
            "premiumIndex": [
                {"symbol": "ETH-USD"},
                {"symbol": "BTC-USD", "estimatedFundingRate": "0", "lastFundingRate": "0.001",
                 "time": 1797573350684},
            ],
        }

        def handle(request):
            return httpx.Response(200, json=responses[request.url.path.split("/")[-1]])

        stats = []
        adapter = BulletAdapter(on_stats=stats.append)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            targets = await adapter.discover(client)
            self.assertEqual(set(targets), {"BTC"})
            adapter.set_targets(targets)
            book = await adapter.book(client, targets["BTC"])
            await adapter.stats(client, targets)
            adapter.set_targets({})
            await adapter.stats(client, targets)
        self.assertEqual(book["exch_ts_ns"], 1797573356090967000)
        self.assertEqual(len(stats), 1)
        self.assertEqual(stats[0]["exch_ts_ns"], 1797573350684000000)
        self.assertEqual(stats[0]["current_funding_rate"], 0)
        self.assertEqual(stats[0]["funding_rate"], 0.001)
