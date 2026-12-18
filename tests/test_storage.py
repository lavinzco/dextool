import asyncio
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow.parquet as pq

from recorder.storage import GB, Policy, StorageGuard, rollup
from recorder.writer import PartitionedParquetWriter


class StorageTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        usage = patch("recorder.storage.shutil.disk_usage")
        self.usage = usage.start().return_value
        self.addCleanup(usage.stop)
        self.usage.free = 80 * GB
        self.guard = StorageGuard(self.root)
        self.writer = PartitionedParquetWriter(self.root, guard=self.guard)
        self.now = int(time.time() // 3600) * 3600
        self.base = dict(exch="bullet", symbol="BTC", bids=[(99, 1)], asks=[(101, 2)],
                         current_funding_rate=0.0, local_ts_ns=self.now * 10**9)

    def write(self, hours):
        event = dict(self.base, local_ts_ns=(self.now - hours * 3600) * 10**9)
        self.writer.add_book(event)
        self.writer.add_stats(event)
        self.writer.close()

    def aggregate(self):
        self.guard.maintain()
        for part in self.guard.pending:
            rollup(part)
            self.assertTrue(part.ready())
            self.assertEqual(pq.ParquetFile(part.output).metadata.num_rows, 1)

    def test_expiry_and_active_hour(self):
        self.write(24 * 91)
        self.write(24 * 8)
        self.write(0)
        self.aggregate()
        self.assertEqual(len(self.guard.pending), 4)
        self.guard.maintain()
        self.assertEqual([p.table for p in self.guard._scan()], ["book", "stats", "stats"])
        self.guard.policy = Policy(rollup_gb=1e-9)
        self.guard.maintain()
        self.assertEqual(len(list(self.root.glob("rollup_1m/*.parquet"))), 1)

    def test_pressure_and_late_file(self):
        self.write(5)
        self.write(4)
        self.aggregate()
        old, newer = self.guard.pending[:2]
        self.write(5)
        self.usage.free = 30 * GB
        self.guard.maintain()
        self.assertTrue(old.files[0].exists())
        self.assertFalse(newer.files[0].exists())
        self.assertEqual(len(self.guard.pending), 2)
        self.assertEqual(len(list(self.root.glob("stats/*/*/*.parquet"))), 3)

    def test_budget_and_failed_rollup(self):
        self.write(4)
        self.guard.policy = Policy(book_gb=1e-9, stats_gb=1e-9)
        self.guard.maintain()
        part = self.guard.pending[0]
        with patch("downsample_1m.aggregate", side_effect=OSError("test")):
            with self.assertRaises(OSError):
                rollup(part)
        self.assertFalse(part.ready())
        self.assertTrue(part.files[0].exists())
        self.aggregate()
        self.guard.maintain()
        self.assertFalse(list(self.guard._scan()))

    def test_pause_resume_and_heartbeat(self):
        self.writer.add_book(self.base)
        self.usage.free = 15 * GB
        self.guard.refresh()
        self.assertEqual(self.writer.flush_book(), 0)
        self.writer.add_book(dict(self.base, symbol="ETH"))
        self.writer.add_stats(self.base)
        self.writer.add_stats(dict(self.base, exch_ts_ns=1))
        self.assertEqual(len(self.writer._stats_buf), 1)
        self.writer.add_stats(dict(self.base, local_ts_ns=self.base["local_ts_ns"] + 30_000_000_000))
        self.usage.free = 9 * GB
        self.guard.refresh()
        self.writer.add_stats(dict(self.base, symbol="ETH"))
        self.assertEqual(self.writer.flush_stats(), 0)
        self.usage.free = 55 * GB
        self.guard.refresh()
        self.assertEqual(self.writer.flush_book(), 1)
        self.assertEqual(self.writer.flush_stats(), 2)

    def test_invalid_policy(self):
        with self.assertRaises(ValueError):
            Policy(pause_all_gb=30)

    def test_guard_background_and_shutdown(self):
        self.write(4)

        async def run():
            stop = asyncio.Event()
            task = asyncio.create_task(self.guard.run(stop))
            try:
                for _ in range(200):
                    if len(list(self.root.glob("rollup_1m/*.sha256"))) == 2:
                        break
                    await asyncio.sleep(0.05)
                self.assertEqual(len(list(self.root.glob("rollup_1m/*.sha256"))), 2)
            finally:
                stop.set()
                await task

        asyncio.run(run())
        self.guard.maintain()
        self.assertFalse(self.guard.pending)

    def test_empty_book_rollup_does_not_authorize_cleanup(self):
        self.writer.add_book(dict(self.base, bids=[(103, 1)],
                                  local_ts_ns=(self.now - 9 * 86400) * 10**9))
        self.writer.close()
        self.guard.maintain()
        part = self.guard.pending[0]
        with self.assertRaises(ValueError):
            rollup(part)
        self.guard.maintain()
        self.assertTrue(part.files[0].exists())
        self.assertFalse(part.ready())

    def test_interrupted_cleanup_and_unrelated_files(self):
        self.write(6)
        self.write(5)
        self.write(6)
        self.aggregate()
        part = self.guard.pending[0]
        part.files[0].unlink()
        folder = part.files[1].parent
        other = folder / "book_backup.parquet"
        other.touch()
        temp = folder / ".tmp_book_123_456_789.parquet"
        temp.touch()
        os.utime(temp, (1, 1))
        self.usage.free = 25 * GB
        self.guard.maintain()
        self.assertFalse(temp.exists())
        self.assertTrue(other.exists())
        self.assertFalse(part.files[1].exists())
        self.assertTrue(part.output.exists())

    def test_pressure_stops_after_recovery(self):
        self.write(6)
        self.write(5)
        self.aggregate()
        old, newer = self.guard.pending[:2]
        with patch.object(self.guard, "refresh", side_effect=lambda: setattr(self.guard, "free", next(free))):
            free = iter([34, 50, 50])
            self.guard.maintain()
        self.assertFalse(old.files[0].exists())
        self.assertTrue(newer.files[0].exists())
