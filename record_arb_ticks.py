"""五场公开行情录制入口（Entropy / Lighter / Ondo / BULK / Arcus；只录行情，不下单）。"""

import asyncio
import signal

from recorder.adapters.arcus import ArcusAdapter
from recorder.adapters.bulk import BulkAdapter
from recorder.adapters.entropy import EntropyAdapter
from recorder.adapters.lighter import LighterAdapter
from recorder.adapters.ondo import OndoAdapter
from recorder.core import DATA_DIR, flush_all, flush_loop
from recorder.discovery import discover_once, discovery_loop


async def main() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    adapters = [
        EntropyAdapter(),
        LighterAdapter(),
        OndoAdapter(),
        BulkAdapter(),
        ArcusAdapter(),
    ]

    per_base, per_venue = await discover_once(adapters)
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
    tasks.append(asyncio.create_task(discovery_loop(adapters, stop_event)))
    tasks.append(asyncio.create_task(flush_loop(stop_event)))

    await stop_event.wait()
    print("[Shutdown] 收到退出信号，停止协程并强制刷盘...")
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await flush_all()
    print("[Shutdown] 完成。")


if __name__ == "__main__":
    asyncio.run(main())