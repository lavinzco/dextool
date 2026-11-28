# dextool

Entropy（Hyperliquid 上的 `io` HIP-3 DEX）与 Lighter 的行情录制工具。只录盘口和资金费，不下单。

## 运行

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python record_arb_ticks.py
```

启动时会拉取两边官方市场列表并打印重叠标的，请先核对。盘口写入 `data/book_*.parquet`，资金费和标记价格写入 `data/stats_*.parquet`。`Ctrl+C` 会先刷盘再退出。
