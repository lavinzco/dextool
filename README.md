# dextool

公开永续合约行情录制工具，支持以下五个场所的盘口前 5 档与资金费/标记价格录制：

- **Entropy**（Hyperliquid HIP-3，`dex="io"`，`exch="entropy_hl"`）
- **Lighter**（`exch="lighter"`）
- **Ondo Perps**（`exch="ondo"`）
- **BULK**（`exch="bulk"`）
- **Arcus**（`exch="arcus"`）

**声明：本仓库仅录制公开行情，不接入账户频道，不涉及密钥、签名或任何下单执行逻辑。**

## 安装与运行

```bash
pip install -r requirements.txt
python record_arb_ticks.py
```

## 说明

- 自动发现与核对：启动及每 30 分钟拉取五场官方市场列表，自动订阅至少在两场重叠的可交易永续标的，并对下线或不再重叠的标的自动退订。启动后会打印归一名与各场原始符号，请先人工核对再使用数据。
- 数据输出：每 30 秒原子刷盘至 `data/book_*.parquet` 与 `data/stats_*.parquet`，`Ctrl+C` / `SIGTERM` 退出前强制刷盘。
- 离线测试：`python -m unittest discover -s tests -v`

---

## 首次连网实测时需核对的 4 项（来自规格第 7 节）

首次运行 `python record_arb_ticks.py` 后，建议观察前 2 分钟日志与首个 Parquet 文件，确认：
1. **Ondo `depthBooksPerps`**：确认推送帧为全量快照而非增量；若实帧为增量，当前代码会自动跳过缺单侧帧，需在说明中记录。
2. **BULK `l2Snapshot`**：确认省略 `aggregation` 字段时服务端正常推送；若报错必填，再补原始粒度值。
3. **Arcus `oraclePrices`**：确认无 `id` 全局订阅能收到批次推送，以及载荷字段名与 `contents.oraclePrices` 一致。
4. **启动打印的 `pairs`**：核对五场原始符号映射无误，确认没有因命名差异导致的漏配或错配。
