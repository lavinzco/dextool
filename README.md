# dextool

**多所 Perp DEX & CEX 公开行情并发录制与跨所套利研究工具**

`dextool` 是一个面向轻量级 VPS 设计的**纯只读（Read-Only）**高频行情采集与离线量化分析套件。它支持同时录制 **14 家主流 CEX 与 Perp DEX** 的双时间戳前 5 档订单簿（L2 Orderbook）与资金费率/标记价（Stats），并内置基于 PyArrow 与 DuckDB 的低内存流式分析管线，用于挖掘**跨所 Lead-Lag 延迟套利**、**Maker+Taker 做市搬砖**及**跨所资金费率 Carry** 机会。

> **安全声明**：本仓库仅连接各交易所公开行情接口，**不包含任何私钥管理、签名或实盘下单功能**。

---

## 核心特性

*   **14 所全覆盖与自动重叠发现**：自动扫描各所可交易永续/现货市场，按基础标的归一化后仅订阅多所重叠标的，避免长尾孤立合约浪费带宽与磁盘。
*   **双时间戳数据契约**：每条盘口与统计快照同时记录本机接收墙钟（`local_ts_ns`）与交易所时间戳（`exch_ts_ns`，缺失时严格置空不伪造），精准还原实盘机器人所见的真实网络延迟。
*   **VPS 友好的低资源落盘**：
    *   **Change-Only 盘口去重**：前 5 档价格与挂单量未变化时自动跳过写入（每 30 秒保留 1 条心跳防断流误判），削减 70%+ 冗余写入。
    *   **ZSTD 分区批写**：按 `dt=YYYY-MM-DD/hr=HH` 目录分区与 ZSTD 压缩原子刷盘，彻底消灭海量碎文件，不落盘冗余 `raw_json`。
*   **防 OOM 离线分析管线**：
    *   **DuckDB 磁盘直查降采样**：限制 512MB 内存，将亿级原始 Tick 压缩为 MB 级 1 分钟特征表（点差、5 档深度、统一量纲资金费率）。
    *   **单标的流式 Lead-Lag 引擎**：通过 PyArrow 谓词下推逐币种分析 50ms 网格互相关与 200ms 跳动脉冲响应（`POST1S%`），内置 WS 断流空窗隔离与美股盘中时段拆分，峰值内存 < 200MB。

---

## 支持交易所一览（14 所）

| 内部 `exch` 标识 | 交易所 | 角色 / 类型 | 盘口数据源 (`book`) | 资金费数据源 (`stats`) | 备注与口径说明 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`binance_usdm`** | Binance USD-M | CEX Leader 锚（永续） | WS `depth5@100ms` | WS `markPrice@1s` | 资金费为 **8 小时小数**，分析需除以 8 |
| **`coinbase`** | Coinbase Advanced | CEX Leader 锚（现货） | WS `level2`（分片本地簿） | 无（纯现货） | 仅写 `book`，不产 `stats` |
| **`hyperliquid`** | Hyperliquid | Perp DEX（原生永续） | WS `l2Book` | WS `activeAssetCtx` | 仅含原生永续；`stats` 无交易所时间戳 |
| **`entropy_hl`** | Entropy (HL HIP-3) | Perp DEX（`io:` 部署器） | WS `l2Book` | WS `activeAssetCtx` | 专注美股 RWA（如 `io:MU`, `io:INTC`） |
| **`lighter`** | Lighter | Perp DEX | WS 本地订单簿 | WS / REST | 资金费为**每小时百分比**，分析需除以 100 |
| **`ondo`** | Ondo Perps | Perp DEX（美股 RWA） | WS 订单簿 | WS / REST | 部分记录缺失资金费率，分析需过滤空值 |
| **`bulk`** | BULK | Perp DEX（加密 & TradFi） | WS 订单簿 | WS / REST | 点差最紧、前 5 档深度最厚 |
| **`arcus`** | Arcus | Perp DEX（加密 & RWA） | WS 订单簿 | WS / REST | 1 小时小数费率 |
| **`aftermath`** | [Aftermath](https://aftermath.finance/perpetuals/BTC-USDC) | USDC 永续 | REST `markets/orderbooks` | REST `markets` | 无快照时间戳，缺失标记价时置空 |
| **`bullet`** | [Bullet](https://app.bullet.xyz/trade?r=TRIA) | 永续 | REST `depth` | REST `premiumIndex` | 预估费率与上一期费率分别记录 |
| **`popdex`** | PopDEX | Perp DEX（加密 & RWA） | REST `orderbook` | REST `tickers` (`limit=100`) | 13 位毫秒时间戳 |
| **`qfex`** | QFEX | Perp DEX（24/7 RWA） | WS `level2` (`mds.qfex.com`) | WS `funding` / `market_stats` | 东京同区撮合；注意亚洲股（`SKHYNIX`/`SAMSUNG`/`CXMT`）为本币计价 |
| **`derive_perp`** | Derive v3 | Perp DEX（加密 & 指数） | WS `orderbook.*.1.10` | WS `ticker_slim.*.1000` | 1 小时小数费率；`US500`/`US100`/`ANT` 首批核心套利腿 |
| **`risex`** | RISEx | Perp DEX（RISE Chain） | WS 本地增量簿 (`orderbook`) | REST `/v1/markets` `current_funding_rate` | `predicted_funding_rate` 恒为 `0`，真实 1h 小数费率在 `current_funding_rate` |

---

## 目录结构

```text
dextool/
├── README.md
├── requirements.txt
├── record_arb_ticks.py           # 多所并发录制主入口
├── downsample_1m.py              # DuckDB 1 分钟降采样聚合脚本
├── analyze_lead_lag.py           # 低内存流式 Lead-Lag（互相关 + 跳动脉冲）
├── analyze_depth_and_funding.py  # 盘口点差、5 档深度与资金费率体检
├── analyze_49h_funding.py        # 跨时段（盘中 vs 周末）资金费率持续性分析
├── scripts/
│   └── daily_maintenance.sh      # VPS 每日定时降采样、出报与旧数据清理脚本
├── recorder/
│   ├── core.py                   # 录制调度与事件分发
│   ├── discovery.py              # 跨所标的发现与重叠过滤
│   ├── normalize.py              # 标的符号归一化
│   ├── writer.py                 # Change-Only 去重 + ZSTD 分区 Parquet 写入器
│   └── adapters/                 # 14 家交易所独立适配器
│       ├── base.py
│       ├── binance_usdm.py
│       ├── coinbase.py
│       ├── hyperliquid.py
│       ├── entropy.py
│       ├── lighter.py
│       ├── ondo.py
│       ├── bulk.py
│       ├── arcus.py
│       ├── snapshots.py              # Aftermath / Bullet
│       ├── popdex.py
│       └── qfex.py
└── tests/
    └── test_recorder.py          # 适配器与写入器单元测试
```

---

## 快速开始

### 1. 环境准备

建议使用 **Python 3.10+** 与独立虚拟环境（推荐部署在 AWS 东京 `ap-northeast-1` 以获得最佳 DEX 延迟）：

```bash
git clone <your-repo-url> dextool
cd dextool

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

运行单元测试确认环境正常：

```bash
python -m unittest discover -s tests
```

### 2. 启动行情录制

```bash
# 前台运行（默认落盘至 ./data）
python record_arb_ticks.py

# 后台常驻运行（推荐配合 nohup / tmux / systemd）
nohup python record_arb_ticks.py > recorder.log 2>&1 &
```

### 3. 实时巡检落盘状态（零内存加载）

使用 DuckDB 一键核对各交易所的落盘行数、覆盖标的数与最新时间戳：

```bash
python -c "
import duckdb
for tbl in ('book', 'stats'):
    print(f'=== {tbl.upper()} ===')
    print(duckdb.sql(f\"SELECT exch, count(*) AS rows, count(DISTINCT symbol) AS syms, max(local_ts_ns) AS last_ts FROM read_parquet('data/{tbl}/**/*.parquet') GROUP BY 1 ORDER BY 2 DESC\"))
"
```

---

## 离线分析管线

### 1. 1 分钟降采样聚合（推荐每日执行）

将高频原始盘口与统计数据压缩为轻量的 `features_1m.parquet`（中位/P90 点差、前 5 档美元深度）与 `funding_1m.parquet`（已统一为每小时小数费率与年化 APR）：

```bash
# 处理指定 UTC 日期
python downsample_1m.py --data-dir ./data --date 2026-12-11

# 处理全量目录
python downsample_1m.py --data-dir ./data
```

### 2. Lead-Lag 延迟套利分析

基于 50ms 网格互相关与 200ms 跳动脉冲响应，自动识别 Leader / Follower、峰值滞后毫秒数（`peak_lag_ms`）及跳动后 1 秒内可追击占比（`post_1s_share`）：

```bash
# 分析默认核心高流动标的
python analyze_lead_lag.py --data-dir ./data --date 2026-12-11 --out lead_lag_summary.csv

# 指定特定标的集合
python analyze_lead_lag.py --data-dir ./data --symbols BTC ETH SOL MU NVDA GOOGL --out lead_lag_custom.csv
```

### 3. 跨时段资金费率持续性分析

对比周末与美股常规盘中的跨所净资金费率衰减情况：

```bash
python analyze_49h_funding.py
```

---

## VPS 自动化运维（防磁盘打满）

仓库内置 `scripts/daily_maintenance.sh`，可在每日美股收盘后（UTC 06:00 / HKT 14:00）自动完成：
1. 生成前一日的 `rollup_1m` 1 分钟特征与资金费率底表；
2. 生成前一日的 `lead_lag_YYYY-MM-DD.csv` 延迟分析日报；
3. 自动清理超过 **4 天** 的原始 `book_*.parquet` 碎片，永久保留体积极小的 `stats` 与 `rollup_1m` 数据。

配置方式：

```bash
chmod +x /home/ubuntu/dextool/scripts/daily_maintenance.sh
(crontab -l 2>/dev/null; echo "0 6 * * * /home/ubuntu/dextool/scripts/daily_maintenance.sh >> /home/ubuntu/dextool/maintenance.log 2>&1") | crontab -
```

---

## 数据契约与已知排雷指南

在做离线回测或策略筛选时，务必注意以下实测发现的数据细节：

1. **资金费率量纲差异**：
   * `lighter` 的原始 `current_funding_rate` 为**每小时百分比数值**，统一量纲时必须除以 `100`。
   * `binance_usdm` 为**每 8 小时小数**，折算每小时费率需除以 `8`。
   * `ondo` 部分 `stats` 行不含有效费率，聚合前必须过滤 `IS NOT NULL`。
   * `downsample_1m.py` 已内置上述换算逻辑。
2. **合约规格/估值基准与跨币种计价错配护栏**：
   * `QNT`（`arcus` vs `lighter`）与 `OPENAI`（`lighter` vs `ondo`）存在合约乘数或估值基准差异，跨所价差分析时必须剔除。
   * `GOOG`（如 QFEX）与 `GOOGL`（如 Entropy/Arcus）为不同类别股票，禁止静默合并。
   * `qfex` 亚洲股票永续（`SKHYNIX` KRW、`SAMSUNG` KRW、`CXMT` CNH）为**本币计价**，在未接入实时 FX 汇率与 Quanto 换算前，必须维持 `abs(mid_A / mid_B - 1) < 1%` 硬性过滤自动拦截。
3. **资金费率评分与基差口径（2026-12-13 补丁）**：
   * 严禁按 1h 瞬时 APR 选币（防 `popdex` 等 2–4h 脉冲费率诱骗）；必须使用 **6h–12h 滚动 P25 / 中位数净 APR** 排序，对近 12h 翻转次数 `flip_count > 2` 施加惩罚，优先 `0-flip` + 低双边盘口点差（`< 8 bps`）标的（如 `US500`/`US100` vs `derive_perp`、`ANT` vs `bulk`）。
   * **基差计算禁令**：判断建仓/平仓价差成本与跨所价差偏离时，**必须直接读取双边实时盘口 `bid1 / ask1`**，严禁用 `stats` 中的 `mark_px - index_px` 替代。
4. **严格防前视与空窗隔离**：
   * 所有时间序列分析仅使用已到达的因果历史数据；WS 断流超过 `1.5s` 的区段及其前后 `5s` 缓冲区在 Lead-Lag 计算中会被自动屏蔽，绝不跨窗前向填充。