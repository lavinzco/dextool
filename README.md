# dextool

录制 14 家交易所的公开行情，按 UTC 小时保存五档盘口和市场统计，用于跨所价差、资金费率和 Lead-Lag 研究。程序只读取公开接口，无需私钥，不下单。

**升级前请先备份需要长期留存的 Tick。** 录制器启动后会自动扫描指定数据目录，包括升级前已有的标准小时分区。符合策略的旧原始文件会在完成分钟汇总后自动删除，汇总无法还原逐笔变化。每个目录只运行一个录制进程，请将需永久保存的副本放在其他目录或其他机器上。

## 在 Linux VPS 上运行

建议使用 Python 3.11 或 3.12。新安装执行以下命令。

~~~bash
git clone https://github.com/lavinzco/dextool.git
cd dextool
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
mkdir -p data
df -h data
.venv/bin/python -u record_arb_ticks.py --data-dir ./data
~~~

已有部署先停止旧录制进程，确认数据目录和备份，再在仓库里更新。新版自动汇总需要 DuckDB。若原来用 systemd 或其他进程管理器，请更新后通过原服务启动，避免重复运行。

~~~bash
git pull --ff-only
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests
~~~

默认启动全部适配器。只想验证两家新平台时可运行以下命令。

~~~bash
.venv/bin/python -u record_arb_ticks.py --venues aftermath bullet --data-dir ./sample
~~~

程序按基础标的匹配，只录制至少两家所共有的标的。每 30 分钟重新发现一次市场，单家发现失败时沿用进程内上一次成功的目录。初始没有重叠标的时程序退出。用 Ctrl+C 或 SIGTERM 正常停止，允许当前汇总完成。禁止写入或刷盘失败时，退出会记录未落盘的条数。

## 200 GB 磁盘策略

容量采用十进制 GB。默认预算合计 150 GB，剩余空间供操作系统、日志、分析临时文件和应急使用。检查依据是数据目录所在文件系统的实际可用空间。请把原始数据和汇总放在同一文件系统。

| 数据 | 默认预算 | 时间上限 | 清理顺序 |
| --- | ---: | ---: | --- |
| 五档盘口 book | 120 GB | 7 天 | 时间或容量任一超限，从最旧的已汇总小时开始 |
| 市场统计 stats | 15 GB | 90 天 | 独立执行时间和容量限制 |
| 自动分钟汇总 rollup_1m | 15 GB | 无固定天数 | 优先回收已无对应原始分区的最旧汇总 |

这些预算是清理目标。当前小时、结束后不足 5 分钟的分区、未成功汇总的原始文件和仍有原始分区的汇总受到保护，可能暂时超出预算。首次启动有历史积压时会逐小时补算。不要根据磁盘标称容量推断可完整录制的天数。

| 可用空间 | 默认行为 |
| --- | --- |
| ≥ 50 GB | 正常接收，执行时间和容量清理 |
| < 50 GB | 记录警告，清理超过 24 小时的录制器临时盘口和统计文件 |
| < 35 GB | 额外回收已汇总的旧盘口，直到恢复到 50 GB 或没有合格分区 |
| < 20 GB | 暂停接收和刷写盘口，优先保留统计 |
| < 10 GB | 暂停两类行情写入及新汇总任务，继续检查和回收合格文件 |

各级措施叠加。默认每 60 秒发起一轮维护，异步刷盘前也刷新剩余空间。恢复到对应写入阈值后自动恢复。**暂停期间的新事件会被丢弃，不会补录。** 已排队的事件留在内存中等待重试，每类最多缓存 10 万条，满后停止接收该类新事件。其他进程抢占磁盘、正在执行的写入及检查间隔仍可能导致空间耗尽。

若可用空间低于 10 GB 且没有可清理分区，需先转移其他文件或扩容，使汇总能够继续。报告、手工生成的汇总、旧版平铺文件、系统日志和其他程序的文件不受自动预算管理。后台运行建议使用有日志上限的 systemd journal 或配置 logrotate。

### 修改阈值

可直接使用默认设置，也可复制 [storage.example.json](storage.example.json) 到仓库外，仅保留要覆盖的字段。修改后重启生效。阈值应满足 0 < pause_all_gb < pause_book_gb < cleanup_gb < warning_gb。warning_gb 同时是紧急回收的目标。

~~~bash
cp storage.example.json ~/dextool-storage.json
.venv/bin/python -u record_arb_ticks.py --storage-config ~/dextool-storage.json
~~~

### 巡检

~~~bash
df -h data
du -sh data/book data/stats data/rollup_1m
find data/rollup_1m -name '*.parquet' | sort | tail
for kind in book stats; do
  find "data/$kind" -name "${kind}_*.parquet" -type f -mmin -360 -printf '%s\n' |
    awk -v k="$kind" '{s+=$1} END {printf "%s 6h %.2f GB, 24h estimate %.2f GB\n",k,s/1e9,4*s/1e9}'
done
~~~

连续运行满 6 小时再看估算，若期间有清理或断流会低估。以每天盘口 30 GB 为例，120 GB 预算约能保留 4 天。建议覆盖交易高峰后再调整。重点关注日志中的“汇总失败”“超过预算”“暂停接收”和“恢复接收”。

## 数据格式和汇总

~~~text
data/
  book/dt=YYYY-MM-DD/hr=HH/book_<时间戳>_<序号>.parquet
  stats/dt=YYYY-MM-DD/hr=HH/stats_<时间戳>_<序号>.parquet
  rollup_1m/book_dt=YYYY-MM-DD_hr=HH.parquet
  rollup_1m/stats_dt=YYYY-MM-DD_hr=HH.parquet
  rollup_1m/*.sha256
  reports/YYYY-MM-DD/
~~~

- 原始数据按本地接收时间分区，使用 ZSTD 压缩。默认每 30 秒或任一队列达到 5 万条时触发刷盘。local_ts_ns 和 exch_ts_ns 均为纳秒，缺失的交易所时间戳留空。
- 每个交易所和标的独立去重。盘口比较五档价格和数量，统计比较价格、费率、资金时间、持仓量及周期等业务字段。持续收到相同值时每 30 秒保留一次。统计行均值按保留样本计算。
- 自动任务用 DuckDB 逐小时生成分钟特征。盘口包含点差分位数、五档名义深度和末次中价，过滤交叉盘及非正买价。统计包含平均标记价、指数价、小时费率和简单年化值。Lighter 百分比除以 100，Binance 费率按 8 小时折算。跨币种比较前请核对报价货币和合约乘数。
- 汇总写入临时文件，检查可读性后替换正式文件。旁边的 .sha256 清单记录汇总大小、修改时间和原始文件元数据的摘要，不是文件内容校验和。迟到文件需要重新汇总。清单不匹配、汇总失败时保留原始数据。不要手工改动自动汇总文件和清单。

## 交易所标识

| 标识 | 市场与采集方式 |
| --- | --- |
| binance_usdm | Binance USD-M 永续，WebSocket 五档和标记价 |
| coinbase | Coinbase 现货，仅盘口 |
| hyperliquid | Hyperliquid 原生永续 |
| entropy_hl | Entropy HIP-3 市场 |
| lighter | Lighter 本地增量簿 |
| ondo | Ondo 美股永续，部分费率缺失 |
| bulk | BULK 加密和传统资产 |
| arcus | Arcus 加密和传统资产 |
| aftermath | [Aftermath](https://aftermath.finance/perpetuals/BTC-USDC) USDC 永续，REST 快照，缺失的标记价和时间戳留空 |
| bullet | [Bullet](https://app.bullet.xyz/trade?r=TRIA) REST 快照，分别记录预估和上期费率 |
| popdex | PopDEX REST 盘口和统计 |
| qfex | QFEX WebSocket，部分股票按本币报价 |
| derive_perp | Derive 永续 |
| risex | RISEx 增量簿和当前费率 |

REST 轮询间隔受标的数量及网络延迟影响，分析毫秒级领先关系时需区分数据源。TxFlow 已退出录制，历史分析选项仍保留。

## 离线分析

自动分钟汇总随录制器启动，无需 cron。daily_maintenance.sh 现在只分析 UTC 昨日的原始盘口，使用仓库下的 .venv 和 data，可通过 PYTHON、DATA_DIR 环境变量覆盖。旧的独立删除任务应停用，避免绕过汇总检查。分析所需原始分区若已清理，分钟表无法替代 Tick 回测。

~~~bash
bash daily_maintenance.sh
DAY=$(date -u -d yesterday +%F)
.venv/bin/python analyze_lead_lag.py --data-dir data --date "$DAY" --symbols BTC ETH SOL --out lead_lag.csv
.venv/bin/python downsample_1m.py --data-dir data --date "$DAY" --out-dir exports
.venv/bin/python discover_arb_pipeline.py --data-dir data --out-dir analysis --stage b --memory-limit 1GB
~~~

手工导出只读取仍在磁盘上的原始文件。自动汇总单连接配置 2 个线程、512 MB DuckDB 内存和 2 GB 临时空间上限。请为 Python、网络连接和其他分析进程单独预留资源。
