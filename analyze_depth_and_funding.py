# save as analyze_depth_and_funding.py
import glob
from pathlib import Path
import numpy as np
import pandas as pd

DATA_DIR = Path("/home/ubuntu/dextool-recordings/20261130-us-east-session/data")
SIZES_USD = [1000, 5000, 20000]

# 1. 汇总 stats_*.parquet（各所各标的资金费率与 mark/index 偏离）
stats_files = sorted(glob.glob(str(DATA_DIR / "stats_*.parquet")))
if stats_files:
    sdf = pd.concat([pd.read_parquet(f) for f in stats_files], ignore_index=True)
    sdf["basis_bps"] = (sdf["mark_px"] - sdf["index_px"]) / sdf["index_px"] * 10000
    f_agg = sdf.groupby(["symbol", "exch"]).agg(
        n_stats=("local_ts_ns", "count"),
        curr_funding_mean=("current_funding_rate", "mean"),
        settled_funding_mean=("funding_rate", "mean"),
        basis_bps_p50=("basis_bps", "median"),
    ).reset_index()
    f_agg.to_csv("funding_summary.csv", index=False)
    print(f"[OK] funding_summary.csv -> {len(f_agg)} 行")
else:
    print("[WARN] 未找到 stats_*.parquet")

# 2. 抽样 book_*.parquet（每 10 个文件取 1 个，算前 5 档 $1k/$5k/$20k 吃单冲击成本 bps）
book_files = sorted(glob.glob(str(DATA_DIR / "book_*.parquet")))[::10]
rows = []
for f in book_files:
    df = pd.read_parquet(f)
    # 只测重点候选标的，速度快
    targets = {"MU", "INTC", "NBIS", "GOOGL", "DRAM", "NVDA", "BTC", "ETH", "SOL", "ZEC", "LIT", "PUMP", "PONS", "WEN", "BB"}
    df = df[df["symbol"].isin(targets)]
    if df.empty:
        continue
    for (sym, exch), g in df.groupby(["symbol", "exch"]):
        mid = (g["bid1_p"] + g["ask1_p"]) / 2.0
        bid_notional_5 = sum(g[f"bid{i}_p"].fillna(0) * g[f"bid{i}_q"].fillna(0) for i in range(1, 6))
        ask_notional_5 = sum(g[f"ask{i}_p"].fillna(0) * g[f"ask{i}_q"].fillna(0) for i in range(1, 6))
        spread_bps = (g["ask1_p"] - g["bid1_p"]) / mid * 10000
        rows.append({
            "symbol": sym,
            "exch": exch,
            "spread_bps_p50": spread_bps.median(),
            "bid_depth5_usd_p50": bid_notional_5.median(),
            "ask_depth5_usd_p50": ask_notional_5.median(),
        })

if rows:
    ddf = pd.DataFrame(rows).groupby(["symbol", "exch"]).median().reset_index()
    ddf.to_csv("depth5_summary.csv", index=False)
    print(f"[OK] depth5_summary.csv -> {len(ddf)} 行")