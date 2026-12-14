#!/usr/bin/env python3
"""
analyze_49h_funding.py
严格分窗对比周末 42.6h 与美股常规盘中 6.5h 的 6 组高净费率差候选标的：
- 禁止跨时间窗口拼接或前向填充（两段样本间存在 8h44m 断档）
- 统一资金费率量纲：lighter 除以 100，其余场所保持每小时小数
- 严格因果对齐：同窗口内按分钟向下取整取该分钟最新观测值并做内连接
"""

from __future__ import annotations

import argparse
import glob
import os
import sys
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

# 默认数据目录
DEFAULT_WEEKEND_DIR = "/home/ubuntu/dextool-analysis-24h/data-pre-restart"
DEFAULT_US_SESSION_DIR = "/home/ubuntu/dextool-recordings/20261130-us-east-session/data"

# 路径 2 待检验的 6 组候选标的
CANDIDATE_PAIRS: List[Dict[str, str]] = [
    {"pair_id": "GOOGL_S-HL_L-ARCUS", "symbol": "GOOGL", "short_venue": "entropy_hl", "long_venue": "arcus"},
    {"pair_id": "SNDK_S-HL_L-ARCUS", "symbol": "SNDK", "short_venue": "entropy_hl", "long_venue": "arcus"},
    {"pair_id": "LIT_S-LIGHTER_L-ARCUS", "symbol": "LIT", "short_venue": "lighter", "long_venue": "arcus"},
    {"pair_id": "LIT_S-LIGHTER_L-ONDO", "symbol": "LIT", "short_venue": "lighter", "long_venue": "ondo"},
    {"pair_id": "SKHYNIX_S-ONDO_L-BULK", "symbol": "SKHYNIX", "short_venue": "ondo", "long_venue": "bulk"},
    {"pair_id": "ANT_S-ONDO_L-ARCUS", "symbol": "ANT", "short_venue": "ondo", "long_venue": "arcus"},
]

# 已知存在合约乘数/估值基准差异的标的（硬性剔除护栏）
EXCLUDED_SYMBOLS = {"QNT", "OPENAI"}

HOURS_PER_YEAR = 24.0 * 365.0


def canonical_symbol(raw: str) -> str:
    """将各所原始标的名规范为统一基础代码（严格对齐 recorder.normalize.norm_base，严禁剥离裸 USD）。"""
    s = str(raw).split(":")[-1].strip().upper()
    for suffix in (
        "-USD.P",
        "_USD.P",
        "-USD-PERP",
        "-USDT-PERP",
        "-PERP",
        "_PERP",
        "-USDC",
        "_USDC",
        "/USDC",
        "-USDT",
        "_USDT",
        "/USDT",
        "-USD",
        "_USD",
        "/USD",
    ):
        if s.endswith(suffix) and len(s) > len(suffix):
            return s[: -len(suffix)]
    if s.endswith(".P") and len(s) > 2:
        return s[:-2]
    return s


def detect_columns(columns: List[str]) -> Dict[str, str]:
    """自动识别 stats_*.parquet 的核心字段名（优先匹配 dextool 现行 local_ts_ns / exch 契约）。"""
    col_set = set(columns)

    def pick(candidates: List[str], field_name: str) -> str:
        for c in candidates:
            if c in col_set:
                return c
        raise KeyError(f"无法识别 {field_name} 字段，当前列为: {sorted(columns)}")

    return {
        "ts": pick(["local_ts_ns", "exch_ts_ns", "ts_ms", "recv_ts_ms", "timestamp_ms", "timestamp", "ts", "time"], "timestamp"),
        "venue": pick(["exch", "venue", "exchange", "source", "dex"], "venue"),
        "symbol": pick(["symbol", "base_symbol", "asset", "market", "coin"], "symbol"),
        "funding": pick(["current_funding_rate", "funding_rate", "funding"], "funding_rate"),
    }


def parse_ts_to_hkt(series: pd.Series) -> pd.Series:
    """将时间戳统一转换为带时区的 HKT (Asia/Hong_Kong) datetime。"""
    if pd.api.types.is_datetime64_any_dtype(series):
        dt = pd.to_datetime(series, utc=True)
        return dt.dt.tz_convert("Asia/Hong_Kong")

    vals = pd.to_numeric(series, errors="coerce")
    med = vals.dropna().median()
    if pd.isna(med):
        raise ValueError("时间戳列全为空或无法解析为数值")

    if med > 1e17:
        unit = "ns"
    elif med > 1e14:
        unit = "us"
    elif med > 1e11:
        unit = "ms"
    else:
        unit = "s"

    return pd.to_datetime(vals, unit=unit, utc=True).dt.tz_convert("Asia/Hong_Kong")


def load_regime_stats(
    data_dir: str,
    regime_name: str,
    target_symbols: set[str],
    target_venues: set[str],
) -> pd.DataFrame:
    """逐文件读取 stats_*.parquet，仅保留目标标的与场所，并完成量纲统一。"""
    pattern = os.path.join(data_dir, "stats_*.parquet")
    files = sorted(glob.glob(pattern))
    if not files:
        # 兼容子目录递归查找
        files = sorted(glob.glob(os.path.join(data_dir, "**", "stats_*.parquet"), recursive=True))
    if not files:
        raise FileNotFoundError(f"[{regime_name}] 未找到任何 stats_*.parquet 文件: {data_dir}")

    chunks: List[pd.DataFrame] = []
    col_map: Optional[Dict[str, str]] = None

    for fp in files:
        df_raw = pd.read_parquet(fp)
        if df_raw.empty:
            continue
        if col_map is None:
            col_map = detect_columns(list(df_raw.columns))

        sub = df_raw[[col_map["ts"], col_map["venue"], col_map["symbol"], col_map["funding"]]].copy()
        sub.columns = ["ts_raw", "venue", "symbol_raw", "raw_funding_rate"]

        sub["venue"] = sub["venue"].astype(str).str.strip().str.lower()
        sub = sub[sub["venue"].isin(target_venues)]
        if sub.empty:
            continue

        sub["symbol"] = sub["symbol_raw"].map(canonical_symbol)
        sub = sub[sub["symbol"].isin(target_symbols) & (~sub["symbol"].isin(EXCLUDED_SYMBOLS))]
        if sub.empty:
            continue

        sub["raw_funding_rate"] = pd.to_numeric(sub["raw_funding_rate"], errors="coerce")
        sub = sub.dropna(subset=["raw_funding_rate"])
        if sub.empty:
            continue

        sub["ts_hkt"] = parse_ts_to_hkt(sub["ts_raw"])
        chunks.append(sub[["ts_hkt", "venue", "symbol", "raw_funding_rate"]])

    if not chunks:
        return pd.DataFrame(columns=["regime", "ts_hkt", "venue", "symbol", "raw_funding_rate", "hourly_rate"])

    df = pd.concat(chunks, ignore_index=True)
    df["regime"] = regime_name

    # 量纲统一：lighter 为每小时百分比数值必须除以 100；binance_usdm 为每 8 小时小数必须除以 8
    df["hourly_rate"] = np.where(
        df["venue"] == "lighter",
        df["raw_funding_rate"] / 100.0,
        np.where(
            df["venue"] == "binance_usdm",
            df["raw_funding_rate"] / 8.0,
            df["raw_funding_rate"],
        ),
    )

    # 异常值体检告警（每小时绝对值 > 5% 时提示人工核查）
    extreme_cnt = int((df["hourly_rate"].abs() > 0.05).sum())
    if extreme_cnt > 0:
        print(
            f"[WARN] {regime_name}: 检测到 {extreme_cnt} 条 |hourly_rate| > 5%/hr 的极端记录，请核对原始量纲。",
            file=sys.stderr,
        )

    return df.sort_values("ts_hkt").reset_index(drop=True)


def align_pair_within_regime(
    df_regime: pd.DataFrame,
    symbol: str,
    short_venue: str,
    long_venue: str,
    bucket_freq: str = "1min",
) -> pd.DataFrame:
    """
    在单一窗口内对齐空头腿与多头腿：
    - 按 bucket_freq 向下取整，取该桶内最新一条观测值（严格因果，不前向填充）
    - 仅保留双边均有报价的分钟桶（inner join）
    - 净小时费率 = short_hourly_rate - long_hourly_rate（正值表示持仓吃息）
    """
    sub = df_regime[df_regime["symbol"] == symbol]
    if sub.empty:
        return pd.DataFrame()

    s_leg = sub[sub["venue"] == short_venue].copy()
    l_leg = sub[sub["venue"] == long_venue].copy()
    if s_leg.empty or l_leg.empty:
        return pd.DataFrame()

    s_leg["bucket_hkt"] = s_leg["ts_hkt"].dt.floor(bucket_freq)
    l_leg["bucket_hkt"] = l_leg["ts_hkt"].dt.floor(bucket_freq)

    s_agg = s_leg.sort_values("ts_hkt").groupby("bucket_hkt", as_index=False)["hourly_rate"].last()
    l_agg = l_leg.sort_values("ts_hkt").groupby("bucket_hkt", as_index=False)["hourly_rate"].last()

    merged = pd.merge(
        s_agg.rename(columns={"hourly_rate": "short_rate"}),
        l_agg.rename(columns={"hourly_rate": "long_rate"}),
        on="bucket_hkt",
        how="inner",
    )
    if merged.empty:
        return merged

    merged["net_hourly_rate"] = merged["short_rate"] - merged["long_rate"]
    merged["net_apr_pct"] = merged["net_hourly_rate"] * HOURS_PER_YEAR * 100.0
    merged["short_apr_pct"] = merged["short_rate"] * HOURS_PER_YEAR * 100.0
    merged["long_apr_pct"] = merged["long_rate"] * HOURS_PER_YEAR * 100.0
    return merged.sort_values("bucket_hkt").reset_index(drop=True)


def summarize_pair_regime(aligned: pd.DataFrame, pair: Dict[str, str], regime_name: str) -> Dict[str, object]:
    """计算单标的在单窗口内的持续性、分位数与脉冲特征。"""
    base = {
        "pair_id": pair["pair_id"],
        "symbol": pair["symbol"],
        "short_venue": pair["short_venue"],
        "long_venue": pair["long_venue"],
        "regime": regime_name,
    }
    if aligned.empty:
        return {
            **base,
            "matched_mins": 0,
            "coverage_hrs": 0.0,
            "mean_apr": np.nan,
            "p10_apr": np.nan,
            "p50_apr": np.nan,
            "p90_apr": np.nan,
            "max_apr": np.nan,
            "pos_pct": np.nan,
            "gt20_pct": np.nan,
            "short_mean_apr": np.nan,
            "long_mean_apr": np.nan,
            "pulse_ratio_p90_p50": np.nan,
        }

    apr = aligned["net_apr_pct"]
    p10, p50, p90 = np.percentile(apr, [10, 50, 90])
    # 脉冲比：p90 / p50（仅当 p50 > 1% 时有意义，越大说明越偏向瞬时脉冲而非稳态）
    pulse_ratio = (p90 / p50) if abs(p50) > 1.0 else np.nan

    return {
        **base,
        "matched_mins": int(len(aligned)),
        "coverage_hrs": round(len(aligned) / 60.0, 2),
        "mean_apr": round(float(apr.mean()), 2),
        "p10_apr": round(float(p10), 2),
        "p50_apr": round(float(p50), 2),
        "p90_apr": round(float(p90), 2),
        "max_apr": round(float(apr.max()), 2),
        "pos_pct": round(float((apr > 0).mean() * 100.0), 1),
        "gt20_pct": round(float((apr > 20.0).mean() * 100.0), 1),
        "short_mean_apr": round(float(aligned["short_apr_pct"].mean()), 2),
        "long_mean_apr": round(float(aligned["long_apr_pct"].mean()), 2),
        "pulse_ratio_p90_p50": round(float(pulse_ratio), 2) if not np.isnan(pulse_ratio) else np.nan,
    }


def build_hourly_profile(aligned: pd.DataFrame, pair: Dict[str, str], regime_name: str) -> pd.DataFrame:
    """按 HKT 小时聚合，用于观察盘中脉冲时点（如美股 22:30 开盘前后）。"""
    if aligned.empty:
        return pd.DataFrame()
    tmp = aligned.copy()
    tmp["hour_hkt"] = tmp["bucket_hkt"].dt.strftime("%Y-%m-%d %H:00")
    prof = (
        tmp.groupby("hour_hkt", as_index=False)
        .agg(
            mins=("net_apr_pct", "count"),
            mean_apr=("net_apr_pct", "mean"),
            p50_apr=("net_apr_pct", "median"),
            p90_apr=("net_apr_pct", lambda x: float(np.percentile(x, 90))),
            pos_pct=("net_apr_pct", lambda x: float((x > 0).mean() * 100.0)),
        )
    )
    prof.insert(0, "regime", regime_name)
    prof.insert(0, "pair_id", pair["pair_id"])
    for c in ("mean_apr", "p50_apr", "p90_apr", "pos_pct"):
        prof[c] = prof[c].round(2)
    return prof


def main() -> None:
    parser = argparse.ArgumentParser(description="分窗对比周末 42.6h 与美股盘中 6.5h 资金费率持续性")
    parser.add_argument("--weekend-dir", default=DEFAULT_WEEKEND_DIR, help="周末 42.6h 数据目录")
    parser.add_argument("--us-dir", default=DEFAULT_US_SESSION_DIR, help="美股盘中 6.5h 数据目录")
    parser.add_argument("--bucket", default="1min", help="同窗因果对齐时间桶（默认 1min）")
    parser.add_argument("--out-dir", default=".", help="CSV 结果输出目录")
    args = parser.parse_args()

    target_symbols = {p["symbol"] for p in CANDIDATE_PAIRS}
    target_venues = {p["short_venue"] for p in CANDIDATE_PAIRS} | {p["long_venue"] for p in CANDIDATE_PAIRS}

    print("1/3 正在加载周末 42.6h 样本...")
    df_wknd = load_regime_stats(args.weekend_dir, "weekend_42.6h", target_symbols, target_venues)
    print(f"    周末有效记录: {len(df_wknd):,} 条")

    print("2/3 正在加载美股盘中 6.5h 样本...")
    df_us = load_regime_stats(args.us_dir, "us_session_6.5h", target_symbols, target_venues)
    print(f"    盘中有效记录: {len(df_us):,} 条")

    print("3/3 正在分窗对齐与计算统计量（严禁跨窗拼接）...\n")
    summary_rows: List[Dict[str, object]] = []
    hourly_dfs: List[pd.DataFrame] = []

    regimes: List[Tuple[str, pd.DataFrame]] = [
        ("weekend_42.6h", df_wknd),
        ("us_session_6.5h", df_us),
    ]

    for pair in CANDIDATE_PAIRS:
        for regime_name, df_reg in regimes:
            aligned = align_pair_within_regime(
                df_reg,
                symbol=pair["symbol"],
                short_venue=pair["short_venue"],
                long_venue=pair["long_venue"],
                bucket_freq=args.bucket,
            )
            summary_rows.append(summarize_pair_regime(aligned, pair, regime_name))
            hp = build_hourly_profile(aligned, pair, regime_name)
            if not hp.empty:
                hourly_dfs.append(hp)

    summary_df = pd.DataFrame(summary_rows)
    hourly_df = pd.concat(hourly_dfs, ignore_index=True) if hourly_dfs else pd.DataFrame()

    # 终端格式化输出
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 180)
    pd.set_option("display.max_rows", 100)

    print("=== [核心对比] 周末 42.6h vs 美股盘中 6.5h 净资金费率（年化 APR %） ===")
    display_cols = [
        "pair_id", "regime", "coverage_hrs", "mean_apr", "p10_apr", "p50_apr", "p90_apr",
        "pos_pct", "gt20_pct", "short_mean_apr", "long_mean_apr", "pulse_ratio_p90_p50",
    ]
    print(summary_df[display_cols].to_string(index=False))

    if not hourly_df.empty:
        print("\n=== [盘中脉冲检验] 美股盘中 6.5h 分小时净 APR（HKT） ===")
        us_hourly = hourly_df[hourly_df["regime"] == "us_session_6.5h"]
        pivot_p50 = us_hourly.pivot(index="hour_hkt", columns="pair_id", values="p50_apr")
        print(pivot_p50.to_string())

    # 落盘 CSV 便于后续复核与画图
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path = out_dir / "funding_49h_summary.csv"
    hourly_path = out_dir / "funding_49h_hourly_profile.csv"
    summary_df.to_csv(summary_path, index=False)
    hourly_df.to_csv(hourly_path, index=False)
    print(f"\n已导出结果:\n  - {summary_path}\n  - {hourly_path}")


if __name__ == "__main__":
    main()