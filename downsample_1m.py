"""使用 DuckDB 磁盘直查，将高频 book/stats 降采样为 1 分钟特征表（峰值 RAM <= 512MB）。"""
from __future__ import annotations

import argparse
from pathlib import Path
import duckdb


def _glob_for(data_dir: Path, table: str, date_str: str | None) -> str | None:
    sub = data_dir / table
    if sub.exists():
        target = (sub / f"dt={date_str}") if date_str else sub
        if any(target.rglob(f"{table}_*.parquet")):
            return str(target / "**" / f"{table}_*.parquet")
    if any(data_dir.glob(f"{table}_*.parquet")):
        return str(data_dir / f"{table}_*.parquet")
    return None


def main() -> None:
    p = argparse.ArgumentParser(description="DuckDB 1 分钟降采样聚合")
    p.add_argument("--data-dir", type=Path, required=True, help="数据根目录")
    p.add_argument("--date", default=None, help="可选：指定 UTC 日期 YYYY-MM-DD")
    p.add_argument("--out-dir", type=Path, default=None, help="降采样产物输出目录，默认 <data-dir>/rollup_1m")
    args = p.parse_args()

    out_dir = args.out_dir or (args.data_dir / "rollup_1m")
    out_dir.mkdir(parents=True, exist_ok=True)
    suffix = f"_{args.date}" if args.date else ""

    con = duckdb.connect()
    con.execute("SET memory_limit='512MB';")
    con.execute("SET threads=2;")

    book_glob = _glob_for(args.data_dir, "book", args.date)
    if book_glob:
        feat_out = out_dir / f"features_1m{suffix}.parquet"
        con.execute(f"""
            COPY (
                SELECT
                    (local_ts_ns // 60_000_000_000) * 60 AS ts_1m_s,
                    exch,
                    symbol,
                    COUNT(*) AS book_ticks,
                    MEDIAN((ask1_p - bid1_p) / ((ask1_p + bid1_p) * 0.5) * 10000.0) AS spread_bps_p50,
                    QUANTILE_CONT((ask1_p - bid1_p) / ((ask1_p + bid1_p) * 0.5) * 10000.0, 0.90) AS spread_bps_p90,
                    MEDIAN(
                        COALESCE(bid1_p * bid1_q, 0) + COALESCE(bid2_p * bid2_q, 0) +
                        COALESCE(bid3_p * bid3_q, 0) + COALESCE(bid4_p * bid4_q, 0) + COALESCE(bid5_p * bid5_q, 0)
                    ) AS bid_depth5_usd_p50,
                    MEDIAN(
                        COALESCE(ask1_p * ask1_q, 0) + COALESCE(ask2_p * ask2_q, 0) +
                        COALESCE(ask3_p * ask3_q, 0) + COALESCE(ask4_p * ask4_q, 0) + COALESCE(ask5_p * ask5_q, 0)
                    ) AS ask_depth5_usd_p50,
                    LAST((bid1_p + ask1_p) * 0.5 ORDER BY local_ts_ns) AS mid_px_last
                FROM read_parquet('{book_glob}')
                WHERE ask1_p > bid1_p AND bid1_p > 0
                GROUP BY 1, 2, 3
            ) TO '{feat_out}' (FORMAT PARQUET, COMPRESSION ZSTD);
        """)
        print(f"[OK] 生成盘口 1m 特征表: {feat_out}")

    stats_glob = _glob_for(args.data_dir, "stats", args.date)
    if stats_glob:
        fund_out = out_dir / f"funding_1m{suffix}.parquet"
        con.execute(f"""
            COPY (
                SELECT
                    (local_ts_ns // 60_000_000_000) * 60 AS ts_1m_s,
                    exch,
                    symbol,
                    AVG(mark_px) AS mark_px,
                    AVG(index_px) AS index_px,
                    -- 统一换算为每小时小数费率（Lighter 除 100，Binance 8h 除 8）
                    AVG(
                        CASE
                            WHEN exch = 'lighter' THEN current_funding_rate / 100.0
                            WHEN exch = 'binance_usdm' THEN current_funding_rate / 8.0
                            ELSE current_funding_rate
                        END
                    ) AS rate_1h_dec,
                    AVG(
                        CASE
                            WHEN exch = 'lighter' THEN current_funding_rate / 100.0
                            WHEN exch = 'binance_usdm' THEN current_funding_rate / 8.0
                            ELSE current_funding_rate
                        END
                    ) * 24.0 * 365.0 * 100.0 AS apr_pct
                FROM read_parquet('{stats_glob}')
                WHERE current_funding_rate IS NOT NULL
                GROUP BY 1, 2, 3
            ) TO '{fund_out}' (FORMAT PARQUET, COMPRESSION ZSTD);
        """)
        print(f"[OK] 生成资金费 1m 汇总表: {fund_out}")


if __name__ == "__main__":
    main()