"""使用 DuckDB 磁盘直查，将高频 book/stats 降采样为 1 分钟特征表（DuckDB 内存配置 512MB）。"""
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

    for table, name in (("book", "features"), ("stats", "funding")):
        pattern = _glob_for(args.data_dir, table, args.date)
        if pattern:
            path = out_dir / f"{name}_1m{suffix}.parquet"
            with duckdb.connect() as con:
                aggregate(con, table, pattern, path)
            print(f"[OK] {path}")


def aggregate(con, table: str, sources: str | list[str], path: Path) -> None:
    con.execute("SET memory_limit='512MB'")
    con.execute("SET threads=2")
    con.execute("SET max_temp_directory_size='2GB'")
    output = str(path).replace("'", "''")
    if table == "book":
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
                FROM read_parquet($sources)
                WHERE ask1_p > bid1_p AND bid1_p > 0
                GROUP BY 1, 2, 3
            ) TO '{output}' (FORMAT PARQUET, COMPRESSION ZSTD);
        """, {"sources": sources})
    else:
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
                FROM read_parquet($sources)
                GROUP BY 1, 2, 3
            ) TO '{output}' (FORMAT PARQUET, COMPRESSION ZSTD);
        """, {"sources": sources})


if __name__ == "__main__":
    main()
