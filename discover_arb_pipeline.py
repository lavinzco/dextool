#!/usr/bin/env python3
"""
Dextool 13-Day Multi-Venue Arbitrage Discovery Pipeline (Read-Only, Low-Memory)
Exact Schema:
  book_*.parquet  : exch, symbol, local_ts_ns, exch_ts_ns, last_updated_at_ns, bid1..5_p/q, ask1..5_p/q
  stats_*.parquet : exch, symbol, local_ts_ns, exch_ts_ns, mark_px, index_px,
                    current_funding_rate, funding_rate, funding_timestamp_ns, open_interest

Outputs:
  Stage 0 -> stage0_book_profile.csv, stage0_funding_audit.csv
  Stage b -> path_b_funding_carry_13d.csv
  Stage c -> path_c_leadlag_summary.csv
  Stage a -> path_a_maker_taker_summary.csv
"""
from __future__ import annotations

import argparse
from pathlib import Path
import time
import duckdb
import numpy as np
import pandas as pd

from recorder.scoring import is_valid_price_aligned_pair


NORM_SYM_SQL = (
    "regexp_replace("
    "regexp_replace("
    "regexp_replace(upper(trim(symbol)), '^.*:', ''), "
    "'([-_/]USD\\.P|[-_/]USD[-_/]PERP|[-_/]USDT[-_/]PERP|[-_/]PERP|[-_/]USDC|[-_/]USDT|[-_/]USD)$', ''), "
    "'\\.P$', '')"
)

TOP5_BID_USD_SQL = (
    "coalesce(bid1_p * bid1_q, 0) + coalesce(bid2_p * bid2_q, 0) + "
    "coalesce(bid3_p * bid3_q, 0) + coalesce(bid4_p * bid4_q, 0) + "
    "coalesce(bid5_p * bid5_q, 0)"
)

TOP5_ASK_USD_SQL = (
    "coalesce(ask1_p * ask1_q, 0) + coalesce(ask2_p * ask2_q, 0) + "
    "coalesce(ask3_p * ask3_q, 0) + coalesce(ask4_p * ask4_q, 0) + "
    "coalesce(ask5_p * ask5_q, 0)"
)


def resolve_glob(data_dir: Path, prefix: str) -> str:
    sub = data_dir / prefix
    if sub.exists() and any(sub.rglob(f"{prefix}_*.parquet")):
        return str(sub / "**" / f"{prefix}_*.parquet")
    if any(data_dir.glob(f"{prefix}_*.parquet")):
        return str(data_dir / f"{prefix}_*.parquet")
    raise FileNotFoundError(f"No {prefix}_*.parquet found under {data_dir}")


def connect_duckdb(memory_limit: str, threads: int) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{memory_limit}';")
    con.execute(f"SET threads={threads};")
    return con


def run_stage0(con: duckdb.DuckDBPyConnection, book_glob: str, stats_glob: str, out_dir: Path) -> None:
    t0 = time.time()
    book_out = out_dir / "stage0_book_profile.csv"
    fund_out = out_dir / "stage0_funding_audit.csv"

    print(f"[Stage 0] Scanning book profile (streaming approx_quantile) -> {book_out} ...", flush=True)
    con.execute(f"""
        COPY (
            WITH agg AS (
                SELECT
                    {NORM_SYM_SQL} AS norm_sym,
                    exch,
                    any_value(symbol) AS raw_sym,
                    count(*) AS rows,
                    count(DISTINCT (local_ts_ns // 60000000000)) AS active_mins,
                    approx_quantile((bid1_p + ask1_p) * 0.5, 0.5) AS mid_p50,
                    approx_quantile((ask1_p - bid1_p) / ((bid1_p + ask1_p) * 0.5) * 10000.0, 0.5) AS spread_p50_bps,
                    approx_quantile((ask1_p - bid1_p) / ((bid1_p + ask1_p) * 0.5) * 10000.0, 0.95) AS spread_p95_bps,
                    approx_quantile(least(bid1_p * bid1_q, ask1_p * ask1_q), 0.5) AS top1_min_usd_p50,
                    approx_quantile(least({TOP5_BID_USD_SQL}, {TOP5_ASK_USD_SQL}), 0.5) AS top5_min_usd_p50,
                    approx_quantile(
                        CASE WHEN exch_ts_ns > 0 AND local_ts_ns >= exch_ts_ns
                             THEN (local_ts_ns - exch_ts_ns) / 1e6 END,
                        0.5
                    ) AS net_lat_p50_ms
                FROM read_parquet('{book_glob}', union_by_name=true)
                WHERE bid1_p > 0 AND ask1_p > bid1_p
                GROUP BY 1, 2
            ),
            sym_ref AS (
                SELECT
                    norm_sym,
                    count(DISTINCT exch) AS n_venues,
                    median(mid_p50) AS global_mid_p50
                FROM agg
                GROUP BY 1
            )
            SELECT
                a.norm_sym,
                a.exch,
                a.raw_sym,
                r.n_venues,
                a.rows,
                round(a.active_mins / 60.0, 2) AS active_hrs,
                round(a.rows / nullif(a.active_mins * 60.0, 0), 3) AS ticks_per_sec,
                round(a.active_mins * 60000.0 / nullif(a.rows, 0), 1) AS est_gap_ms,
                round(a.mid_p50, 6) AS mid_p50,
                round(abs(a.mid_p50 / nullif(r.global_mid_p50, 0) - 1.0) * 100.0, 3) AS px_dev_pct,
                round(a.spread_p50_bps, 2) AS spread_p50_bps,
                round(a.spread_p95_bps, 2) AS spread_p95_bps,
                round(a.top1_min_usd_p50, 1) AS top1_min_usd_p50,
                round(a.top5_min_usd_p50, 1) AS top5_min_usd_p50,
                round(a.net_lat_p50_ms, 1) AS net_lat_p50_ms
            FROM agg a
            JOIN sym_ref r USING (norm_sym)
            WHERE r.n_venues >= 2
            ORDER BY r.n_venues DESC, a.norm_sym, a.spread_p50_bps ASC
        ) TO '{book_out}' (HEADER, DELIMITER ',');
    """)

    print(f"[Stage 0] Auditing stats/funding columns -> {fund_out} ...", flush=True)
    con.execute(f"""
        COPY (
            SELECT
                exch,
                {NORM_SYM_SQL} AS norm_sym,
                any_value(symbol) AS raw_sym,
                count(*) AS total_rows,
                count(current_funding_rate) AS curr_fr_valid,
                round(count(current_funding_rate) * 100.0 / count(*), 2) AS curr_fr_pct,
                round(approx_quantile(current_funding_rate, 0.5), 8) AS curr_fr_p50,
                round(min(current_funding_rate), 8) AS curr_fr_min,
                round(max(current_funding_rate), 8) AS curr_fr_max,
                count(funding_rate) AS fr_valid,
                round(count(funding_rate) * 100.0 / count(*), 2) AS fr_pct,
                round(approx_quantile(funding_rate, 0.5), 8) AS fr_p50,
                count(funding_timestamp_ns) AS fts_valid,
                round(approx_quantile(open_interest, 0.5), 1) AS oi_p50,
                round(approx_quantile(
                    CASE WHEN mark_px > 0 AND index_px > 0
                         THEN (mark_px / index_px - 1.0) * 10000.0 END,
                    0.5
                ), 2) AS mark_idx_basis_p50_bps
            FROM read_parquet('{stats_glob}', union_by_name=true)
            GROUP BY 1, 2
            ORDER BY exch, total_rows DESC
        ) TO '{fund_out}' (HEADER, DELIMITER ',');
    """)
    print(f"[Stage 0] Done in {time.time() - t0:.1f}s", flush=True)


def run_stage_b(
    con: duckdb.DuckDBPyConnection,
    stats_glob: str,
    out_dir: Path,
    include_txflow_div100: bool = False,
) -> None:
    t0 = time.time()
    profile_csv = out_dir / "stage0_book_profile.csv"
    out_csv = out_dir / "path_b_funding_carry_13d.csv"
    if not profile_csv.exists():
        raise FileNotFoundError(f"Run --stage 0 first; missing {profile_csv}")

    txflow_filter = "" if include_txflow_div100 else "AND exch != 'txflow'"
    txflow_case = "WHEN exch = 'txflow' THEN raw_fr / 100.0" if include_txflow_div100 else ""

    print(f"[Stage B] Computing session-split funding carry (rolling P25/Med + flip penalty + BBO 1% guard) -> {out_csv} ...", flush=True)
    con.execute(f"""
        COPY (
            WITH raw_stats AS (
                SELECT
                    date_trunc('hour', to_timestamp(local_ts_ns / 1e9)) AS hr_utc,
                    {NORM_SYM_SQL} AS norm_sym,
                    exch,
                    coalesce(current_funding_rate, funding_rate) AS raw_fr,
                    open_interest
                FROM read_parquet('{stats_glob}', union_by_name=true)
                WHERE coalesce(current_funding_rate, funding_rate) IS NOT NULL
                  {txflow_filter}
            ),
            hourly AS (
                SELECT
                    hr_utc,
                    norm_sym,
                    exch,
                    avg(
                        CASE
                            WHEN exch = 'lighter' THEN raw_fr / 100.0
                            WHEN exch = 'binance_usdm' THEN raw_fr / 8.0
                            {txflow_case}
                            ELSE raw_fr
                        END
                    ) AS rate_1h,
                    avg(open_interest) AS oi
                FROM raw_stats
                GROUP BY 1, 2, 3
            ),
            tagged AS (
                SELECT
                    *,
                    -- 2026-11-28 至 2026-12-13 为美东冬令时 (UTC-5)
                    CASE
                        WHEN extract(isodow FROM (hr_utc - INTERVAL 5 HOUR)) IN (6, 7) THEN 'WEEKEND'
                        WHEN extract(hour FROM (hr_utc - INTERVAL 5 HOUR)) BETWEEN 9 AND 15 THEN 'US_RTH'
                        ELSE 'US_EXT'
                    END AS session
                FROM hourly
            ),
            pairs AS (
                SELECT
                    a.hr_utc,
                    a.session,
                    a.norm_sym,
                    a.exch AS short_exch,
                    b.exch AS long_exch,
                    (a.rate_1h - b.rate_1h) AS net_rate
                FROM tagged a
                JOIN tagged b
                  ON a.hr_utc = b.hr_utc
                 AND a.norm_sym = b.norm_sym
                 AND a.exch != b.exch
            ),
            pairs_seq AS (
                SELECT
                    *,
                    row_number() OVER (PARTITION BY norm_sym, short_exch, long_exch ORDER BY hr_utc DESC) AS rn_desc,
                    lag(net_rate) OVER (PARTITION BY norm_sym, short_exch, long_exch ORDER BY hr_utc ASC) AS prev_net_rate
                FROM pairs
            ),
            book_cost AS (
                SELECT norm_sym, exch, mid_p50, spread_p50_bps, top1_min_usd_p50, top5_min_usd_p50, px_dev_pct
                FROM read_csv_auto('{profile_csv}')
                WHERE mid_p50 > 0
            ),
            agg_pairs AS (
                SELECT
                    p.norm_sym,
                    p.short_exch,
                    p.long_exch,
                    count(*) AS overlap_hrs,
                    avg(p.net_rate) * 24 * 365 * 100 AS all_apr_pct,
                    median(p.net_rate) * 24 * 365 * 100 AS med_apr_pct,
                    quantile_cont(p.net_rate, 0.25) FILTER (WHERE p.rn_desc <= 6) * 24 * 365 * 100 AS roll_6h_p25_apr_pct,
                    quantile_cont(p.net_rate, 0.25) FILTER (WHERE p.rn_desc <= 12) * 24 * 365 * 100 AS roll_12h_p25_apr_pct,
                    median(p.net_rate) FILTER (WHERE p.rn_desc <= 12) * 24 * 365 * 100 AS roll_12h_med_apr_pct,
                    sum(CASE WHEN p.rn_desc <= 12 AND p.prev_net_rate IS NOT NULL AND (p.net_rate * p.prev_net_rate) < 0 THEN 1 ELSE 0 END) AS flip_count_12h,
                    sum(CASE WHEN p.prev_net_rate IS NOT NULL AND (p.net_rate * p.prev_net_rate) < 0 THEN 1 ELSE 0 END) AS flip_count_all,
                    avg(p.net_rate) FILTER (WHERE p.session = 'US_RTH') * 24 * 365 * 100 AS rth_apr_pct,
                    avg(p.net_rate) FILTER (WHERE p.session = 'US_EXT') * 24 * 365 * 100 AS ext_apr_pct,
                    avg(p.net_rate) FILTER (WHERE p.session = 'WEEKEND') * 24 * 365 * 100 AS wkd_apr_pct,
                    avg(CASE WHEN p.net_rate > 0 THEN 1.0 ELSE 0.0 END) * 100 AS pos_hr_pct,
                    quantile_cont(p.net_rate, 0.10) * 24 * 365 * 100 AS p10_apr_pct,
                    sum(p.net_rate) * 10000.0 AS cum_bps,
                    -- 严禁用 mark-index 替代基差：直接取双边实时盘口 bid1/ask1 汇总出的 mid_p50 与 spread_p50_bps
                    (bs.mid_p50 / bl.mid_p50 - 1.0) * 10000.0 AS bbo_mid_diff_bps,
                    (bs.spread_p50_bps + bl.spread_p50_bps) AS rt_spread_bps,
                    least(bs.top5_min_usd_p50, bl.top5_min_usd_p50) AS bottleneck_top5_usd,
                    (bs.spread_p50_bps + bl.spread_p50_bps + 10.0) / nullif(avg(p.net_rate) * 10000.0, 0) AS est_payback_hrs
                FROM pairs_seq p
                JOIN book_cost bs ON p.norm_sym = bs.norm_sym AND p.short_exch = bs.exch
                JOIN book_cost bl ON p.norm_sym = bl.norm_sym AND p.long_exch = bl.exch
                -- 硬性跨币种/合约乘数护栏：双边 BBO mid 偏离必须 < 1%（拦截 qfex KRW/CNH 亚洲股永续）
                WHERE abs(bs.mid_p50 / bl.mid_p50 - 1.0) < 0.01
                  AND abs(bl.mid_p50 / bs.mid_p50 - 1.0) < 0.01
                GROUP BY 1, 2, 3, bs.mid_p50, bl.mid_p50, bs.spread_p50_bps, bl.spread_p50_bps, bs.top5_min_usd_p50, bl.top5_min_usd_p50
                HAVING count(*) >= 12
                   AND quantile_cont(p.net_rate, 0.25) FILTER (WHERE p.rn_desc <= 12) * 24 * 365 * 100 >= 10.0
            ),
            scored AS (
                SELECT
                    *,
                    (0.6 * roll_12h_p25_apr_pct + 0.4 * roll_12h_med_apr_pct)
                    * (CASE
                        WHEN flip_count_12h = 0 THEN 1.0
                        WHEN flip_count_12h <= 2 THEN 0.85
                        ELSE greatest(0.1, 1.0 - 0.25 * flip_count_12h)
                       END)
                    * (CASE WHEN rt_spread_bps < 8.0 THEN 1.0 ELSE 8.0 / rt_spread_bps END) AS carry_score
                FROM agg_pairs
            )
            SELECT
                norm_sym,
                short_exch,
                long_exch,
                overlap_hrs,
                round(carry_score, 2) AS carry_score,
                round(roll_6h_p25_apr_pct, 2) AS roll_6h_p25_apr_pct,
                round(roll_12h_p25_apr_pct, 2) AS roll_12h_p25_apr_pct,
                round(roll_12h_med_apr_pct, 2) AS roll_12h_med_apr_pct,
                flip_count_12h,
                flip_count_all,
                round(all_apr_pct, 2) AS all_apr_pct,
                round(med_apr_pct, 2) AS med_apr_pct,
                round(rth_apr_pct, 2) AS rth_apr_pct,
                round(ext_apr_pct, 2) AS ext_apr_pct,
                round(wkd_apr_pct, 2) AS wkd_apr_pct,
                round(pos_hr_pct, 1) AS pos_hr_pct,
                round(p10_apr_pct, 2) AS p10_apr_pct,
                round(cum_bps, 1) AS cum_bps,
                round(bbo_mid_diff_bps, 2) AS bbo_mid_diff_bps,
                round(rt_spread_bps, 2) AS rt_spread_bps,
                round(bottleneck_top5_usd, 0) AS bottleneck_top5_usd,
                round(est_payback_hrs, 1) AS est_payback_hrs
            FROM scored
            ORDER BY carry_score DESC
            LIMIT 100
        ) TO '{out_csv}' (HEADER, DELIMITER ',');
    """)
    print(f"[Stage B] Done in {time.time() - t0:.1f}s", flush=True)


def compute_vwap_slip_bps(prices: np.ndarray, qtys: np.ndarray, clip_usd: float, side: int) -> np.ndarray:
    """
    向量化计算 5 档吃单 VWAP 相对 BBO 一档的滑点 (bps)。
    side: +1 买入吃 Ask, -1 卖出吃 Bid；前 5 档总深度不足 clip_usd 时返回 NaN。
    """
    n = prices.shape[0]
    p0 = prices[:, 0]
    rem = np.full(n, clip_usd, dtype=np.float64)
    spent_usd = np.zeros(n, dtype=np.float64)
    got_qty = np.zeros(n, dtype=np.float64)

    for lvl in range(5):
        p = np.nan_to_num(prices[:, lvl], nan=0.0)
        q = np.nan_to_num(qtys[:, lvl], nan=0.0)
        lvl_usd = np.where((p > 0) & (q > 0), p * q, 0.0)
        take_usd = np.minimum(rem, lvl_usd)
        take_qty = np.where(p > 0, take_usd / np.where(p > 0, p, 1.0), 0.0)
        spent_usd += take_usd
        got_qty += take_qty
        rem -= take_usd

    vwap = np.where((rem <= 1e-6) & (got_qty > 0), spent_usd / np.where(got_qty > 0, got_qty, 1.0), np.nan)
    return side * (vwap - p0) / p0 * 10000.0


def load_symbol_book(con: duckdb.DuckDBPyConnection, book_glob: str, norm_sym: str) -> pd.DataFrame:
    return con.execute(
        f"""
        SELECT
            exch,
            local_ts_ns::BIGINT AS ts,
            bid1_p, bid1_q, ask1_p, ask1_q,
            bid2_p, bid2_q, ask2_p, ask2_q,
            bid3_p, bid3_q, ask3_p, ask3_q,
            bid4_p, bid4_q, ask4_p, ask4_q,
            bid5_p, bid5_q, ask5_p, ask5_q
        FROM read_parquet('{book_glob}', union_by_name=true)
        WHERE {NORM_SYM_SQL} = ?
          AND bid1_p > 0 AND ask1_p > bid1_p
        ORDER BY local_ts_ns
        """,
        [norm_sym],
    ).df()


def run_stage_c(
    con: duckdb.DuckDBPyConnection,
    book_glob: str,
    out_dir: Path,
    max_syms: int = 35,
    jump_bps: float = 5.0,
    clip_usd: float = 2000.0,
) -> None:
    t0 = time.time()
    profile_csv = out_dir / "stage0_book_profile.csv"
    out_csv = out_dir / "path_c_leadlag_summary.csv"
    if not profile_csv.exists():
        raise FileNotFoundError(f"Run --stage 0 first; missing {profile_csv}")

    prof = pd.read_csv(profile_csv)
    prof = prof[(prof["px_dev_pct"] < 1.0) & (prof["top5_min_usd_p50"] >= 2000) & (prof["rows"] >= 20000)]

    sym_rank = (
        prof.groupby("norm_sym")
        .agg(n_venues=("exch", "nunique"), total_rows=("rows", "sum"))
        .query("n_venues >= 2")
        .sort_values(["n_venues", "total_rows"], ascending=False)
        .head(max_syms)
        .index.tolist()
    )

    print(f"[Stage C] Scanning Lead-Lag across {len(sym_rank)} top active symbols ...", flush=True)
    rows_out = []
    cooldown_ns = 5_000_000_000

    for idx_s, sym in enumerate(sym_rank, 1):
        venues = set(prof.loc[prof["norm_sym"] == sym, "exch"].tolist())
        leaders = ["binance_usdm"] if "binance_usdm" in venues else [c for c in ("bulk", "lighter", "arcus") if c in venues][:2]
        if not leaders:
            continue

        df = load_symbol_book(con, book_glob, sym)
        if df.empty:
            continue

        grouped = {}
        for ex, g in df.groupby("exch", sort=False):
            if len(g) < 3000:
                continue
            ts = g["ts"].to_numpy(dtype=np.int64)
            bid1 = g["bid1_p"].to_numpy(dtype=np.float64)
            ask1 = g["ask1_p"].to_numpy(dtype=np.float64)
            mid = 0.5 * (bid1 + ask1)
            bid_p = g[[f"bid{k}_p" for k in range(1, 6)]].to_numpy(dtype=np.float64)
            bid_q = g[[f"bid{k}_q" for k in range(1, 6)]].to_numpy(dtype=np.float64)
            ask_p = g[[f"ask{k}_p" for k in range(1, 6)]].to_numpy(dtype=np.float64)
            ask_q = g[[f"ask{k}_q" for k in range(1, 6)]].to_numpy(dtype=np.float64)
            grouped[ex] = (ts, bid1, ask1, mid, bid_p, bid_q, ask_p, ask_q)

        for leader_ex in leaders:
            if leader_ex not in grouped:
                continue
            l_ts, _, _, l_mid, _, _, _, _ = grouped[leader_ex]

            i_prev = np.searchsorted(l_ts, l_ts - 500_000_000, side="right") - 1
            valid = i_prev >= 0
            ret = np.zeros(len(l_ts), dtype=np.float64)
            ret[valid] = (l_mid[valid] / l_mid[i_prev[valid]] - 1.0) * 10000.0

            raw_idx = np.flatnonzero(np.abs(ret) >= jump_bps)
            ev_list = []
            last_t = -1
            for i in raw_idx:
                if l_ts[i] - last_t >= cooldown_ns:
                    ev_list.append((l_ts[i], 1.0 if ret[i] > 0 else -1.0, l_mid[i]))
                    last_t = l_ts[i]
            if len(ev_list) < 20:
                continue

            ev_ts = np.array([e[0] for e in ev_list], dtype=np.int64)
            ev_dir = np.array([e[1] for e in ev_list], dtype=np.float64)
            ev_lmid = np.array([e[2] for e in ev_list], dtype=np.float64)

            for f_ex, (f_ts, f_bid, f_ask, f_mid, f_bp, f_bq, f_ap, f_aq) in grouped.items():
                if f_ex == leader_ex:
                    continue

                # 严格因果预事件基差：取 t0-10s / t0-5s / t0-1s 三点中位数，杜绝未来函数
                i_f0 = np.searchsorted(f_ts, ev_ts, side="right") - 1
                basis_samples = []
                ok = (i_f0 >= 0) & ((ev_ts - f_ts[np.maximum(i_f0, 0)]) <= 5_000_000_000)
                for lag_s in (10, 5, 1):
                    t_ref = ev_ts - lag_s * 1_000_000_000
                    il = np.searchsorted(l_ts, t_ref, side="right") - 1
                    ifi = np.searchsorted(f_ts, t_ref, side="right") - 1
                    ok &= (il >= 0) & (ifi >= 0)
                    b_s = np.where(
                        (il >= 0) & (ifi >= 0),
                        (l_mid[np.maximum(il, 0)] / f_mid[np.maximum(ifi, 0)] - 1.0) * 10000.0,
                        np.nan,
                    )
                    basis_samples.append(b_s)

                if ok.sum() < 20:
                    continue

                basis_pre = np.median(np.vstack(basis_samples), axis=0)[ok]
                d = ev_dir[ok]
                f_idx0 = i_f0[ok]
                f_exec0 = np.where(d > 0, f_ask[f_idx0], f_bid[f_idx0])
                fair_f0 = ev_lmid[ok] / (1.0 + basis_pre / 10000.0)
                dm_edge0 = d * (fair_f0 - f_exec0) / f_exec0 * 10000.0

                sig = dm_edge0 >= 3.0
                if sig.sum() < 10:
                    continue

                s_ts = ev_ts[ok][sig]
                s_d = d[sig]
                s_fidx0 = f_idx0[sig]
                s_exec0 = f_exec0[sig]
                s_fair0 = fair_f0[sig]
                s_age_ms = (s_ts - f_ts[s_fidx0]) / 1e6

                buy_mask = s_d > 0
                vwap_slip = np.full(len(s_ts), np.nan)
                if buy_mask.any():
                    vwap_slip[buy_mask] = compute_vwap_slip_bps(f_ap[s_fidx0[buy_mask]], f_aq[s_fidx0[buy_mask]], clip_usd, +1)
                if (~buy_mask).any():
                    vwap_slip[~buy_mask] = compute_vwap_slip_bps(f_bp[s_fidx0[~buy_mask]], f_bq[s_fidx0[~buy_mask]], clip_usd, -1)

                # 陈旧报价存活时长（观察窗 10s）
                cleared_ms = np.full(len(s_ts), 10000.0)
                for k in range(len(s_ts)):
                    start_i = s_fidx0[k] + 1
                    end_i = np.searchsorted(f_ts, s_ts[k] + 10_000_000_000, side="right")
                    if start_i < end_i:
                        if s_d[k] > 0:
                            moved = np.flatnonzero(f_ask[start_i:end_i] > s_exec0[k] * 1.00005)
                        else:
                            moved = np.flatnonzero(f_bid[start_i:end_i] < s_exec0[k] * 0.99995)
                        if len(moved) > 0:
                            cleared_ms[k] = (f_ts[start_i + moved[0]] - s_ts[k]) / 1e6

                rec = {
                    "symbol": sym,
                    "leader": leader_ex,
                    "follower": f_ex,
                    "n_jumps": int(len(ev_list)),
                    "n_sig_3bp": int(sig.sum()),
                    "f_age_p50_ms": round(float(np.median(s_age_ms)), 1),
                    "stale_cleared_p50_ms": round(float(np.median(cleared_ms)), 1),
                    "dm_edge_t0_p50": round(float(np.median(dm_edge0[sig])), 2),
                    "vwap_slip_2k_p50": round(float(np.nanmedian(vwap_slip)), 2) if np.isfinite(vwap_slip).any() else np.nan,
                    "depth_covers_2k_pct": round(float(np.isfinite(vwap_slip).mean() * 100.0), 1),
                }

                for h_ms in (150, 300, 450):
                    ih = np.searchsorted(f_ts, s_ts + h_ms * 1_000_000, side="right") - 1
                    f_eh = np.where(s_d > 0, f_ask[ih], f_bid[ih])
                    hit = np.where(s_d > 0, f_eh <= s_exec0 * 1.00005, f_eh >= s_exec0 * 0.99995)
                    eh = s_d * (s_fair0 - f_eh) / f_eh * 10000.0
                    rec[f"hit_{h_ms}ms_pct"] = round(float(hit.mean() * 100.0), 1)
                    rec[f"edge_{h_ms}ms_p50"] = round(float(np.median(eh)), 2)

                for h_s in (10, 30):
                    ih = np.searchsorted(f_ts, s_ts + h_s * 1_000_000_000, side="right") - 1
                    mtm = s_d * (f_mid[ih] - s_exec0) / s_exec0 * 10000.0
                    rec[f"mtm_{h_s}s_p50"] = round(float(np.median(mtm)), 2)

                rows_out.append(rec)

        if idx_s % 5 == 0 or idx_s == len(sym_rank):
            print(f"  [Stage C] {idx_s}/{len(sym_rank)} symbols ({time.time() - t0:.1f}s)", flush=True)

    out_df = pd.DataFrame(rows_out)
    if not out_df.empty:
        out_df = out_df.sort_values(["edge_300ms_p50", "mtm_30s_p50"], ascending=False)
    out_df.to_csv(out_csv, index=False)
    print(f"[Stage C] Saved {len(out_df)} pairs to {out_csv} in {time.time() - t0:.1f}s", flush=True)


def run_stage_a(
    con: duckdb.DuckDBPyConnection,
    book_glob: str,
    out_dir: Path,
    max_syms: int = 35,
) -> None:
    t0 = time.time()
    profile_csv = out_dir / "stage0_book_profile.csv"
    out_csv = out_dir / "path_a_maker_taker_summary.csv"
    if not profile_csv.exists():
        raise FileNotFoundError(f"Run --stage 0 first; missing {profile_csv}")

    prof = pd.read_csv(profile_csv)
    prof = prof[
        (prof["px_dev_pct"] < 1.0)
        & (prof["est_gap_ms"] <= 2500.0)
        & (prof["top5_min_usd_p50"] >= 3000.0)
        & (prof["rows"] >= 20000)
    ]

    cand_pairs = []
    for sym, g in prof.groupby("norm_sym"):
        if len(g) < 2:
            continue
        g_sorted = g.sort_values("spread_p50_bps")
        hedge_cands = g_sorted.head(2)
        for _, h_row in hedge_cands.iterrows():
            for _, m_row in g_sorted.iterrows():
                if m_row["exch"] == h_row["exch"]:
                    continue
                if not is_valid_price_aligned_pair(m_row["mid_p50"], h_row["mid_p50"]):
                    continue
                if m_row["spread_p50_bps"] - h_row["spread_p50_bps"] >= 1.5:
                    cand_pairs.append((sym, m_row["exch"], h_row["exch"], m_row["spread_p50_bps"], h_row["spread_p50_bps"]))

    cand_df = pd.DataFrame(cand_pairs, columns=["norm_sym", "maker_exch", "hedge_exch", "m_spd", "h_spd"])
    if cand_df.empty:
        print("[Stage A] No candidate Maker+Taker pairs met Stage 0 filters.")
        cand_df.to_csv(out_csv, index=False)
        return

    top_syms = cand_df.groupby("norm_sym")["m_spd"].max().sort_values(ascending=False).head(max_syms).index.tolist()
    cand_df = cand_df[cand_df["norm_sym"].isin(top_syms)]
    print(f"[Stage A] Screening {len(cand_df)} pairs across {len(top_syms)} symbols ...", flush=True)

    rows_out = []
    for idx_s, sym in enumerate(top_syms, 1):
        df = con.execute(
            f"""
            SELECT exch, local_ts_ns::BIGINT AS ts, bid1_p, ask1_p
            FROM read_parquet('{book_glob}', union_by_name=true)
            WHERE {NORM_SYM_SQL} = ?
              AND bid1_p > 0 AND ask1_p > bid1_p
            ORDER BY local_ts_ns
            """,
            [sym],
        ).df()

        grouped = {}
        for ex, g in df.groupby("exch", sort=False):
            ts = g["ts"].to_numpy(dtype=np.int64)
            bid = g["bid1_p"].to_numpy(dtype=np.float64)
            ask = g["ask1_p"].to_numpy(dtype=np.float64)
            mid = 0.5 * (bid + ask)
            grouped[ex] = (ts, bid, ask, mid)

        for _, crow in cand_df[cand_df["norm_sym"] == sym].iterrows():
            m_ex, h_ex = crow["maker_exch"], crow["hedge_exch"]
            if m_ex not in grouped or h_ex not in grouped:
                continue

            m_ts, m_bid, m_ask, m_mid = grouped[m_ex]
            h_ts, h_bid, h_ask, h_mid = grouped[h_ex]
            if len(m_ts) < 2000 or len(h_ts) < 2000:
                continue

            # 精确统计 BBO 真正变动间隔（过滤重复快照心跳）
            changed = np.ones(len(m_ts), dtype=bool)
            changed[1:] = (m_bid[1:] != m_bid[:-1]) | (m_ask[1:] != m_ask[:-1])
            ch_ts = m_ts[changed]
            if len(ch_ts) < 500:
                continue
            ch_gaps_ms = np.diff(ch_ts) / 1e6
            act_gaps = ch_gaps_ms[ch_gaps_ms < 60000.0]
            if len(act_gaps) < 200:
                continue
            m_gap_p50 = float(np.median(act_gaps))
            m_gap_p95 = float(np.quantile(act_gaps, 0.95))
            frozen_pct = (1.0 - len(ch_ts) / len(m_ts)) * 100.0

            m_ts_c, m_bid_c, m_ask_c, m_mid_c = m_ts[changed], m_bid[changed], m_ask[changed], m_mid[changed]
            ih0 = np.searchsorted(h_ts, m_ts_c, side="right") - 1
            valid = (ih0 >= 0) & ((m_ts_c - h_ts[np.maximum(ih0, 0)]) <= 2_000_000_000)
            if valid.sum() < 500:
                continue

            m_ts_v = m_ts_c[valid]
            m_bid_v, m_ask_v, m_mid_v = m_bid_c[valid], m_ask_c[valid], m_mid_c[valid]
            h_mid_v = h_mid[ih0[valid]]
            basis_bps = (h_mid_v / m_mid_v - 1.0) * 10000.0

            # 严格后视 60s 滚动基差锚（shift(1) 杜绝泄露）
            s_basis = pd.Series(basis_bps, index=pd.to_datetime(m_ts_v, unit="ns"))
            basis_mean_60s = s_basis.rolling("60s", min_periods=5).mean().shift(1).to_numpy()
            basis_std_60s = s_basis.rolling("60s", min_periods=5).std().shift(1).to_numpy()

            m_spd_bps = (m_ask_v - m_bid_v) / m_mid_v * 10000.0
            fair_m = h_mid_v / (1.0 + basis_mean_60s / 10000.0)
            cushion = np.maximum(0.35 * m_spd_bps, 1.5) / 10000.0
            my_bid = fair_m * (1.0 - cushion)
            my_ask = fair_m * (1.0 + cushion)

            fill_buy = np.isfinite(fair_m) & (m_ask_v <= my_bid)
            fill_sell = np.isfinite(fair_m) & (m_bid_v >= my_ask)
            fill_idx = np.flatnonzero(fill_buy | fill_sell)

            dedup_idx = []
            last_ft = -1
            for fi in fill_idx:
                if m_ts_v[fi] - last_ft >= 3_000_000_000:
                    dedup_idx.append(fi)
                    last_ft = m_ts_v[fi]

            active_hrs = max(len(np.unique(m_ts_v // 60_000_000_000)) / 60.0, 1e-3)
            if len(dedup_idx) < 15:
                continue

            f_arr = np.array(dedup_idx, dtype=np.int64)
            f_ts_arr = m_ts_v[f_arr]
            f_dir = np.where(fill_buy[f_arr], 1.0, -1.0)
            f_px = np.where(f_dir > 0, my_bid[f_arr], my_ask[f_arr])

            def hedge_edge_at(delay_ms: int) -> float:
                ih = np.searchsorted(h_ts, f_ts_arr + delay_ms * 1_000_000, side="right") - 1
                h_exec = np.where(f_dir > 0, h_bid[ih], h_ask[ih])
                raw_bps = f_dir * (h_exec - f_px) / f_px * 10000.0 - f_dir * basis_mean_60s[f_arr]
                return round(float(np.median(raw_bps)), 2)

            im10 = np.searchsorted(m_ts, f_ts_arr + 10_000_000_000, side="right") - 1
            mk10 = f_dir * (m_mid[im10] - f_px) / f_px * 10000.0

            rows_out.append({
                "symbol": sym,
                "maker_exch": m_ex,
                "hedge_exch": h_ex,
                "m_spread_p50": round(float(crow["m_spd"]), 2),
                "h_spread_p50": round(float(crow["h_spd"]), 2),
                "m_bbo_gap_p50_ms": round(m_gap_p50, 1),
                "m_bbo_gap_p95_ms": round(m_gap_p95, 1),
                "m_frozen_pct": round(frozen_pct, 1),
                "basis_60s_std_p50": round(float(np.nanmedian(basis_std_60s)), 2),
                "sim_fills": len(dedup_idx),
                "sim_fills_per_hr": round(len(dedup_idx) / active_hrs, 2),
                "edge_t0_p50_bps": hedge_edge_at(0),
                "edge_200ms_p50_bps": hedge_edge_at(200),
                "edge_500ms_p50_bps": hedge_edge_at(500),
                "maker_mk10s_p50_bps": round(float(np.median(mk10)), 2),
            })

        if idx_s % 5 == 0 or idx_s == len(top_syms):
            print(f"  [Stage A] {idx_s}/{len(top_syms)} symbols ({time.time() - t0:.1f}s)", flush=True)

    out_df = pd.DataFrame(rows_out)
    if not out_df.empty:
        out_df = out_df.sort_values("edge_200ms_p50_bps", ascending=False)
    out_df.to_csv(out_csv, index=False)
    print(f"[Stage A] Saved {len(out_df)} pairs to {out_csv} in {time.time() - t0:.1f}s", flush=True)


def main() -> None:
    p = argparse.ArgumentParser(description="Dextool 13-Day Multi-Venue Arbitrage Discovery Pipeline")
    p.add_argument("--data-dir", type=Path, default=Path("/root/dextool/data"))
    p.add_argument("--out-dir", type=Path, default=Path("/root/dextool/analysis_2026-12-11"))
    p.add_argument("--stage", choices=["all", "0", "b", "c", "a"], default="all")
    p.add_argument("--memory-limit", default="4GB", help="DuckDB memory_limit (如 2GB/4GB/8GB)")
    p.add_argument("--threads", type=int, default=4)
    p.add_argument("--max-syms", type=int, default=35, help="Stage C/A 扫描的最活跃重合标的数")
    p.add_argument("--jump-bps", type=float, default=5.0, help="Leader 500ms 跳变阈值 (bps)")
    p.add_argument("--clip-usd", type=float, default=2000.0, help="5 档 VWAP 吃单滑点测算单笔金额 (USD)")
    p.add_argument("--txflow-div100", action="store_true", help="若审计确认 txflow 为百分比，启用 /100 纳入 Stage B")
    args = p.parse_args()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    book_glob = resolve_glob(args.data_dir, "book")
    stats_glob = resolve_glob(args.data_dir, "stats")
    con = connect_duckdb(args.memory_limit, args.threads)

    if args.stage in ("all", "0"):
        run_stage0(con, book_glob, stats_glob, args.out_dir)
    if args.stage in ("all", "b"):
        run_stage_b(con, stats_glob, args.out_dir, include_txflow_div100=args.txflow_div100)
    if args.stage in ("all", "c"):
        run_stage_c(con, book_glob, args.out_dir, max_syms=args.max_syms, jump_bps=args.jump_bps, clip_usd=args.clip_usd)
    if args.stage in ("all", "a"):
        run_stage_a(con, book_glob, args.out_dir, max_syms=args.max_syms)


if __name__ == "__main__":
    main()