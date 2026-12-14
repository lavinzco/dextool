#!/usr/bin/env python3
"""
Dextool Path C (Lead-Lag & Stale Quote Scanner) - Ultra-Low-Memory Streaming Edition

Anti-OOM 设计:
1. 按时间顺序分批单遍扫描 book_*.parquet (~1h/批) + 首尾重叠文件 (+/-90s)，消灭全量单标的加载与 35x 重复扫盘。
2. 热路径零 Pandas：DuckDB .fetchnumpy() 仅输出 7 个紧凑数值列 (~37 B/行)。
3. 5 档 $2,000 VWAP 滑点下沉至 DuckDB SQL 预计算为 float32 (2 列替代 20 列)。
4. 仅用 array('f') 缓存触发信号事件 (全局仅几 MB)，保留 100% 精确全局中位数，每批结束 del + gc.collect()。
5. DuckDB memory_limit=1GB, threads=1, preserve_insertion_order=false, temp_directory 磁盘溢写。
"""
from __future__ import annotations

import argparse
from array import array
from collections import defaultdict
import csv
import gc
from pathlib import Path
import re
try:
    import resource
except ImportError:  # Windows 无 resource 模块
    resource = None  # type: ignore[assignment]
import time
from typing import Any

import duckdb
import numpy as np
import pandas as pd


NORM_SYM_SQL = (
    "regexp_replace("
    "regexp_replace("
    "regexp_replace(upper(trim(symbol)), '^.*:', ''), "
    "'([-_/]USD\\.P|[-_/]USD[-_/]PERP|[-_/]USDT[-_/]PERP|[-_/]PERP|[-_/]USDC|[-_/]USDT|[-_/]USD)$', ''), "
    "'\\.P$', '')"
)


def rss_mb() -> float:
    """进程峰值 RSS (MB, Linux ru_maxrss 单位为 KB; Windows 返回 0.0)."""
    if resource is None:
        return 0.0
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def list_book_files_sorted(data_dir: Path) -> list[Path]:
    """按文件名时间戳升序枚举所有 book_*.parquet."""
    sub = data_dir / "book"
    if sub.exists():
        files = [p for p in sub.rglob("book_*.parquet") if not p.name.startswith(".")]
    else:
        files = [p for p in data_dir.glob("book_*.parquet") if not p.name.startswith(".")]

    if not files:
        raise FileNotFoundError(f"No book_*.parquet found under {data_dir}")

    ts_re = re.compile(r"book_(\d+)\.parquet$")

    def sort_key(p: Path) -> tuple[int, str]:
        m = ts_re.search(p.name)
        return (int(m.group(1)) if m else 0, str(p))

    files.sort(key=sort_key)
    return files


def filter_files_tail_days(files: list[Path], days_tail: float) -> list[Path]:
    """可选：仅截取最近 N 天文件做快速验证 (--days-tail 0 表示全量)."""
    if days_tail <= 0 or not files:
        return files
    ts_re = re.compile(r"book_(\d+)\.parquet$")
    m_last = ts_re.search(files[-1].name)
    if m_last:
        last_ts = int(m_last.group(1))
        if last_ts > 10**16:
            cutoff = last_ts - int(days_tail * 86400 * 1e9)
        elif last_ts > 10**11:
            cutoff = last_ts - int(days_tail * 86400 * 1e3)
        else:
            cutoff = last_ts - int(days_tail * 86400)
        kept = [p for p in files if (m := ts_re.search(p.name)) and int(m.group(1)) >= cutoff]
        return kept if kept else files

    last_mtime = files[-1].stat().st_mtime
    cutoff_s = last_mtime - days_tail * 86400.0
    kept = [p for p in files if p.stat().st_mtime >= cutoff_s]
    return kept if kept else files


def vwap_slip_sql(side: str, clip_usd: float) -> str:
    """
    在 DuckDB SQL 内直接计算精确 5 档吃单 VWAP 滑点 (bps vs level-1)，返回 FLOAT (float32)。
    前 5 档总深度 < clip_usd 时返回 NULL。
    """
    assert side in ("ask", "bid")
    c = f"{float(clip_usd):.6f}"
    sign = "1.0" if side == "ask" else "-1.0"
    p = [f"coalesce({side}{k}_p, 0.0)" for k in range(1, 6)]
    q = [f"coalesce({side}{k}_q, 0.0)" for k in range(1, 6)]
    u = [f"(CASE WHEN {p[k]} > 0 AND {q[k]} > 0 THEN {p[k]} * {q[k]} ELSE 0.0 END)" for k in range(5)]

    c1 = u[0]
    c2 = f"({u[0]} + {u[1]})"
    c3 = f"({u[0]} + {u[1]} + {u[2]})"
    c4 = f"({u[0]} + {u[1]} + {u[2]} + {u[3]})"
    c5 = f"({u[0]} + {u[1]} + {u[2]} + {u[3]} + {u[4]})"

    t1 = f"least({c}, {u[0]})"
    t2 = f"least(greatest({c} - {c1}, 0.0), {u[1]})"
    t3 = f"least(greatest({c} - {c2}, 0.0), {u[2]})"
    t4 = f"least(greatest({c} - {c3}, 0.0), {u[3]})"
    t5 = f"least(greatest({c} - {c4}, 0.0), {u[4]})"

    qty_expr = " + ".join(
        f"(CASE WHEN {p[k]} > 0 THEN {tk} / {p[k]} ELSE 0.0 END)"
        for k, tk in enumerate((t1, t2, t3, t4, t5))
    )
    return (
        f"CAST(CASE WHEN {c5} >= {c} - 1e-6 AND ({qty_expr}) > 0 AND {p[0]} > 0 "
        f"THEN {sign} * (({c} / ({qty_expr})) - {p[0]}) / {p[0]} * 10000.0 "
        f"ELSE NULL END AS FLOAT)"
    )


def select_targets_from_stage0(profile_csv: Path, max_syms: int) -> tuple[list[str], dict[str, list[str]]]:
    if not profile_csv.exists():
        raise FileNotFoundError(f"Missing {profile_csv}. Run Stage 0 first.")

    prof = pd.read_csv(profile_csv)
    prof = prof[
        (prof["px_dev_pct"] < 1.0)
        & (prof["top5_min_usd_p50"] >= 2000.0)
        & (prof["rows"] >= 20000)
    ]

    sym_rank = (
        prof.groupby("norm_sym")
        .agg(n_venues=("exch", "nunique"), total_rows=("rows", "sum"))
        .query("n_venues >= 2")
        .sort_values(["n_venues", "total_rows"], ascending=False)
        .head(max_syms)
        .index.tolist()
    )

    sym_leaders: dict[str, list[str]] = {}
    for sym in sym_rank:
        venues = set(prof.loc[prof["norm_sym"] == sym, "exch"].tolist())
        if "binance_usdm" in venues:
            leaders = ["binance_usdm"]
        else:
            leaders = [c for c in ("bulk", "lighter", "arcus") if c in venues][:2]
        if leaders:
            sym_leaders[sym] = leaders

    return list(sym_leaders.keys()), sym_leaders


class PairAccumulator:
    """C 底层紧凑数组，仅存触发信号事件，占用极小内存且保留精确全局中位数。"""

    __slots__ = (
        "f_age_ms", "cleared_ms", "dm_edge_t0", "vwap_slip",
        "hit_150", "edge_150", "hit_300", "edge_300",
        "hit_450", "edge_450", "mtm_10s", "mtm_30s",
    )

    def __init__(self) -> None:
        self.f_age_ms = array("f")
        self.cleared_ms = array("f")
        self.dm_edge_t0 = array("f")
        self.vwap_slip = array("f")
        self.hit_150 = array("B")
        self.edge_150 = array("f")
        self.hit_300 = array("B")
        self.edge_300 = array("f")
        self.hit_450 = array("B")
        self.edge_450 = array("f")
        self.mtm_10s = array("f")
        self.mtm_30s = array("f")

    def extend_events(
        self,
        f_age_ms: np.ndarray, cleared_ms: np.ndarray, dm_edge_t0: np.ndarray, vwap_slip: np.ndarray,
        hit_150: np.ndarray, edge_150: np.ndarray,
        hit_300: np.ndarray, edge_300: np.ndarray,
        hit_450: np.ndarray, edge_450: np.ndarray,
        mtm_10s: np.ndarray, mtm_30s: np.ndarray,
    ) -> None:
        self.f_age_ms.extend(f_age_ms.astype(np.float32))
        self.cleared_ms.extend(cleared_ms.astype(np.float32))
        self.dm_edge_t0.extend(dm_edge_t0.astype(np.float32))
        self.vwap_slip.extend(vwap_slip.astype(np.float32))
        self.hit_150.extend(hit_150.astype(np.uint8))
        self.edge_150.extend(edge_150.astype(np.float32))
        self.hit_300.extend(hit_300.astype(np.uint8))
        self.edge_300.extend(edge_300.astype(np.float32))
        self.hit_450.extend(hit_450.astype(np.uint8))
        self.edge_450.extend(edge_450.astype(np.float32))
        self.mtm_10s.extend(mtm_10s.astype(np.float32))
        self.mtm_30s.extend(mtm_30s.astype(np.float32))


def process_batch_arrays(
    sym_id: np.ndarray,
    exch_id: np.ndarray,
    ts: np.ndarray,
    bid1: np.ndarray,
    ask1: np.ndarray,
    buy_slip: np.ndarray,
    sell_slip: np.ndarray,
    core_start_ns: int,
    core_end_ns: int,
    id_to_sym: list[str],
    id_to_exch: list[str],
    sym_leaders: dict[str, list[str]],
    jump_bps: float,
    cooldown_ns: int,
    last_ev_ts: dict[tuple[str, str], int],
    jump_counts: dict[tuple[str, str], int],
    acc_map: dict[tuple[str, str, str], PairAccumulator],
) -> int:
    n = len(ts)
    if n == 0:
        return 0

    total_signals = 0
    sym_breaks = np.flatnonzero(sym_id[1:] != sym_id[:-1]) + 1
    s_starts = np.concatenate(([0], sym_breaks))
    s_ends = np.concatenate((sym_breaks, [n]))

    for s_st, s_ed in zip(s_starts, s_ends):
        sym = id_to_sym[int(sym_id[s_st])]
        leaders = sym_leaders.get(sym)
        if not leaders:
            continue

        s_ex = exch_id[s_st:s_ed]
        ex_breaks = np.flatnonzero(s_ex[1:] != s_ex[:-1]) + 1
        e_starts = np.concatenate(([0], ex_breaks))
        e_ends = np.concatenate((ex_breaks, [s_ed - s_st]))

        venue_views = {}
        for e_st, e_ed in zip(e_starts, e_ends):
            a0, a1 = s_st + e_st, s_st + e_ed
            ex_name = id_to_exch[int(exch_id[a0])]
            v_bid = bid1[a0:a1]
            v_ask = ask1[a0:a1]
            venue_views[ex_name] = (
                ts[a0:a1], v_bid, v_ask, 0.5 * (v_bid + v_ask), buy_slip[a0:a1], sell_slip[a0:a1]
            )

        for leader_ex in leaders:
            if leader_ex not in venue_views:
                continue
            l_ts, _, _, l_mid, _, _ = venue_views[leader_ex]
            if len(l_ts) < 10:
                continue

            core_indices = np.flatnonzero((l_ts >= core_start_ns) & (l_ts <= core_end_ns))
            if len(core_indices) == 0:
                continue

            i_prev = np.searchsorted(l_ts, l_ts[core_indices] - 500_000_000, side="right") - 1
            valid = i_prev >= 0
            if not np.any(valid):
                continue

            c_idx = core_indices[valid]
            p_idx = i_prev[valid]
            ret = (l_mid[c_idx] / l_mid[p_idx] - 1.0) * 10000.0
            hit_jump = np.flatnonzero(np.abs(ret) >= jump_bps)
            if len(hit_jump) == 0:
                continue

            ev_ts_list, ev_dir_list, ev_lmid_list = [], [], []
            prev_t = last_ev_ts.get((sym, leader_ex), -1)

            for hj in hit_jump:
                li = c_idx[hj]
                t_now = int(l_ts[li])
                if prev_t < 0 or (t_now - prev_t) >= cooldown_ns:
                    ev_ts_list.append(t_now)
                    ev_dir_list.append(1.0 if ret[hj] > 0.0 else -1.0)
                    ev_lmid_list.append(float(l_mid[li]))
                    prev_t = t_now

            last_ev_ts[(sym, leader_ex)] = prev_t
            if not ev_ts_list:
                continue

            jump_counts[(sym, leader_ex)] += len(ev_ts_list)
            ev_ts = np.asarray(ev_ts_list, dtype=np.int64)
            ev_dir = np.asarray(ev_dir_list, dtype=np.float64)
            ev_lmid = np.asarray(ev_lmid_list, dtype=np.float64)

            for f_ex, (f_ts, f_bid, f_ask, f_mid, f_bslip, f_sslip) in venue_views.items():
                if f_ex == leader_ex or len(f_ts) < 10:
                    continue

                i_f0 = np.searchsorted(f_ts, ev_ts, side="right") - 1
                ok = (i_f0 >= 0) & ((ev_ts - f_ts[np.maximum(i_f0, 0)]) <= 5_000_000_000)

                basis_samples = []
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

                if not np.any(ok):
                    continue

                basis_pre = np.median(np.vstack(basis_samples), axis=0)[ok]
                d = ev_dir[ok]
                f_idx0 = i_f0[ok]
                f_exec0 = np.where(d > 0.0, f_ask[f_idx0], f_bid[f_idx0])
                fair_f0 = ev_lmid[ok] / (1.0 + basis_pre / 10000.0)
                dm_edge0 = d * (fair_f0 - f_exec0) / f_exec0 * 10000.0

                sig = dm_edge0 >= 3.0
                if not np.any(sig):
                    continue

                s_ts = ev_ts[ok][sig]
                s_d = d[sig]
                s_fidx0 = f_idx0[sig]
                s_exec0 = f_exec0[sig]
                s_fair0 = fair_f0[sig]
                s_edge0 = dm_edge0[sig]
                s_age_ms = (s_ts - f_ts[s_fidx0]) / 1e6
                s_vwap = np.where(s_d > 0.0, f_bslip[s_fidx0], f_sslip[s_fidx0])

                cleared_ms = np.full(len(s_ts), 10000.0, dtype=np.float64)
                for k in range(len(s_ts)):
                    start_i = int(s_fidx0[k]) + 1
                    end_i = int(np.searchsorted(f_ts, s_ts[k] + 10_000_000_000, side="right"))
                    if start_i < end_i:
                        if s_d[k] > 0.0:
                            moved = np.flatnonzero(f_ask[start_i:end_i] > s_exec0[k] * 1.00005)
                        else:
                            moved = np.flatnonzero(f_bid[start_i:end_i] < s_exec0[k] * 0.99995)
                        if len(moved) > 0:
                            cleared_ms[k] = (f_ts[start_i + moved[0]] - s_ts[k]) / 1e6

                def horizon_hit_edge(h_ms: int) -> tuple[np.ndarray, np.ndarray]:
                    ih = np.searchsorted(f_ts, s_ts + h_ms * 1_000_000, side="right") - 1
                    f_eh = np.where(s_d > 0.0, f_ask[ih], f_bid[ih])
                    hit = np.where(s_d > 0.0, f_eh <= s_exec0 * 1.00005, f_eh >= s_exec0 * 0.99995)
                    eh = s_d * (s_fair0 - f_eh) / f_eh * 10000.0
                    return hit, eh

                hit150, edge150 = horizon_hit_edge(150)
                hit300, edge300 = horizon_hit_edge(300)
                hit450, edge450 = horizon_hit_edge(450)

                def horizon_mtm(h_s: int) -> np.ndarray:
                    ih = np.searchsorted(f_ts, s_ts + h_s * 1_000_000_000, side="right") - 1
                    return s_d * (f_mid[ih] - s_exec0) / s_exec0 * 10000.0

                mtm10 = horizon_mtm(10)
                mtm30 = horizon_mtm(30)

                acc_map[(sym, leader_ex, f_ex)].extend_events(
                    s_age_ms, cleared_ms, s_edge0, s_vwap,
                    hit150, edge150, hit300, edge300, hit450, edge450,
                    mtm10, mtm30,
                )
                total_signals += len(s_ts)

    return total_signals


def summarize_results(
    acc_map: dict[tuple[str, str, str], PairAccumulator],
    jump_counts: dict[tuple[str, str], int],
    min_signals: int = 10,
) -> list[dict[str, Any]]:
    rows = []
    for (sym, leader_ex, f_ex), acc in acc_map.items():
        n_sig = len(acc.dm_edge_t0)
        if n_sig < min_signals:
            continue

        vwap_arr = np.frombuffer(acc.vwap_slip, dtype=np.float32)
        fin_vwap = np.isfinite(vwap_arr)

        rows.append({
            "symbol": sym,
            "leader": leader_ex,
            "follower": f_ex,
            "n_jumps": int(jump_counts.get((sym, leader_ex), 0)),
            "n_sig_3bp": n_sig,
            "f_age_p50_ms": round(float(np.median(np.frombuffer(acc.f_age_ms, dtype=np.float32))), 1),
            "stale_cleared_p50_ms": round(float(np.median(np.frombuffer(acc.cleared_ms, dtype=np.float32))), 1),
            "dm_edge_t0_p50": round(float(np.median(np.frombuffer(acc.dm_edge_t0, dtype=np.float32))), 2),
            "vwap_slip_2k_p50": round(float(np.nanmedian(vwap_arr[fin_vwap])), 2) if np.any(fin_vwap) else None,
            "depth_covers_2k_pct": round(float(np.mean(fin_vwap) * 100.0), 1),
            "hit_150ms_pct": round(float(np.mean(np.frombuffer(acc.hit_150, dtype=np.uint8)) * 100.0), 1),
            "edge_150ms_p50": round(float(np.median(np.frombuffer(acc.edge_150, dtype=np.float32))), 2),
            "hit_300ms_pct": round(float(np.mean(np.frombuffer(acc.hit_300, dtype=np.uint8)) * 100.0), 1),
            "edge_300ms_p50": round(float(np.median(np.frombuffer(acc.edge_300, dtype=np.float32))), 2),
            "hit_450ms_pct": round(float(np.mean(np.frombuffer(acc.hit_450, dtype=np.uint8)) * 100.0), 1),
            "edge_450ms_p50": round(float(np.median(np.frombuffer(acc.edge_450, dtype=np.float32))), 2),
            "mtm_10s_p50": round(float(np.median(np.frombuffer(acc.mtm_10s, dtype=np.float32))), 2),
            "mtm_30s_p50": round(float(np.median(np.frombuffer(acc.mtm_30s, dtype=np.float32))), 2),
        })

    rows.sort(key=lambda r: (r["edge_300ms_p50"], r["mtm_30s_p50"]), reverse=True)
    return rows


def write_csv(out_csv: Path, rows: list[dict[str, Any]]) -> None:
    fieldnames = [
        "symbol", "leader", "follower", "n_jumps", "n_sig_3bp",
        "f_age_p50_ms", "stale_cleared_p50_ms", "dm_edge_t0_p50",
        "vwap_slip_2k_p50", "depth_covers_2k_pct",
        "hit_150ms_pct", "edge_150ms_p50",
        "hit_300ms_pct", "edge_300ms_p50",
        "hit_450ms_pct", "edge_450ms_p50",
        "mtm_10s_p50", "mtm_30s_p50",
    ]
    tmp = out_csv.with_suffix(".csv.tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    tmp.replace(out_csv)


def main() -> None:
    p = argparse.ArgumentParser(description="Ultra-low-memory streaming Path C Lead-Lag scanner")
    p.add_argument("--data-dir", type=Path, default=Path("/root/dextool/data"))
    p.add_argument("--out-dir", type=Path, default=Path("/root/dextool/analysis_2026-12-11"))
    p.add_argument("--max-syms", type=int, default=35)
    p.add_argument("--files-per-batch", type=int, default=120, help="每批核心文件数 (30s刷盘下约1小时)")
    p.add_argument("--overlap-files", type=int, default=3, help="首尾重叠文件数 (约±90秒，防边界截断)")
    p.add_argument("--days-tail", type=float, default=0.0, help="0=全量13天; 例如设为 2 先测最近2天")
    p.add_argument("--jump-bps", type=float, default=5.0)
    p.add_argument("--clip-usd", type=float, default=2000.0)
    p.add_argument("--memory-limit", default="1GB")
    p.add_argument("--threads", type=int, default=1)
    p.add_argument("--temp-dir", default="/tmp/duckdb_spill_c")
    args = p.parse_args()

    t0 = time.monotonic()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    Path(args.temp_dir).mkdir(parents=True, exist_ok=True)

    profile_csv = args.out_dir / "stage0_book_profile.csv"
    out_csv = args.out_dir / "path_c_leadlag_summary.csv"

    target_syms, sym_leaders = select_targets_from_stage0(profile_csv, args.max_syms)
    if not target_syms:
        raise SystemExit("No eligible target symbols found in stage0_book_profile.csv")

    all_files = list_book_files_sorted(args.data_dir)
    files = filter_files_tail_days(all_files, args.days_tail)

    n_files = len(files)
    n_batches = (n_files + args.files_per_batch - 1) // args.files_per_batch
    print(
        f"[INIT] files={n_files}/{len(all_files)} | batches={n_batches} "
        f"(batch={args.files_per_batch}, overlap={args.overlap_files}) | "
        f"symbols={len(target_syms)} | mem_limit={args.memory_limit} | threads={args.threads}",
        flush=True,
    )

    con = duckdb.connect()
    con.execute(f"SET memory_limit='{args.memory_limit}';")
    con.execute(f"SET threads={args.threads};")
    con.execute("SET preserve_insertion_order=false;")
    con.execute(f"SET temp_directory='{args.temp_dir}';")

    con.execute("CREATE TEMP TABLE target_syms (norm_sym VARCHAR PRIMARY KEY, sym_id SMALLINT);")
    con.executemany("INSERT INTO target_syms VALUES (?, ?)", [(s, i) for i, s in enumerate(target_syms)])

    prof_exchs = sorted(pd.read_csv(profile_csv, usecols=["exch"])["exch"].dropna().unique().tolist())
    con.execute("CREATE TEMP TABLE exch_map (exch VARCHAR PRIMARY KEY, exch_id TINYINT);")
    con.executemany("INSERT INTO exch_map VALUES (?, ?)", [(e, i) for i, e in enumerate(prof_exchs)])

    buy_slip_expr = vwap_slip_sql("ask", args.clip_usd)
    sell_slip_expr = vwap_slip_sql("bid", args.clip_usd)

    acc_map: dict[tuple[str, str, str], PairAccumulator] = defaultdict(PairAccumulator)
    jump_counts: dict[tuple[str, str], int] = defaultdict(int)
    last_ev_ts: dict[tuple[str, str], int] = {}

    prev_core_end_ns = -1
    total_signals = 0

    for b_idx in range(n_batches):
        c_lo = b_idx * args.files_per_batch
        c_hi = min(n_files, c_lo + args.files_per_batch)
        w_lo = max(0, c_lo - args.overlap_files)
        w_hi = min(n_files, c_hi + args.overlap_files)

        core_paths = [str(p) for p in files[c_lo:c_hi]]
        win_paths = [str(p) for p in files[w_lo:w_hi]]

        if b_idx == n_batches - 1:
            core_end_ns = (1 << 62)
        else:
            row_max = con.execute("SELECT max(local_ts_ns)::BIGINT FROM read_parquet(?)", [core_paths[-1]]).fetchone()
            if row_max is None or row_max[0] is None:
                row_max = con.execute("SELECT max(local_ts_ns)::BIGINT FROM read_parquet(?)", [core_paths]).fetchone()
            core_end_ns = int(row_max[0]) if (row_max and row_max[0] is not None) else prev_core_end_ns

        core_start_ns = 0 if prev_core_end_ns < 0 else (prev_core_end_ns + 1)

        arrs = con.execute(
            f"""
            SELECT
                t.sym_id,
                m.exch_id,
                b.local_ts_ns::BIGINT AS ts,
                b.bid1_p::DOUBLE AS bid1,
                b.ask1_p::DOUBLE AS ask1,
                {buy_slip_expr} AS buy_slip,
                {sell_slip_expr} AS sell_slip
            FROM read_parquet(?, union_by_name=true) b
            JOIN target_syms t ON {NORM_SYM_SQL} = t.norm_sym
            JOIN exch_map m ON b.exch = m.exch
            WHERE b.bid1_p > 0 AND b.ask1_p > b.bid1_p
            ORDER BY t.sym_id, m.exch_id, b.local_ts_ns
            """,
            [win_paths],
        ).fetchnumpy()

        n_rows = len(arrs["ts"])
        if n_rows > 0:
            total_signals += process_batch_arrays(
                sym_id=arrs["sym_id"],
                exch_id=arrs["exch_id"],
                ts=arrs["ts"],
                bid1=arrs["bid1"],
                ask1=arrs["ask1"],
                buy_slip=arrs["buy_slip"],
                sell_slip=arrs["sell_slip"],
                core_start_ns=core_start_ns,
                core_end_ns=core_end_ns,
                id_to_sym=target_syms,
                id_to_exch=prof_exchs,
                sym_leaders=sym_leaders,
                jump_bps=args.jump_bps,
                cooldown_ns=5_000_000_000,
                last_ev_ts=last_ev_ts,
                jump_counts=jump_counts,
                acc_map=acc_map,
            )

        prev_core_end_ns = max(prev_core_end_ns, core_end_ns)
        del arrs
        gc.collect()

        if (b_idx + 1) % 10 == 0 or (b_idx + 1) == n_batches:
            print(
                f"  [Batch {b_idx + 1:>4}/{n_batches}] rows={n_rows:>7} | "
                f"cum_sigs={total_signals:>6} | peak_rss={rss_mb():.0f}MB | {time.monotonic() - t0:.1f}s",
                flush=True,
            )
        if (b_idx + 1) % 30 == 0:
            write_csv(out_csv, summarize_results(acc_map, jump_counts, min_signals=5))

    final_rows = summarize_results(acc_map, jump_counts, min_signals=10)
    write_csv(out_csv, final_rows)
    print(
        f"[DONE] Saved {len(final_rows)} pairs ({total_signals} signals) -> {out_csv} | "
        f"peak_rss={rss_mb():.0f}MB | elapsed={time.monotonic() - t0:.1f}s",
        flush=True,
    )


if __name__ == "__main__":
    main()