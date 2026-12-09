"""dextool 低内存流式 Lead-Lag 分析（PyArrow 谓词下推，单币种峰值 RAM < 200 MB）。"""
from __future__ import annotations

import argparse
import gc
from datetime import datetime, timedelta, timezone
from itertools import combinations
from pathlib import Path
from typing import Iterator

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

ET = timezone(timedelta(hours=-5), name="EST")
LAGS_MS = [-1000, -500, -300, -200, -150, -100, -50, 0, 50, 100, 150, 200, 300, 500, 1000]
JUMP_HORIZONS_MS = [50, 100, 200, 500, 1000]
DEFAULT_CORE_SYMBOLS = ["BTC", "ETH", "SOL", "MU", "NVDA", "GOOGL", "INTC", "TSLA", "SNDK", "LIT"]


def find_book_files(data_dir: Path, date_filter: str | None = None) -> list[str]:
    book_root = data_dir / "book"
    if book_root.exists():
        if date_filter:
            target = book_root / f"dt={date_filter}"
            files = sorted(str(p) for p in target.rglob("book_*.parquet") if not p.name.startswith(".tmp_"))
        else:
            files = sorted(str(p) for p in book_root.rglob("book_*.parquet") if not p.name.startswith(".tmp_"))
    else:
        files = sorted(str(p) for p in data_dir.glob("book_*.parquet") if not p.name.startswith(".tmp_"))
    return files


def iter_symbol_books(files: list[str], target_symbols: list[str]) -> Iterator[tuple[str, pd.DataFrame]]:
    """利用 PyArrow Dataset 谓词下推按单个标的流式读取，避免全库载入内存。"""
    dataset = ds.dataset(files, format="parquet")
    cols = ["local_ts_ns", "exch", "symbol", "bid1_p", "ask1_p"]

    for sym in target_symbols:
        tbl = dataset.to_table(columns=cols, filter=(ds.field("symbol") == sym))
        if tbl.num_rows == 0:
            del tbl
            continue
        df = tbl.to_pandas()
        del tbl
        df = df[(df["bid1_p"] > 0) & (df["ask1_p"] > df["bid1_p"])].copy()
        if df.empty:
            del df
            gc.collect()
            continue
        df["mid"] = (df["bid1_p"] + df["ask1_p"]) * 0.5
        df.drop(columns=["bid1_p", "ask1_p"], inplace=True)
        yield sym, df
        del df
        gc.collect()


def detect_gaps(ts_ns: np.ndarray, thresh_ns: int = 1_500_000_000) -> list[tuple[int, int]]:
    if len(ts_ns) < 2:
        return []
    idx = np.where(np.diff(ts_ns) >= thresh_ns)[0]
    return [(int(ts_ns[i]), int(ts_ns[i + 1])) for i in idx]


def compute_xcorr(
    a_ts: np.ndarray, a_mid: np.ndarray,
    b_ts: np.ndarray, b_mid: np.ndarray,
    gaps: list[tuple[int, int]],
    session: str = "ALL",
) -> tuple[int | None, float | None]:
    step_ms, ret_steps = 50, 2
    step_ns = step_ms * 1_000_000
    gap_pad_ns = 5_000_000_000
    start_ns = max(int(a_ts[0]), int(b_ts[0])) + 60_000_000_000
    end_ns = min(int(a_ts[-1]), int(b_ts[-1]))
    n_steps = (end_ns - start_ns) // step_ns + 1
    if n_steps <= ret_steps + 200:
        return None, None

    grid = start_ns + np.arange(n_steps, dtype=np.int64) * step_ns
    ia = np.searchsorted(a_ts, grid, side="right") - 1
    ib = np.searchsorted(b_ts, grid, side="right") - 1
    valid = (ia >= 0) & (ib >= 0)
    ia_c, ib_c = np.maximum(ia, 0), np.maximum(ib, 0)

    for gs, ge in gaps:
        valid &= ~((grid >= gs - gap_pad_ns) & (grid <= ge + gap_pad_ns))
        valid &= ~((a_ts[ia_c] <= ge) & (grid >= gs))
        valid &= ~((b_ts[ib_c] <= ge) & (grid >= gs))

    if session == "regular":
        est_sec = ((grid // 1_000_000_000) - 5 * 3600) % 86400
        valid &= (est_sec >= (9 * 3600 + 30 * 60)) & (est_sec < 16 * 3600)

    a_log = np.where(valid, np.log(a_mid[ia_c]), 0.0)
    b_log = np.where(valid, np.log(b_mid[ib_c]), 0.0)
    rv = np.zeros(n_steps, dtype=bool)
    rv[ret_steps:] = valid[ret_steps:] & valid[:-ret_steps]
    ra = np.zeros(n_steps)
    rb = np.zeros(n_steps)
    ra[ret_steps:] = np.where(rv[ret_steps:], (a_log[ret_steps:] - a_log[:-ret_steps]) * 1e4, 0.0)
    rb[ret_steps:] = np.where(rv[ret_steps:], (b_log[ret_steps:] - b_log[:-ret_steps]) * 1e4, 0.0)

    best_lag, best_r = None, -2.0
    for lag_ms in LAGS_MS:
        sh = lag_ms // step_ms
        lo, hi = max(ret_steps, -sh + ret_steps), min(n_steps, n_steps - sh)
        if hi <= lo:
            continue
        m = rv[lo:hi] & rv[lo + sh : hi + sh]
        if int(m.sum()) < 200:
            continue
        vx, vy = ra[lo:hi][m], rb[lo + sh : hi + sh][m]
        dx, dy = vx - vx.mean(), vy - vy.mean()
        denom = float(np.sqrt(np.dot(dx, dx) * np.dot(dy, dy)))
        r = float(np.dot(dx, dy) / denom) if denom > 1e-12 else 0.0
        if r > best_r:
            best_r, best_lag = r, lag_ms
    return best_lag, (round(best_r, 4) if best_lag is not None else None)


def compute_jump_response(
    src_ts: np.ndarray, src_mid: np.ndarray,
    dst_ts: np.ndarray, dst_mid: np.ndarray,
    gaps: list[tuple[int, int]],
    jump_bps: float = 1.5,
) -> dict:
    lb_ns, cd_ns, max_h_ns = 200_000_000, 1_000_000_000, 1_000_000_000
    gap_pad_ns = 5_000_000_000
    t_min, t_max = max(src_ts[0], dst_ts[0]) + lb_ns, min(src_ts[-1], dst_ts[-1]) - max_h_ns
    pre_list, post_200, post_1000 = [], [], []
    last_trig = -1

    for i in range(len(src_ts)):
        t = int(src_ts[i])
        if t < t_min or t > t_max or (last_trig >= 0 and t - last_trig < cd_ns):
            continue
        if any((t - lb_ns <= ge + gap_pad_ns and t + max_h_ns >= gs - gap_pad_ns) for gs, ge in gaps):
            continue
        ip = np.searchsorted(src_ts, t - lb_ns, side="right") - 1
        if ip < 0:
            continue
        ret = (src_mid[i] - src_mid[ip]) / src_mid[ip] * 1e4
        if abs(ret) < jump_bps:
            continue

        dn = np.searchsorted(dst_ts, t, side="right") - 1
        dp = np.searchsorted(dst_ts, t - lb_ns, side="right") - 1
        if dn < 0 or dp < 0:
            continue
        sign = 1.0 if ret > 0 else -1.0
        d_now, d_pre = dst_mid[dn], dst_mid[dp]
        pre_list.append(sign * (d_now - d_pre) / d_pre * 1e4)
        d200 = dst_mid[np.searchsorted(dst_ts, t + 200_000_000, side="right") - 1]
        d1000 = dst_mid[np.searchsorted(dst_ts, t + 1_000_000_000, side="right") - 1]
        post_200.append(sign * (d200 - d_now) / d_now * 1e4)
        post_1000.append(sign * (d1000 - d_now) / d_now * 1e4)
        last_trig = t

    if not pre_list:
        return {"n_jumps": 0, "pre_200ms_bps": None, "post_200ms_bps": None, "post_1s_bps": None, "post_1s_share": None}
    pre_m, p200_m, p1s_m = float(np.mean(pre_list)), float(np.mean(post_200)), float(np.mean(post_1000))
    denom = pre_m + p1s_m
    return {
        "n_jumps": len(pre_list),
        "pre_200ms_bps": round(pre_m, 3),
        "post_200ms_bps": round(p200_m, 3),
        "post_1s_bps": round(p1s_m, 3),
        "post_1s_share": round(p1s_m / denom, 3) if abs(denom) > 1e-6 else None,
    }


def main() -> None:
    p = argparse.ArgumentParser(description="dextool 低内存流式 Lead-Lag 分析")
    p.add_argument("--data-dir", type=Path, required=True, help="数据根目录（含 book/ 或 book_*.parquet）")
    p.add_argument("--date", default=None, help="可选：仅分析指定 UTC 日期，如 2026-12-09")
    p.add_argument("--symbols", nargs="*", default=DEFAULT_CORE_SYMBOLS, help="目标标的列表")
    p.add_argument("--out", type=Path, default=Path("lead_lag_summary.csv"), help="输出 CSV 路径")
    args = p.parse_args()

    files = find_book_files(args.data_dir, args.date)
    if not files:
        raise SystemExit(f"未找到 book Parquet 文件: {args.data_dir}")

    rows = []
    for sym, g_sym in iter_symbol_books(files, [s.upper() for s in args.symbols]):
        exchs = sorted(g_sym["exch"].unique())
        if len(exchs) < 2:
            continue
        series = {}
        gaps_map = {}
        for ex, g_ex in g_sym.groupby("exch"):
            g_ex = g_ex.sort_values("local_ts_ns")
            ts_arr = g_ex["local_ts_ns"].to_numpy(np.int64)
            mid_arr = g_ex["mid"].to_numpy(np.float64)
            series[ex] = (ts_arr, mid_arr)
            gaps_map[ex] = detect_gaps(ts_arr)

        for ex_a, ex_b in combinations(exchs, 2):
            a_ts, a_mid = series[ex_a]
            b_ts, b_mid = series[ex_b]
            pair_gaps = gaps_map[ex_a] + gaps_map[ex_b]
            peak_lag, peak_r = compute_xcorr(a_ts, a_mid, b_ts, b_mid, pair_gaps, session="ALL")
            reg_lag, reg_r = compute_xcorr(a_ts, a_mid, b_ts, b_mid, pair_gaps, session="regular")
            if peak_lag is None:
                continue
            leader, follower = (ex_a, ex_b) if peak_lag >= 0 else (ex_b, ex_a)
            jr = compute_jump_response(*series[leader], *series[follower], pair_gaps)
            rows.append({
                "symbol": sym,
                "pair": f"{ex_a}+{ex_b}",
                "leader": leader,
                "follower": follower,
                "peak_lag_ms": abs(peak_lag),
                "peak_corr": peak_r,
                "reg_lag_ms": abs(reg_lag) if reg_lag is not None else None,
                "reg_corr": reg_r,
                **jr,
            })

    if not rows:
        print("[WARN] 无满足样本量门槛的跨所组合")
        return
    out_df = pd.DataFrame(rows).sort_values(["symbol", "peak_corr"], ascending=[True, False])
    args.out.parent.mkdir(parents=True, exist_ok=True)
    out_df.to_csv(args.out, index=False)
    print(out_df.to_string(index=False))


if __name__ == "__main__":
    main()