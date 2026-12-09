"""dextool 内置 Lead-Lag 分析脚本：消费 book_*.parquet，输出 lead_lag_summary.csv。"""
from __future__ import annotations

import argparse
import glob
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd

LAGS_MS = [-1000, -500, -300, -200, -150, -100, -50, 0, 50, 100, 150, 200, 300, 500, 1000]
JUMP_HORIZONS_MS = [50, 100, 200, 500, 1000]


def detect_gaps(ts_ns: np.ndarray, thresh_ns: int = 1_500_000_000) -> list[tuple[int, int]]:
    if len(ts_ns) < 2:
        return []
    idx = np.where(np.diff(ts_ns) >= thresh_ns)[0]
    return [(int(ts_ns[i]), int(ts_ns[i + 1])) for i in idx]


def compute_xcorr(a_ts: np.ndarray, a_mid: np.ndarray, b_ts: np.ndarray, b_mid: np.ndarray) -> tuple[int | None, float | None]:
    gaps = detect_gaps(a_ts) + detect_gaps(b_ts)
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


def compute_jump_response(src_ts: np.ndarray, src_mid: np.ndarray, dst_ts: np.ndarray, dst_mid: np.ndarray, jump_bps: float = 1.5) -> dict:
    lb_ns, cd_ns, max_h_ns = 200_000_000, 1_000_000_000, 1_000_000_000
    t_min, t_max = max(src_ts[0], dst_ts[0]) + lb_ns, min(src_ts[-1], dst_ts[-1]) - max_h_ns
    pre_list, post_200, post_1000 = [], [], []
    last_trig = -1

    for i in range(len(src_ts)):
        t = int(src_ts[i])
        if t < t_min or t > t_max or (last_trig >= 0 and t - last_trig < cd_ns):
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
    p = argparse.ArgumentParser(description="dextool 内置 Lead-Lag 分析")
    p.add_argument("--data-dir", required=True, help="包含 book_*.parquet 的目录")
    p.add_argument("--symbols", nargs="*", default=None, help="可选：只分析指定标的，如 BTC ETH SOL")
    p.add_argument("--out", default="lead_lag_summary.csv", help="输出 CSV 路径")
    args = p.parse_args()

    files = sorted(glob.glob(str(Path(args.data_dir) / "book_*.parquet")))
    if not files:
        raise SystemExit(f"未找到 book_*.parquet: {args.data_dir}")

    dfs = []
    for f in files:
        df = pd.read_parquet(f, columns=["local_ts_ns", "exch", "symbol", "bid1_p", "ask1_p"])
        if args.symbols:
            df = df[df["symbol"].isin(args.symbols)]
        if not df.empty:
            dfs.append(df)
    all_df = pd.concat(dfs, ignore_index=True)
    all_df["mid"] = (all_df["bid1_p"] + all_df["ask1_p"]) * 0.5
    all_df = all_df.dropna(subset=["mid"])

    rows = []
    for sym, g_sym in all_df.groupby("symbol"):
        exchs = sorted(g_sym["exch"].unique())
        if len(exchs) < 2:
            continue
        series = {}
        for ex, g_ex in g_sym.groupby("exch"):
            g_ex = g_ex.sort_values("local_ts_ns")
            series[ex] = (g_ex["local_ts_ns"].to_numpy(np.int64), g_ex["mid"].to_numpy(np.float64))

        for ex_a, ex_b in combinations(exchs, 2):
            a_ts, a_mid = series[ex_a]
            b_ts, b_mid = series[ex_b]
            peak_lag, peak_r = compute_xcorr(a_ts, a_mid, b_ts, b_mid)
            if peak_lag is None:
                continue
            # lag > 0 表示 ex_a 领先 ex_b；自动以领先者作为 Jump 触发源
            leader, follower = (ex_a, ex_b) if peak_lag >= 0 else (ex_b, ex_a)
            l_ts, l_mid = series[leader]
            f_ts, f_mid = series[follower]
            jr = compute_jump_response(l_ts, l_mid, f_ts, f_mid)
            rows.append({
                "symbol": sym,
                "pair": f"{ex_a}+{ex_b}",
                "leader": leader,
                "follower": follower,
                "peak_lag_ms": abs(peak_lag),
                "peak_corr": peak_r,
                **jr,
            })

    out_df = pd.DataFrame(rows).sort_values(["symbol", "peak_corr"], ascending=[True, False])
    out_df.to_csv(args.out, index=False)
    print(out_df.to_string(index=False))


if __name__ == "__main__":
    main()