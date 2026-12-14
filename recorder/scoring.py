"""跨所资金费率套利持续性评分器、跨币种 1% 价差护栏与纯 BBO 基差计算。"""
from __future__ import annotations

import math
from typing import Sequence

HOURS_PER_YEAR = 24.0 * 365.0

# 2026-12-13 24h 实盘回测验证的首批核心交易对（低点差、0 翻转、快回本）
PRIORITY_CARRY_PAIRS: tuple[dict[str, str], ...] = (
    {"symbol": "US500", "venue_a": "bulk", "venue_b": "derive_perp"},
    {"symbol": "US500", "venue_a": "qfex", "venue_b": "derive_perp"},
    {"symbol": "US100", "venue_a": "qfex", "venue_b": "derive_perp"},
    {"symbol": "ANT", "venue_a": "lighter", "venue_b": "bulk"},
    {"symbol": "ANT", "venue_a": "derive_perp", "venue_b": "bulk"},
    {"symbol": "ANT", "venue_a": "arcus", "venue_b": "bulk"},
)


def is_valid_price_aligned_pair(
    mid_a: float | None,
    mid_b: float | None,
    max_rel_dev: float = 0.01,
) -> bool:
    """
    硬性跨币种/合约乘数护栏：abs(mid_A / mid_B - 1) < 1%（对称校验）。
    在未接入实时 FX 汇率与 Quanto 乘数前，自动拦截 qfex KRW/CNH 亚洲股票永续与 USD 场所错配。
    """
    if mid_a is None or mid_b is None:
        return False
    if not (math.isfinite(mid_a) and math.isfinite(mid_b)) or mid_a <= 0.0 or mid_b <= 0.0:
        return False
    return abs(mid_a / mid_b - 1.0) < max_rel_dev and abs(mid_b / mid_a - 1.0) < max_rel_dev


def compute_bbo_cost_and_basis(
    short_bid1: float,
    short_ask1: float,
    long_bid1: float,
    long_ask1: float,
) -> dict[str, float]:
    """
    严格基于双边实时盘口 bid1 / ask1 计算建仓价差成本与跨所价差偏离。
    严禁使用 stats 中的 mark_px - index_px 替代（各所周末 index 算法存在分母噪音）。
    """
    if not (short_bid1 > 0.0 and short_ask1 > short_bid1 and long_bid1 > 0.0 and long_ask1 > long_bid1):
        raise ValueError("Invalid BBO prices: require 0 < bid1 < ask1 on both legs")
    short_mid = 0.5 * (short_bid1 + short_ask1)
    long_mid = 0.5 * (long_bid1 + long_ask1)
    short_spread_bps = (short_ask1 - short_bid1) / short_mid * 10_000.0
    long_spread_bps = (long_ask1 - long_bid1) / long_mid * 10_000.0
    rt_spread_bps = short_spread_bps + long_spread_bps
    bbo_mid_diff_bps = (short_mid / long_mid - 1.0) * 10_000.0
    # 建仓直接按做空腿卖一(bid1) - 做多腿买一(ask1) 计瞬时吃单价差收益/成本
    entry_bbo_edge_bps = (short_bid1 - long_ask1) / long_ask1 * 10_000.0
    return {
        "short_mid": short_mid,
        "long_mid": long_mid,
        "short_spread_bps": round(short_spread_bps, 4),
        "long_spread_bps": round(long_spread_bps, 4),
        "rt_spread_bps": round(rt_spread_bps, 4),
        "bbo_mid_diff_bps": round(bbo_mid_diff_bps, 4),
        "entry_bbo_edge_bps": round(entry_bbo_edge_bps, 4),
    }


def _percentile(vals: Sequence[float], q: float) -> float:
    if not vals:
        return float("nan")
    s = sorted(vals)
    idx = (len(s) - 1) * q
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return float(s[lo])
    return float(s[lo] + (s[hi] - s[lo]) * (idx - lo))


def count_sign_flips(rates: Sequence[float]) -> int:
    """统计序列中费率正负翻转次数（忽略 0.0 过渡，仅在非零符号变化时计数）。"""
    flips = 0
    prev_sign = 0
    for r in rates:
        if r > 0.0:
            s = 1
        elif r < 0.0:
            s = -1
        else:
            continue
        if prev_sign != 0 and s != prev_sign:
            flips += 1
        prev_sign = s
    return flips


def score_funding_carry_window(
    hourly_net_rates: Sequence[float],
    rt_spread_bps: float,
    window_h: int = 12,
    max_spread_bps: float = 8.0,
) -> dict[str, float | int | bool]:
    """
    滚动持续性资金费率套利评分器（替代 1h 瞬时费率打分）：
    - 使用过去 6h / 12h 滚动 P25 与中位数净 APR 抑制 2–4h 瞬时脉冲诱骗；
    - 对近 12h 费率正负翻转次数（flip_count > 2）施加惩罚，优先 0-flip 标的；
    - 优先低双边盘口点差（rt_spread_bps < 8 bps）标的。
    """
    if not hourly_net_rates:
        return {
            "roll_6h_p25_apr_pct": 0.0,
            "roll_12h_p25_apr_pct": 0.0,
            "roll_12h_med_apr_pct": 0.0,
            "flip_count_12h": 0,
            "flip_penalty": 0.0,
            "spread_factor": 0.0,
            "is_zero_flip": True,
            "low_spread": False,
            "carry_score": 0.0,
        }

    tail_12 = list(hourly_net_rates[-window_h:])
    tail_6 = list(hourly_net_rates[-min(6, window_h):])

    p25_6h = _percentile(tail_6, 0.25) * HOURS_PER_YEAR * 100.0
    p25_12h = _percentile(tail_12, 0.25) * HOURS_PER_YEAR * 100.0
    med_12h = _percentile(tail_12, 0.50) * HOURS_PER_YEAR * 100.0
    flips = count_sign_flips(tail_12)

    if flips == 0:
        flip_penalty = 1.0
    elif flips <= 2:
        flip_penalty = 0.85
    else:
        flip_penalty = max(0.1, 1.0 - 0.25 * flips)

    spread_val = max(float(rt_spread_bps), 0.0)
    spread_factor = 1.0 if spread_val < max_spread_bps else (max_spread_bps / spread_val)

    base_apr = 0.6 * p25_12h + 0.4 * med_12h
    carry_score = (base_apr * flip_penalty * spread_factor) if base_apr > 0.0 else base_apr

    return {
        "roll_6h_p25_apr_pct": round(p25_6h, 2),
        "roll_12h_p25_apr_pct": round(p25_12h, 2),
        "roll_12h_med_apr_pct": round(med_12h, 2),
        "flip_count_12h": flips,
        "flip_penalty": round(flip_penalty, 3),
        "spread_factor": round(spread_factor, 3),
        "is_zero_flip": flips == 0,
        "low_spread": spread_val < max_spread_bps,
        "carry_score": round(carry_score, 2),
    }
