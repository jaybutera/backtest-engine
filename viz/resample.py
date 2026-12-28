"""How much of a backtest's result could be luck, from its saved trades.

Nothing is re-run. The trading days of the backtest are redrawn at random with
repeats, the same number as the original, a few thousand times; each redraw is
one way the same mix of good and bad days could have come up. From those:

  expectancy   average R per trade, with the range that holds 90% of redraws
  t            daily result over its uncertainty; ~2 is hard to get by luck in one test
  drawdown     the backtest's own, and the median / 95th / 99th across redraws
  streak       longest run of losing trades, same percentiles
  underwater   longest stretch without a new equity high
  top5         share of the net result that the five best trades supply
  by_year      trades, net R, expectancy and win rate per year
  by_part      the same per part of split.toml the trades fall in
  fan          equity percentiles across redraws, for the chart

Days are redrawn whole because trades on one day win and lose together. The
redraws are seeded from the trades, so the same trades give the same numbers.
"""
from __future__ import annotations

import hashlib
import json
import math
import random
from datetime import date

REDRAWS = 2000
FAN_POINTS = 60
PARTS = ("design", "validation", "holdout")


def trade_r(t, risk_usd=None):
    """A trade's result in R; for a futures account, its dollars over the
    per-trade risk budget ."""
    if risk_usd:
        return (t.get("pnl_dollars") or 0.0) / risk_usd
    return t.get("r_pnl") or 0.0


def day_of(t):
    return str(t.get("opened_at") or t.get("filled_at") or t.get("closed_at") or "")[:10]


def pct(sorted_xs, q):
    if not sorted_xs:
        return None
    i = q * (len(sorted_xs) - 1)
    lo, hi = int(math.floor(i)), int(math.ceil(i))
    return sorted_xs[lo] + (sorted_xs[hi] - sorted_xs[lo]) * (i - lo)


def path_stats(rs):
    """Max drawdown, longest losing streak and longest run of trades without a
    new equity high, for one ordered list of trade results."""
    eq = peak = dd = 0.0
    streak = worst_streak = under = worst_under = 0
    for r in rs:
        eq += r
        if eq > peak:
            peak, under = eq, 0
        else:
            under += 1
            worst_under = max(worst_under, under)
            dd = max(dd, peak - eq)
        if r < 0:
            streak += 1
            worst_streak = max(worst_streak, streak)
        else:
            streak = 0
    return dd, worst_streak, worst_under


def group(rs):
    n = len(rs)
    net = sum(rs)
    wins = sum(1 for r in rs if r > 0)
    return {"trades": n, "net_r": round(net, 3), "expectancy": round(net / n, 4) if n else None,
            "win_rate": round(100.0 * wins / n, 1) if n else None}


def t_stat(day_sums):
    n = len(day_sums)
    if n < 2:
        return None
    m = sum(day_sums) / n
    var = sum((x - m) ** 2 for x in day_sums) / (n - 1)
    return round(m / math.sqrt(var / n), 2) if var > 0 else None


def bands(xs, digits=3):
    xs = sorted(xs)
    return {k: round(pct(xs, q), digits) for k, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99))}


def compute(trades, risk_usd=None, split=None, redraws=REDRAWS):
    """The durability numbers of one trade list (an engine sidecar's `trades`)."""
    trades = sorted(trades, key=lambda t: (str(t.get("closed_at") or ""), str(t.get("opened_at") or "")))
    rs = [trade_r(t, risk_usd) for t in trades]
    n = len(rs)
    if not n:
        return {"trades": 0}
    by_day = {}
    for t, r in zip(trades, rs, strict=True):
        by_day.setdefault(day_of(t), []).append(r)
    days = [by_day[d] for d in sorted(by_day)]
    net = sum(rs)
    mean = net / n
    sd = math.sqrt(sum((r - mean) ** 2 for r in rs) / (n - 1)) if n > 1 else 0.0
    dd, streak, under = path_stats(rs)

    # longest stretch without a new equity high, in calendar days
    eq = peak = 0.0
    peak_day = last_day = under_days = None
    for t, r in zip(trades, rs, strict=True):
        d = str(t.get("closed_at") or "")[:10]
        eq += r
        if peak_day is None or eq > peak:
            peak, peak_day = max(peak, eq), d
        last_day = d
        try:
            gap = (date.fromisoformat(last_day) - date.fromisoformat(peak_day)).days
            under_days = max(under_days or 0, gap)
        except ValueError:
            pass

    seed = int(hashlib.sha256(json.dumps([round(r, 6) for r in rs]).encode()).hexdigest()[:12], 16)
    rng = random.Random(seed)
    nd = len(days)
    exps, nets, dds, streaks, unders = [], [], [], [], []
    fan_cols = [[] for _ in range(FAN_POINTS + 1)]
    for _ in range(redraws):
        seq = []
        for d in rng.choices(days, k=nd):
            seq.extend(d)
        s = sum(seq)
        exps.append(s / len(seq))
        nets.append(s)
        a, b, c = path_stats(seq)
        dds.append(a)
        streaks.append(b)
        unders.append(c)
        eq, m, col = 0.0, len(seq), 0
        fan_cols[0].append(0.0)
        for i, r in enumerate(seq, 1):
            eq += r
            while col < FAN_POINTS and i >= (col + 1) * m / FAN_POINTS:
                col += 1
                fan_cols[col].append(eq)
    exps.sort()
    nets.sort()
    dds_sorted = sorted(dds)

    # the backtest's own equity at the same fractions of its trades
    actual, eq, col = [0.0], 0.0, 0
    for i, r in enumerate(rs, 1):
        eq += r
        while col < FAN_POINTS and i >= (col + 1) * n / FAN_POINTS:
            col += 1
            actual.append(round(eq, 3))

    top = sorted(rs, reverse=True)[:5]
    years, parts = {}, {}
    for t, r in zip(trades, rs, strict=True):
        d = day_of(t)
        years.setdefault(d[:4], []).append(r)
        if split:
            for p in PARTS:
                if p in split and split[p].get("from", "0000") <= d <= split[p].get("to", "9999"):
                    parts.setdefault(p, []).append(r)
    by_part = {}
    for p in PARTS:
        if p in parts:
            sums = {}
            for t, r in zip(trades, rs, strict=True):
                d = day_of(t)
                if split[p].get("from", "0000") <= d <= split[p].get("to", "9999"):
                    sums[d] = sums.get(d, 0.0) + r
            by_part[p] = dict(group(parts[p]), t=t_stat(list(sums.values())))

    return {
        "trades": n, "days": nd, "from": day_of(trades[0]), "to": day_of(trades[-1]), "redraws": redraws,
        "net_r": round(net, 3), "expectancy": round(mean, 4), "sd_r": round(sd, 4),
        "win_rate": round(100.0 * sum(1 for r in rs if r > 0) / n, 1),
        "t": t_stat([sum(d) for d in days]),
        "expectancy_p5": round(pct(exps, 0.05), 4), "expectancy_p95": round(pct(exps, 0.95), 4),
        "net_p5": round(pct(nets, 0.05), 3), "net_p95": round(pct(nets, 0.95), 3),
        # share of redraws that ended at or below zero
        "p_no_edge": round(sum(1 for x in nets if x <= 0) / redraws, 4),
        # trades at this mean and spread before t reaches 2
        "trades_for_t2": int(math.ceil((2 * sd / mean) ** 2)) if mean > 0 and sd > 0 else None,
        "drawdown": dict(bands(dds), actual=round(dd, 3),
                         # share of redraws with a shallower drawdown than the backtest's
                         actual_pct=round(sum(1 for x in dds_sorted if x < dd) / redraws, 3)),
        "streak": dict(bands(streaks, 0), actual=streak),
        "underwater": {"trades": under, "days": under_days, **{k: v for k, v in bands(unders, 0).items()}},
        "top5": {"net_r": round(sum(top), 3), "share": round(sum(top) / net, 3) if net > 0 else None,
                 "net_without": round(net - sum(top), 3)},
        "by_year": {y: group(v) for y, v in sorted(years.items())},
        "by_part": by_part,
        "fan": {"actual": actual,
                **{k: [round(pct(sorted(c), q), 3) for c in fan_cols]
                   for k, q in (("p1", 0.01), ("p5", 0.05), ("p50", 0.5), ("p95", 0.95), ("p99", 0.99))}},
    }
