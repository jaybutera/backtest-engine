"""Trades as one table, whichever source they came from, and the reader for
the JSON report the engine writes."""
from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

DEFAULT_OUTPUT = Path("data/live_trades.parquet")
DEFAULT_LOG_CACHE = Path("data/trades_jsonl_cache.txt")


_SCHEMA: dict[str, type] = {
    "entry_time": pl.Datetime(time_unit="us", time_zone="UTC"),
    "asset": pl.Utf8,
    "direction": pl.Utf8,
    "entry_price": pl.Float64,
    "exit_time": pl.Datetime(time_unit="us", time_zone="UTC"),
    "exit_price": pl.Float64,
    "size": pl.Float64,
    "closed_pnl": pl.Float64,
    "fee": pl.Float64,
    "outcome": pl.Utf8,
    "open_oid": pl.Int64,
    "close_oid": pl.Int64,
    # Taker (crossed the spread) vs maker (resting limit hit) per leg, from
    # the venue's fill data. Null for backtest trades and pre-migration parquets.
    "entry_crossed": pl.Boolean,
    "exit_crossed": pl.Boolean,
    # Strategy-side enrichment from trades.jsonl (null when unavailable).
    "opportunity_id": pl.Utf8,
    "score": pl.Float64,
    # Entry level at placement time; entry_price is where the fill actually
    # landed (they differ when a skipped resting limit was chased).
    "intended_entry": pl.Float64,
    # Size the configured risk asked for at placement time. `size` is the
    # actually-filled size, so size/intended_size < 1 means the trade
    # carried less than the configured R (margin clamp and/or partial fill).
    "intended_size": pl.Float64,
    "stop_price": pl.Float64,
    "tp_price": pl.Float64,
    "closed_via": pl.Utf8,
    # Anomaly marker from the untracked-position reconcile:
    # "untracked_close" — the bot force-flattened this position because no
    #   opportunity owned it (every one is a bug fingerprint; see
    #   `flag_detail` for the registry snapshot at close time);
    # "recovered" — the bot re-adopted this untracked-but-bracketed position
    #   (normal after a restart). Null for ordinary trades.
    "flag": pl.Utf8,
    "flag_detail": pl.Utf8,
    # Backtest only: P&L in R-multiples. Null for live trades.
    "r_pnl": pl.Float64,
    # Backtest only: signal type (e.g. fvg_bull). Null for live trades.
    "signal_type": pl.Utf8,
    # Backtest + compounding (risk_frac>0): account balance after this trade,
    # and its dollar P&L at the size it was given. Null otherwise.
    "equity": pl.Float64,
    "pnl_dollars": pl.Float64,
    # Backtest only: the steps the strategy script saved with the trade
    # (engine step(); backtest-engine README "Steps"), as the JSON text of
    # the sidecar's array. Null for a trade without any.
    "steps": pl.Utf8,
    # Backtest through a futures account: the whole contracts the order was
    # sent for, as text ("2", "6 micro"). Null when graded at any size.
    "contracts": pl.Utf8,
}




# An UntrackedPositionClosed event is journalled the moment the close IOC is
# accepted; the close fill lands within seconds. The window is generous to
# absorb clock skew between the bot host and the venue.
_UNTRACKED_MATCH_WINDOW_S = 180












def load_trades(path: Path = DEFAULT_OUTPUT) -> pl.DataFrame:
    if not path.exists():
        return pl.DataFrame(schema=_SCHEMA)
    df = pl.read_parquet(path).sort("entry_time", descending=True)
    # Schema migration: older parquets won't have the enrichment columns.
    for col, dtype in _SCHEMA.items():
        if col not in df.columns:
            df = df.with_columns(pl.lit(None).cast(dtype).alias(col))
    return df.select(list(_SCHEMA.keys()))


# ─── Backtest loader ─────────────────────────────────────────────────────────
#
# The engine writes a report with a `trades` array. Each
# trade has entry/stop/tp prices and an r_pnl, but no exit_price — we
# reverse-compute exit from entry + direction * r_pnl * risk so the chart
# overlays line up. closed_pnl/fee stay null since R-multiples don't
# translate to USD without per-trade size.

_DIRECTION_MAP = {"bull": "long", "bear": "short", "long": "long", "short": "short"}
_RESULT_MAP = {"win": "win", "loss": "loss", "inconclusive": "scratch", "scratch": "scratch"}


def _parse_naive_utc(s: str | None) -> datetime | None:
    if not s:
        return None
    return datetime.fromisoformat(s).replace(tzinfo=UTC)


def load_backtest_trades(path: Path) -> pl.DataFrame:
    """Read an engine report (--json-sidecar) and return a DataFrame in `_SCHEMA`."""
    if not path.exists():
        return pl.DataFrame(schema=_SCHEMA)
    with path.open() as f:
        report = json.load(f)
    raw = report.get("trades", [])
    # Results are counted the way the Overview counts them. A futures
    # account's R is dollars over its per-trade risk budget, and a trade won if
    # it made money after fees, however it ended (the engine's own label calls
    # every timed exit "inconclusive").
    risk_usd = (report.get("account") or {}).get("risk_usd")
    rows = []
    for t in raw:
        entry = t.get("entry")
        stop = t.get("stop")
        direction = _DIRECTION_MAP.get(t.get("direction", "").lower(), t.get("direction"))
        r_pnl = t.get("r_pnl")
        # A resting entry limit can fill many bars after the signal:
        # `opened_at` is signal time, `filled_at` the booking
        # bar. Chart markers want the fill point, so prefer it — same for the
        # fill price vs the placed level, which stays in `intended_entry`.
        fill_price = t.get("fill")
        # Reverse-compute exit price from the R-multiple. Price moves are
        # anchored at the FILL and measured in gross R (net r_pnl folds fees
        # into the distance, e.g. painting a stop-out past the actual stop);
        # risk stays |entry−stop| — the sim's R_planned, even under slippage.
        exit_price = None
        anchor = fill_price if fill_price is not None else entry
        gross_r = t.get("gross_r_pnl", r_pnl)
        if anchor is not None and entry is not None and stop is not None and gross_r is not None:
            risk = abs(entry - stop)
            exit_price = anchor + gross_r * risk if direction == "long" else anchor - gross_r * risk
        if risk_usd and t.get("pnl_dollars") is not None:
            r_pnl = t["pnl_dollars"] / risk_usd
        if r_pnl is None:
            outcome = _RESULT_MAP.get(t.get("result", "").lower())
        else:
            outcome = "win" if r_pnl > 0 else "loss" if r_pnl < 0 else "scratch"
        rows.append({
            "entry_time": _parse_naive_utc(t.get("filled_at") or t.get("opened_at")),
            "asset": t.get("asset"),
            "direction": direction,
            "entry_price": fill_price if fill_price is not None else entry,
            "exit_time": _parse_naive_utc(t.get("closed_at")),
            "exit_price": exit_price,
            # Whole contracts, when the engine sized the trade through an account.
            "size": float(t["contracts"]) if t.get("contracts") else None,
            "closed_pnl": None,
            "fee": None,
            "outcome": outcome,
            "open_oid": None,
            "close_oid": None,
            "entry_crossed": None,
            "exit_crossed": None,
            "opportunity_id": t.get("opportunity_id") or None,
            "score": t.get("score"),
            "intended_entry": entry,
            "intended_size": None,
            "stop_price": stop,
            "tp_price": t.get("tp"),
            "closed_via": None,
            "flag": None,
            "flag_detail": None,
            "r_pnl": r_pnl,
            "signal_type": t.get("signal_type"),
            "equity": t.get("equity"),
            "pnl_dollars": t.get("pnl_dollars"),
            "steps": json.dumps(t["steps"]) if t.get("steps") else None,
            "contracts": (
                f"{t['contracts']}{' micro' if t.get('micro') else ''}" if t.get("contracts") else None
            ),
        })
    if not rows:
        return pl.DataFrame(schema=_SCHEMA)
    return pl.DataFrame(rows, schema=_SCHEMA).sort("entry_time", descending=True)
