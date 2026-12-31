"""A roll-adjusted run's chart is drawn on the prices the run traded on.

The engine back-adjusts a `roll_adjust = true` strategy's candles at load
(backtest-engine data.rs roll_adjust); the viz must shift the candles it
charts by the same amounts, or every level, entry and stop sits a roll's
worth off the bars.
"""
from __future__ import annotations

from datetime import datetime, timedelta

import polars as pl
import pytest

from viz import roll_adjust
from viz import server as srv

DAY = 86_400
TICK = -0.02


def _series(days: int, rolls: dict[int, float]) -> tuple[list[int], list[float], list[float]]:
    """1m bars over `days` UTC days from epoch day 20000, moving a tick or two a bar,
    with a jump of rolls[d] at the open of day d (on top of that bar's own
    0.02 tick down, TICK)."""
    t0 = 20_000 * DAY
    times, opens, closes = [], [], []
    px = 100.0
    for i in range(days * 1440):
        t = t0 + i * 60
        day = i // 1440
        if i % 1440 == 0 and day in rolls:
            px += rolls[day]
        # Bars open a tick off the last close, as real ones do: those ordinary
        # jumps are what a roll is measured against.
        px += 0.01 if i % 3 else -0.02
        o = px
        px += 0.01 if i % 2 else -0.01
        times.append(t); opens.append(o); closes.append(px)
    return times, opens, closes


def test_finds_the_roll_at_midnight_and_nothing_else():
    times, opens, closes = _series(4, {2: -3.5})
    [(t, d)] = roll_adjust.find_splices(times, opens, closes)
    assert t == 20_002 * DAY and d == pytest.approx(-3.5 + TICK)


def test_a_jump_inside_the_day_is_a_market_move_not_a_roll():
    times, opens, closes = _series(4, {})
    for i in range(2000, len(opens)):
        opens[i] += 5.0; closes[i] += 5.0
    assert roll_adjust.find_splices(times, opens, closes) == []


def test_a_gap_across_a_closed_session_is_not_a_roll():
    times, opens, closes = _series(4, {2: -3.5})
    # Drop the last 20 minutes of day 1: the bars either side of midnight are
    # no longer contiguous.
    keep = [i for i, t in enumerate(times) if not (20_002 * DAY - 1200 <= t < 20_002 * DAY)]
    pick = lambda xs: [xs[i] for i in keep]
    assert roll_adjust.find_splices(pick(times), pick(opens), pick(closes)) == []


def test_short_series_is_left_alone():
    times, opens, closes = _series(1, {})
    assert roll_adjust.find_splices(times[:499], opens[:499], closes[:499]) == []


def test_offset_is_every_gap_still_ahead_of_the_bar():
    sp = roll_adjust.Splices([(1000, -1.0), (2000, -3.0), (3000, 0.5)])
    assert sp.offset(999) == -3.5
    assert sp.offset(1000) == -2.5   # the first bar after a roll is past it
    assert sp.offset(2500) == 0.5
    assert sp.offset(3000) == 0.0


def _write(tmp_path, monkeypatch, strategy_body: str, rolls: dict[int, float], days: int = 6):
    data = tmp_path / "data"; data.mkdir()
    strat = tmp_path / "strategies"; strat.mkdir()
    times, opens, closes = _series(days, rolls)
    pl.DataFrame({
        "timestamp": [datetime(1970, 1, 1) + timedelta(seconds=t) for t in times],
        "open": opens, "high": [max(o, c) for o, c in zip(opens, closes)],
        "low": [min(o, c) for o, c in zip(opens, closes)], "close": closes,
        "volume": [1.0] * len(times),
    }).write_parquet(data / "CL_1m.parquet")
    (strat / "s.toml").write_text(strategy_body)
    monkeypatch.setattr(srv, "DATA_DIR", data)
    monkeypatch.setattr(srv, "STRATEGY_DIR", strat)
    srv._ROLL_SPLICES.clear()
    d0 = datetime(1970, 1, 1) + timedelta(days=20_000)
    return {"strategy": "s.toml", "dataset": None, "warmup_days": 0,
            "from": d0.date().isoformat(), "to": (d0 + timedelta(days=days - 1)).date().isoformat()}


def test_run_shift_puts_early_bars_on_the_adjusted_scale(tmp_path, monkeypatch):
    run = _write(tmp_path, monkeypatch, "roll_adjust = true\n", {2: -3.5, 4: 1.25})
    shift = srv._run_roll_shift("CL", None, run)
    assert shift(20_001 * DAY) == pytest.approx(-2.25 + 2 * TICK)   # both rolls ahead
    assert shift(20_003 * DAY) == pytest.approx(1.25 + TICK)        # one roll ahead
    assert shift(20_005 * DAY) == 0.0        # the last contract keeps its prices


def test_run_without_roll_adjust_charts_the_file(tmp_path, monkeypatch):
    run = _write(tmp_path, monkeypatch, "factory = \"rhai\"\n", {2: -3.5})
    assert srv._run_roll_shift("CL", None, run) is None


def test_roll_adjust_is_inherited_from_the_base(tmp_path, monkeypatch):
    run = _write(tmp_path, monkeypatch, "base = \"b.toml\"\n", {2: -3.5})
    (tmp_path / "strategies" / "b.toml").write_text("roll_adjust = true\n")
    assert srv._run_roll_shift("CL", None, run)(20_001 * DAY) == pytest.approx(-3.5 + TICK)
    (tmp_path / "strategies" / "s.toml").write_text("base = \"b.toml\"\nroll_adjust = false\n")
    assert srv._run_roll_shift("CL", None, run) is None
