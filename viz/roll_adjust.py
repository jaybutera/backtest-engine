"""The engine's contract-roll adjustment, for the charts.

A strategy with `roll_adjust = true` is run on a back-adjusted series: the
engine finds every contract-roll jump in the candles it loaded and adds it to
all the bars before it (backtest-engine data.rs `roll_adjust`). Every price
the run reports (entry, stop, target, swept level, gap) is on that adjusted
scale. The parquet on disk is not, so a chart drawn from it sits a roll's
worth away from the run's own prices: about 9 points on CL five months back.

This module finds the same splices from the same bars, so a chart can shift
its candles onto the scale the run traded on. The detection is a port of the
engine's, operation for operation: the threshold comes from the whole loaded
range, so the splices must be found over that range and not over the window
a chart happens to show.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import datetime
from pathlib import Path

import polars as pl

# Two bars further apart than this are not contiguous: a session gap, never a
# roll (the engine's `max_gap_secs`, driver.rs).
MAX_GAP_SECS = 600


def find_splices(times: list[int], opens: list[float], closes: list[float],
                 max_gap_secs: int = MAX_GAP_SECS) -> list[tuple[int, float]]:
    """Roll splices in a series sorted by time: (time of the first bar after
    the roll, signed gap).

    A roll is a jump between two contiguous bars that straddle a UTC-day
    boundary and exceeds 4x the 99.9th percentile of the jumps between
    contiguous bars that do not. Fewer than 500 bars, or fewer than 100
    ordinary jumps, gives no stable threshold and no splices.
    """
    n = len(times)
    if n < 500:
        return []
    ordinary: list[float] = []
    cands: list[tuple[int, float]] = []
    for i in range(1, n):
        if times[i] - times[i - 1] > max_gap_secs:
            continue
        d = opens[i] - closes[i - 1]
        if times[i] // 86_400 != times[i - 1] // 86_400:
            cands.append((times[i], d))
        else:
            ordinary.append(abs(d))
    if len(ordinary) < 100:
        return []
    ordinary.sort()
    threshold = 4.0 * ordinary[int(len(ordinary) * 0.999)]
    if not threshold > 0.0 or threshold == float("inf"):
        return []
    return [(t, d) for t, d in cands if abs(d) > threshold]


class Splices:
    """A run's splices, answering the offset the engine added at a bar."""

    def __init__(self, splices: list[tuple[int, float]]) -> None:
        self.times = [t for t, _ in splices]
        # after[i] = sum of the gaps of splices i.. : what a bar before
        # splice i (and after splice i-1) was shifted by.
        self.after = [0.0] * (len(splices) + 1)
        for i in range(len(splices) - 1, -1, -1):
            self.after[i] = self.after[i + 1] + splices[i][1]

    def __len__(self) -> int:
        return len(self.times)

    def offset(self, t: int) -> float:
        """Added to a bar at time `t`: every roll gap still ahead of it."""
        return self.after[bisect_right(self.times, t)]


def load_series(files_by_stem: list[list[Path]], start: datetime, end: datetime,
                scale: float = 1.0, offset: float = 0.0) -> tuple[list[int], list[float], list[float]]:
    """(times, opens, closes) of the bars the engine loads for one asset over
    [start, end], both naive UTC and inclusive.

    `files_by_stem` is the asset's source stems in order, each with its
    parquets in order. The first file to provide a timestamp wins, and the
    source's price transform is applied before anything reads the prices: the
    engine's own order (data.rs load_asset_candles_with_sources).
    """
    frames = []
    for files in files_by_stem:
        for path in files:
            frames.append(
                pl.scan_parquet(path)
                .filter((pl.col("timestamp") >= start) & (pl.col("timestamp") <= end))
                .select("timestamp", "open", "close")
                .collect()
            )
    frames = [f for f in frames if f.height]
    if not frames:
        return [], [], []
    df = pl.concat(frames, how="vertical_relaxed").unique(
        subset="timestamp", keep="first", maintain_order=True).sort("timestamp")
    times = df.select(pl.col("timestamp").dt.epoch("s")).to_series().to_list()
    opens = df["open"].cast(pl.Float64).to_list()
    closes = df["close"].cast(pl.Float64).to_list()
    if scale != 1.0 or offset != 0.0:
        opens = [o * scale + offset for o in opens]
        closes = [c * scale + offset for c in closes]
    return times, opens, closes
