"""aiohttp web server that renders backtest trades on candle charts.

VizServer serves the backtest pages on its own. A project that also has live
accounts subclasses it and fills in the hooks (_accounts, _live_trades,
_more_routes, page_scripts, ...).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import subprocess
import time
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl
from aiohttp import web

from viz import roll_adjust
from viz import runs as runs_mod
from viz.durability import DurabilityApi, behind, design_window, record_viz_look
from viz.ingest import _parse_naive_utc, load_backtest_trades
from viz.runs import RunsApi, SavedRuns
from viz.settings import settings
from viz.trace_store import TraceApi, restamp_manifest
from viz.trade_replay import TradeReplay
from viz.trade_replay import revision as _run_revision

BACKTEST_PATH = Path("data/backtest_trades.json")
REPO_ROOT = settings.workspace
SYNC_SCRIPT = settings.sync_script

# Strategy presets live here. A strategy is PURE algorithm: trade-gating params
# + the asset list, no data sources. The backtest-run endpoint composes a chosen
# strategy with a chosen dataset (below) by writing a temp child preset that
# `base = `s the strategy and appends the dataset's `[[source]]` tables. Kept in
# this dir so the child's relative `base`/`engine` paths resolve like the CLI.
# A preset is named by its path under the root ("<folder>/<name>.toml"); see
# settings.py for where the root is.
STRATEGIES_ROOT = settings.strategies_root()
STRATEGY_DIR = STRATEGIES_ROOT
DEFAULT_STRATEGY = settings.default_strategy
# Subdirectories of the strategies root that are not strategy presets.
_NON_STRATEGY_DIRS = {"fill", "datasets", "tools", ".git"}
# The picker allowlist at <root>/_picker.toml: `presets = [...]`, the strategy
# presets the UI dropdown lists, in display order. Everything else under the
# root stays runnable by name (POST /api/backtest/run, scripts/backtest.sh,
# the UI opened with ?presets=all) but is hidden from the picker — reference
# ports, candidates, long-window variants. No file = every preset is listed.
PICKER_ALLOWLIST_NAME = "_picker.toml"
# Temp child preset the UI writes; written next to the chosen base strategy so
# its relative `base`/`engine`/`script` paths resolve like the CLI.
UI_STRATEGY_NAME = "_viz_session.toml"
# Dataset presets live here. A dataset declares ONLY data sources (which candle
# files back each asset, with scale/offset), never algorithm params or the asset
# list. "local" = no overrides (plain data/<asset>_1m.parquet); "donor" = proxy
# splices. The UI picks strategy and dataset independently.
DATASET_DIR = settings.presets("datasets")
DEFAULT_DATASET = settings.default_dataset
# The tick fill lens derives its tick archive from each asset's candle source
# stem, so it is meaningful only on the dataset whose stems have matching
# *_ticks.parquet files. Any other silently falls back to OHLC every bar. The UI pins the
# dataset to this whenever the tick lens is selected.
TICK_DATASET = settings.tick_dataset

# Fill-lens presets live here. A fill lens is PURE simulation policy: how the
# backtest models entry fills ([fill] TOML table) — orthogonal to both strategy
# (algorithm) and dataset (data sources). Passed to the replay binary as
# `--fill <path>` via the run script's <prefix>_FILL env var. A strategy
# graded under a lens other than the default declares it as `[viz] fill`
# (see _strategy_viz_fill) and that pin outranks this default whenever the caller has not named a lens.
FILL_DIR = settings.presets("fill")
DEFAULT_FILL = settings.default_fill

# Warmup depth (days of candles replayed before --from to build engine state,
# trades dropped) passed to the binary as --warmup-days. 0 = the binary's
# full-history semantics: replay the ENTIRE parquet history before --from —
# slow on multi-year files, however short the window. Warmup is part of a
# preset's PUBLISHED SETUP, not a per-run user choice (engine state at --from
# depends on where the warmup started, and with it every later trade), so it
# comes from the strategy's `[viz] warmup_days` annotation, and
# there is deliberately no UI knob or payload field for it. Presets that don't
# declare it keep the binary's full-history default.

# Where the last UI-driven run's axes (strategy × fill × dataset) are recorded,
# so results are always labeled with what produced them even after a reload. The
# rust sidecar (backtest_path) has no natural slot for the fill lens, so we keep
# a tiny server-side JSON alongside it, written after each run.
BACKTEST_META_PATH = Path("data/backtest_trades.meta.json")


def _backtest_uid(meta: dict) -> str:
    """Canonical single-token descriptor of a backtest run.

    Format: `<strategy>×<fill>×<dataset>@<from>..<to>` with .toml stripped,
    e.g. `example×market_hybrid×local@2024-01-01..2024-12-31`. A run
    restricted to some of its assets names them after the dataset:
    `…×local[CL,SI]@…`. No spaces —
    the UI renders it as a click-to-copy chip so a run can be quoted verbatim
    (in chat, notes, experiment logs) with zero ambiguity about the setup.
    The date range is part of the setup: window vs full-range runs of the same
    axes report very different R, so the uid carries it. Missing axes render
    as `?` rather than dropping fields, keeping the shape parseable.
    """
    def strip(v: str | None) -> str:
        s = (v or "?").strip() or "?"
        return s.removesuffix(".toml")

    uid = f"{strip(meta.get('strategy'))}×{strip(meta.get('fill'))}×{strip(meta.get('dataset'))}"
    # An asset subset is part of the setup: assets share the account and the
    # strategy's cross-asset rules, so the subset's R is not the preset's.
    if meta.get("assets"):
        uid += "[" + ",".join(meta["assets"]) + "]"
    frm, to = meta.get("from"), meta.get("to")
    if frm or to:
        uid += f"@{frm or '?'}..{to or '?'}"
    return uid

# The assets a preset with no list of its own is ranged over, and the older
# series the engine splices in front of some of them (settings.py).
TRADER_ASSETS = settings.default_assets
HISTORICAL_DONORS = settings.donors

# Fitted backtest-duration model (seconds vs. candle count), written by
# scripts/backtest_timing.py. Drives the UI progress bar's ETA. Absent/stale is
# fine — _estimate_backtest_seconds falls back to a coarse linear guess.
TIMING_MODEL_PATH = Path("config/backtest_timing.json")

logger = logging.getLogger(__name__)

# Kill a sync subprocess that runs longer than this — an unreachable
# host leaves it hung in the ssh banner exchange, which would otherwise hold the sync
# lock forever and freeze every sync-dependent endpoint.
SYNC_TIMEOUT_SECONDS = 300.0


HTML_PATH = Path(__file__).parent / "dashboard.html"
EQUITY_HTML_PATH = Path(__file__).parent / "equity.html"
EXHIBIT_HTML_PATH = Path(__file__).parent / "exhibit.html"
# Replay + decision debugger page and its scripts.
REPLAY_HTML_PATH = Path(__file__).parent / "replay.html"
REPLAY_ASSETS = {
    "replay.js": "application/javascript",
    "overlay.js": "application/javascript",
    "diagram.js": "application/javascript",
    "steps.js": "application/javascript",
    "replay.css": "text/css",
}
# A traced run is traced whole (warmup included) and a trace grows with every
# asset-day, so its length is capped.
TRACE_MAX_DAYS = 31
# Shared TERMINAL theme stylesheet, linked by every HTML page so the
# token block + shared component styles live in one place (no duplication).
THEME_CSS_PATH = Path(__file__).parent / "theme.css"
FAVICON_SVG_PATH = Path(__file__).parent / "favicon.svg"
FAVICON_ICO_PATH = Path(__file__).parent / "favicon.ico"
DATA_DIR = Path("data")


# The engine's default candle dirs (<prefix>_DATA_DIRS of the run script): a
# stem's files are searched in this order, first file to provide a timestamp
# wins. A dataset preset may pin its own list (`data_dirs = [...]`, see
# _dataset_data_dirs) to run a stem over ONE dir's files only.
ENGINE_DEFAULT_DATA_DIRS = ["data", "data/historical"]


def _stem_files(stem: str, data_dirs: list[Path]) -> list[Path]:
    """The parquets the engine loads for a source `stem` across `data_dirs`.

    Mirrors backtest-engine data.rs files_for_stem: `<dir>/<stem>_1m.parquet`
    plus the dated shards `<dir>/<stem>_1m_*.parquet`, dirs in order, each
    path once. So a stem under data/historical alone is exactly its archive
    shards, which is what a dataset's `data_dirs` pin is for.
    """
    out: list[Path] = []
    seen: set[Path] = set()
    for d in data_dirs:
        if not d.is_dir():
            continue
        main = d / f"{stem}_1m.parquet"
        cands = ([main] if main.exists() else []) + sorted(d.glob(f"{stem}_1m_*.parquet"))
        for c in cands:
            if c not in seen:
                seen.add(c)
                out.append(c)
    return out


def _files_range(paths: list[Path]) -> tuple[datetime, datetime] | None:
    mins: list[datetime] = []
    maxs: list[datetime] = []
    for path in paths:
        df = pl.read_parquet(path, columns=["timestamp"])
        if df.height:
            mins.append(df["timestamp"].min())
            maxs.append(df["timestamp"].max())
    if not mins:
        return None
    return min(mins), max(maxs)


def _asset_range(asset: str, data_dirs: list[Path] | None = None) -> tuple[datetime, datetime] | None:
    """(min, max) timestamp of `asset`'s candles.

    Default: data/<asset>_1m.parquet alone — the viz's ranging view of a stem,
    deliberately NOT the engine's glob: data/historical/ holds dated archive
    shards for the same stems (NQ back to 2019, GC to 2010) and including them
    would silently turn every preset's default window into the archive's.
    With `data_dirs` (a dataset's pinned dirs) span every file the engine will
    load for the stem there, shards included.
    """
    if data_dirs is not None:
        return _files_range(_stem_files(asset, data_dirs))
    path = DATA_DIR / f"{asset}_1m.parquet"
    if not path.exists():
        return None
    return _files_range([path])


def _asset_range_for(
    asset: str, dataset_sources: dict, data_dirs: list[Path] | None = None,
) -> tuple[datetime, datetime] | None:
    """(min, max) timestamp for `asset` under the selected dataset.

    `dataset_sources` is {asset: {files, scale, offset}} from
    _read_dataset_sources. When the dataset redirects the asset to donor file
    stem(s), span the union of those stems' ranges (matching the loader's
    splice), in the dataset's pinned `data_dirs` when it has them. Otherwise
    fall back to the live data/<asset>_1m.parquet, plus the hardcoded
    historical donor splice the rust backtester applies to live runs.
    """
    src = dataset_sources.get(asset)
    stems = src.get("files") if src else None
    if stems:
        mins: list[datetime] = []
        maxs: list[datetime] = []
        for stem in stems:
            r = _asset_range(stem, data_dirs)
            if r is not None:
                mins.append(r[0])
                maxs.append(r[1])
        if not mins:
            return None
        return min(mins), max(maxs)
    r = _asset_range(asset)
    if r is None:
        return None
    asset_min, asset_max = r
    donor = HISTORICAL_DONORS.get(asset)
    if donor:
        dr = _asset_range(donor)
        if dr is not None:
            asset_min = min(asset_min, dr[0])
    return asset_min, asset_max


def _backed_assets(strategy: str, dataset_sources: dict) -> list[str] | None:
    """The strategy's assets that `dataset_sources` backs, or None to keep the
    default asset list (a preset with no asset list, or none of its assets backed —
    source-only semantics drop those from the run anyway)."""
    assets = list(_read_strategy_assets_sources(strategy)["assets"])
    backed = [a for a in assets if a in dataset_sources]
    return backed or None


def _local_data_range(
    dataset_sources: dict | None = None, assets: list[str] | None = None,
    data_dirs: list[Path] | None = None,
) -> tuple[date | None, date | None]:
    """Return (earliest, latest) date covered by ALL trader assets locally.

    Earliest = max of each asset's min timestamp (need every asset present);
    Latest   = min of each asset's max timestamp (need data on every asset).
    `dataset_sources` redirects assets to donor files so the range reflects the
    selected dataset, not just the live parquets. `assets` overrides the asset
    universe (default TRADER_ASSETS) — pass the strategy's own asset list when
    ranging its own [[source]] files, which may cover assets the
    default would silently drop. `data_dirs` is the
    dataset's pinned candle dirs (None = the viz default, see _asset_range).
    """
    dataset_sources = dataset_sources or {}
    mins: list[datetime] = []
    maxs: list[datetime] = []
    for asset in (assets or TRADER_ASSETS):
        # Source-only semantics: a dataset with [[source]] overrides is the
        # complete asset universe — undeclared assets don't run, so they must
        # not clamp/extend the range.
        if dataset_sources and asset not in dataset_sources:
            continue
        r = _asset_range_for(asset, dataset_sources, data_dirs)
        if r is None:
            continue
        mins.append(r[0])
        maxs.append(r[1])
    if not mins or not maxs:
        return None, None
    return max(mins).date(), min(maxs).date()


def _engine_dirs(data_dirs: list[Path] | None) -> list[Path]:
    """The dirs the engine searches for a source stem: the dataset's pinned
    ones, else its defaults (data, then the dated archive shards in
    data/historical). The "Max history" span is ranged over these, so it is
    everything a run can load, not the live parquet alone."""
    return data_dirs or [DATA_DIR] + [DATA_DIR / Path(d).name for d in ENGINE_DEFAULT_DATA_DIRS[1:]]


def _local_data_range_union(
    dataset_sources: dict | None = None, assets: list[str] | None = None,
    data_dirs: list[Path] | None = None,
) -> tuple[date | None, date | None]:
    """Return (earliest, latest) spanning the FULL history of ANY trader asset.

    Unlike _local_data_range (the intersection where every asset has data, used
    as the conservative default), this is the union: earliest min over all assets
    → latest max over all assets. Picking it runs each asset over its own whole
    file — matching a no-date CLI backtest — at the cost of assets being absent
    for stretches where they have no data (which the engine simply skips).
    `dataset_sources` redirects assets to donor files and `assets` overrides
    the asset universe (see _local_data_range).
    """
    dataset_sources = dataset_sources or {}
    mins: list[datetime] = []
    maxs: list[datetime] = []
    for asset in (assets or TRADER_ASSETS):
        # Source-only semantics: undeclared assets don't run (see
        # _local_data_range) — exclude them from the union too.
        if dataset_sources and asset not in dataset_sources:
            continue
        r = _asset_range_for(asset, dataset_sources, data_dirs)
        if r is None:
            continue
        mins.append(r[0])
        maxs.append(r[1])
    if not mins or not maxs:
        return None, None
    return min(mins).date(), max(maxs).date()


# How far behind the collector's own clock a trader asset's last candle may be
# before we call the local data "incomplete". The collector writes 1m candles
# with latency; a run launched before it has caught up silently drops the
# just-formed trades on the lagging asset. We
# flag that rather than let the backtest look authoritative while missing the
# tail. NOTE: interior 1m gaps are NOT used — for thin assets/hours (e.g. metals
# overnight) a no-trade minute produces no candle, so scattered 1m gaps are
# normal liquidity, indistinguishable from lag. Trailing coverage vs. the
# collector clock is the reliable signal.
FRESHNESS_LAG_TOLERANCE = timedelta(minutes=5)
# Filename of the collector's state (single-writer freshness beacon), synced by
# sync-data.sh. Resolved against DATA_DIR at call time so tests can repoint it.
COLLECTOR_STATE_NAME = ".collector.state.json"


def _collector_now() -> datetime | None:
    """Wall-clock 'now' from the collector's own state file (`_updated`).

    The collector is the single writer; its `_updated` is when it last ran, i.e.
    the freshest wall-clock the local data can possibly reflect. Using it (rather
    than the server's clock) means a stale rsync is judged against the collector,
    not against real time the rsync never reached. Returned as naive UTC to match
    the parquet timestamps; None if the file is absent/unparseable.
    """
    try:
        with (DATA_DIR / COLLECTOR_STATE_NAME).open() as f:
            updated = json.load(f).get("_updated")
        if not updated:
            return None
        # aware ISO timestamp → naive UTC
        return datetime.fromisoformat(updated).astimezone(UTC).replace(tzinfo=None)
    except (OSError, ValueError, KeyError):
        return None


def _data_freshness() -> dict:
    """Per-trader-asset trailing coverage freshness from the live parquets.

    Returns a dict the range/status endpoints embed so the UI can warn when a
    "Run backtest" would be missing recent candles. Each trader asset's last
    candle is compared to the collector's own clock (`_collector_now`); an asset
    whose newest candle is > FRESHNESS_LAG_TOLERANCE behind that clock hasn't
    been backfilled to the present, so a run will omit its just-formed trades.

    Timestamps are naive UTC (matching the parquets). `stale` = any asset behind
    or absent. When stale, `worst_last` is the min last-candle timestamp — the
    point past which the backtest cannot be trusted to have seen every trade.
    """
    if not TRADER_ASSETS:  # no asset is expected to be kept up to date
        return {"stale": False, "reason": None, "assets": {}}
    now = _collector_now()
    # No collector clock ⇒ fall back to the freshest local candle as the frontier
    # (still catches an asset lagging the others, just not absolute wall-clock lag).
    per: dict[str, dict] = {}
    lasts: list[datetime] = []
    for asset in TRADER_ASSETS:
        path = DATA_DIR / f"{asset}_1m.parquet"
        if not path.exists():
            per[asset] = {"present": False}
            continue
        df = pl.read_parquet(path, columns=["timestamp"])
        if df.height == 0:
            per[asset] = {"present": False}
            continue
        last = df["timestamp"].max()
        lasts.append(last)
        per[asset] = {"present": True, "last": last}
    if not lasts:
        return {"stale": True, "reason": "no local data", "assets": per}
    frontier = now if now is not None else max(lasts)
    stale = False
    reasons: list[str] = []
    for asset, info in per.items():
        if not info.get("present"):
            stale = True
            reasons.append(f"{asset}: no data")
            continue
        lag = frontier - info["last"]
        info["lag_minutes"] = int(lag.total_seconds() // 60)
        if lag > FRESHNESS_LAG_TOLERANCE:
            stale = True
            reasons.append(f"{asset}: {info['lag_minutes']}m behind")
    return {
        "stale": stale,
        "reason": "; ".join(reasons) if reasons else "",
        "frontier": frontier.isoformat(),
        "collector_clock": now.isoformat() if now is not None else None,
        # Min last-candle: a run's --to should not claim coverage past this.
        "worst_last": min(lasts).isoformat(),
        "assets": {
            a: {
                **{k: v for k, v in info.items() if k != "last"},
                "last": info["last"].isoformat() if info.get("last") else None,
            }
            for a, info in per.items()
        },
    }


def _read_strategy_assets_sources(name: str) -> dict:
    """Parse a strategy preset → {assets: [...], sources: {asset: {...}}}.

    Resolves one level of `base` inheritance (matching the rust loader): a
    child's `assets`/`[[source]]` override the base's wholesale. This lets the
    UI seed its source editor from the SELECTED strategy's own assets + declared
    donor mappings, instead of only the last run's embedded `sources`.
    """
    import tomllib

    def _load(p: Path) -> dict:
        try:
            with p.open("rb") as f:
                return tomllib.load(f)
        except (OSError, tomllib.TOMLDecodeError):
            return {}

    path = STRATEGY_DIR / name
    if not path.exists():
        return {"assets": [], "sources": {}}
    doc = _load(path)
    base_doc = {}
    base_rel = doc.get("base")
    if base_rel:
        base_doc = _load(path.parent / base_rel)

    assets = doc.get("assets") or base_doc.get("assets") or []
    raw_sources = doc.get("source") or base_doc.get("source") or []
    sources = {
        s["asset"]: {
            "files": s.get("files", []),
            "scale": float(s.get("scale", 1.0)),
            "offset": float(s.get("offset", 0.0)),
        }
        for s in raw_sources if "asset" in s
    }
    return {"assets": assets, "sources": sources}


def _picker_allowlist() -> list[str] | None:
    """Ordered preset names from <root>/_picker.toml, or None when there is no
    readable allowlist (then every preset is listed). Duplicates collapse to
    their first position."""
    import tomllib

    path = STRATEGY_DIR / PICKER_ALLOWLIST_NAME
    if not path.exists():
        return None
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        logger.warning("unreadable picker allowlist %s; listing every preset", path)
        return None
    names = doc.get("presets")
    if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
        logger.warning("picker allowlist %s has no `presets` string list; listing every preset", path)
        return None
    return list(dict.fromkeys(names))


def _list_strategies(all_presets: bool = False) -> list[str]:
    """Strategy preset names under the strategies root, as "<dir>/<file>.toml".

    One directory per strategy (the repo convention); fill/, datasets/ and
    tools/ are not strategies, and underscore-prefixed files (the UI's own
    session child, labels, the picker allowlist) are never listed.

    With an allowlist (_picker.toml) only its presets are returned, in its
    order — that is what the picker shows. `all_presets=True` ignores the
    allowlist: the run endpoint validates against the full set, so a hidden
    preset is still runnable by name. Allowlist names with no file on disk
    are dropped (and logged), never invented.
    """
    if not STRATEGY_DIR.exists():
        return []
    found = []
    for p in list(STRATEGY_DIR.glob("*.toml")) + list(STRATEGY_DIR.glob("*/*.toml")):
        if p.parent != STRATEGY_DIR and (
            p.parent.name in _NON_STRATEGY_DIRS or p.parent.name.startswith(".")
        ):
            continue
        if p.name.startswith("_"):
            continue
        found.append(p.relative_to(STRATEGY_DIR).as_posix())
    found.sort()
    if all_presets:
        return found
    allow = _picker_allowlist()
    if allow is None:
        return found
    present = set(found)
    missing = [n for n in allow if n not in present]
    if missing:
        logger.warning(
            "picker allowlist %s names presets not on disk: %s",
            STRATEGY_DIR / PICKER_ALLOWLIST_NAME, ", ".join(missing),
        )
    return [n for n in allow if n in present]


def _list_datasets() -> list[str]:
    """Available dataset preset filenames (e.g. ['donor.toml', 'local.toml'])."""
    if not DATASET_DIR.exists():
        return []
    return sorted(p.name for p in DATASET_DIR.glob("*.toml") if not p.name.startswith("_"))


def _dataset_stem_labels() -> dict[str, list[str]]:
    """{short_name: sorted stems} from config/datasets/_labels.toml.

    The registry names the dataset axis for standalone runs of strategies that
    carry their own [[source]] tables (see the file's header). Underscore
    prefix keeps it out of _list_datasets, so a name here is a LABEL only —
    never a pickable dataset. Missing/unparseable file or malformed entries
    degrade to no labels (the stems-join fallback still applies).
    """
    import tomllib

    try:
        with (DATASET_DIR / "_labels.toml").open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return {}
    out: dict[str, list[str]] = {}
    for name, body in doc.items():
        stems = body.get("stems") if isinstance(body, dict) else None
        if (isinstance(stems, list) and stems
                and all(isinstance(s, str) and s for s in stems)):
            out[name] = sorted(stems)
    return out


def _label_for_stems(stems: set[str] | list[str]) -> str | None:
    """Registry short name whose stem set exactly matches `stems`, or None."""
    target = sorted(stems)
    for name, reg_stems in _dataset_stem_labels().items():
        if reg_stems == target:
            return name
    return None


def _list_fills() -> list[str]:
    """Available fill-lens preset filenames (e.g. ['legacy_phantom.toml', ...])."""
    if not FILL_DIR.exists():
        return []
    return sorted(p.name for p in FILL_DIR.glob("*.toml") if not p.name.startswith("_"))


def _preset_description(path: Path, cap: int = 200) -> str:
    """Short human description from a preset's leading `#` comment block.

    Reads the file's first run of non-empty `#` lines (the block at the very
    top), strips the leading `#`/whitespace, joins them into one sentence, and
    caps at ~`cap` chars so the UI can show what each preset means. Returns "" if
    the file is missing/unreadable or has no leading comment.
    """
    try:
        lines = path.read_text().splitlines()
    except OSError:
        return ""
    parts: list[str] = []
    started = False
    for raw in lines:
        stripped = raw.strip()
        if stripped.startswith("#"):
            started = True
            text = stripped.lstrip("#").strip()
            if text:
                parts.append(text)
            elif parts:
                # Blank `#` line after some content ends the leading block.
                break
        elif started:
            # First non-comment line ends the leading block.
            break
        elif not stripped:
            continue
        else:
            # File starts with non-comment content — no leading block.
            break
    desc = " ".join(parts)
    if len(desc) > cap:
        desc = desc[: cap - 1].rstrip() + "…"
    return desc


def _presets_with_desc(names: list[str], directory: Path) -> list[dict]:
    """[{name, desc}] for each preset filename in `directory`."""
    return [
        {"name": name, "desc": _preset_description(directory / name)}
        for name in names
    ]


def _is_feed_extension(src: dict) -> bool:
    """A `[[source]]` whose first file is the asset's own feed, e.g.
    `ES = ["ES", "SPX_CFD"]`: the asset's parquet with older donor history spliced
    behind it. That is the default feed made
    longer, not a re-mapping onto a different instrument, so a dataset that
    re-backs the asset replaces it exactly as it replaces any default feed.
    Only re-mappings (`SPX_CFD = ["ES"]`) are a strategy+data
    pairing the dataset axis must not silently discard."""
    files = src.get("files") or []
    return bool(files) and files[0] == src.get("asset")


def _strategy_constraints(name: str) -> dict:
    """A strategy preset's dataset-axis constraints → {requires_dataset, own_sources}.

    Two independent guards against a meaningless strategy×dataset pairing:

    * `requires_dataset` — the preset's optional `[viz]` table names the only
      datasets its numbers mean anything on (a result graded on futures
      contracts says nothing about the same rules on a CFD feed).
      DECLARED, so it expresses intent the file structure can't.
    * `own_sources` — the preset carries its own `[[source]]` tables, ITS OWN
      OR ITS BASE'S. This one is STRUCTURAL and needs no annotation:
      `_write_ui_strategy` copies only `engine`/`assets`/`[strategy]` when
      composing, so the preset's own sources are SILENTLY DROPPED in favour of
      the dataset's. Such a preset is already a complete strategy+data pairing
      and must run standalone (a dataset that contributes no sources) or
      not at all.

      Inherited sources count too. A child preset that declares none of its
      own but inherits four through `base` would otherwise read as
      own_sources=False and pair with a dataset that replaces them, putting
      its assets on a feed it was never graded on. `base` resolves one level,
      matching the rust loader and `_read_strategy_assets_sources`.
    The engine ignores `[viz]` entirely (accepted past `deny_unknown_fields` in
    strategy_config.rs purely so these presets still load).
    """
    import tomllib

    path = STRATEGY_DIR / name
    if not path.exists():
        return {"requires_dataset": [], "own_sources": False}
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return {"requires_dataset": [], "own_sources": False}
    viz = doc.get("viz")
    req: list[str] = []
    if isinstance(viz, dict):
        raw = viz.get("requires_dataset") or []
        if isinstance(raw, str):
            raw = [raw]
        # Normalise to ".toml" so the UI/endpoint can compare against dataset
        # filenames however the preset spelled them.
        req = [
            (r if r.endswith(".toml") else f"{r}.toml")
            for r in raw if isinstance(r, str) and r
        ]
    # Sources inherited through `base` are the preset's own as far as the
    # compose step is concerned — they get dropped just the same.
    raw = doc.get("source") or []
    base_rel = doc.get("base")
    if not raw and isinstance(base_rel, str) and base_rel:
        try:
            with (path.parent / base_rel).open("rb") as f:
                raw = tomllib.load(f).get("source") or []
        except (OSError, tomllib.TOMLDecodeError):
            raw = []
    own_sources = any(not _is_feed_extension(s) for s in raw if isinstance(s, dict))
    return {
        "requires_dataset": req,
        "own_sources": own_sources,
    }


def _strategy_viz_fill(name: str) -> str | None:
    """The strategy preset's `[viz] fill` annotation (its pinned lens), or None.

    A preset's published numbers were graded under ONE fill lens, and the
    lens is not interchangeable across strategy families: a lens with another
    entry style or stop slippage misprices the same trade list. So the preset declares its canonical lens and
    the viz uses it whenever the caller has not named one — instead of the
    global DEFAULT_FILL. An explicit choice
    (payload, deep link, picker) still wins; see the run endpoint.

    Normalised to a `.toml` filename however the preset spelled it. Garbage
    values read as unpinned. NOT inherited through `base = ...`: each preset
    that wants a pin declares it (same as `requires_dataset`).
    """
    import tomllib

    path = STRATEGY_DIR / name
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    viz = doc.get("viz")
    if not isinstance(viz, dict):
        return None
    raw = viz.get("fill")
    if not isinstance(raw, str) or not raw.strip():
        return None
    raw = raw.strip()
    return raw if raw.endswith(".toml") else f"{raw}.toml"


def _strategy_viz_warmup(name: str) -> int:
    """The strategy preset's `[viz] warmup_days` annotation, or 0.

    Warmup depth is part of a preset's published setup — every trade depends on
    the state the engine starts from — so the preset declares it. Unannotated
    presets get the binary's full-history default. Garbage values
    are treated as unannotated rather than failing the run.
    """
    import tomllib

    path = STRATEGY_DIR / name
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return 0
    viz = doc.get("viz")
    if not isinstance(viz, dict):
        return 0
    raw = viz.get("warmup_days")
    try:
        days = int(raw)
    except (TypeError, ValueError):
        return 0
    return max(0, days)


def _strategy_viz_window(name: str) -> dict | None:
    """The strategy preset's `[viz] from` / `[viz] to` default window, or None.

    Datasets are named by what their data IS and compose with any strategy,
    so a strategy that wants a particular date range by default (its reference
    window) declares it here, not through a purpose-named dataset. It is a
    DEFAULT: the caller's dates (payload, deep link, the picker's inputs) win, and the
    UI clamps it to the selected dataset's range. Either bound may be absent.
    Values are ISO dates (quoted strings or TOML dates); garbage is ignored.
    """
    import tomllib

    path = STRATEGY_DIR / name
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    viz = doc.get("viz")
    if not isinstance(viz, dict):
        return None
    out: dict[str, str] = {}
    for key in ("from", "to"):
        raw = viz.get(key)
        if isinstance(raw, date):
            out[key] = raw.isoformat()
        elif isinstance(raw, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw.strip()):
            out[key] = raw.strip()
    return out or None


# A strategy that fits a model on an expanding sample drifts, over a long
# continuous replay, away from any state a restarted instance reaches: a restart
# re-warms `warmup_days` of history. So a long window on a warmup-annotated
# preset runs as stitched year segments, each re-warmed `[viz] warmup_days`
# before its start, and every year of the chart is then the same object as a
# separate run of that year.
def _strategy_viz_rewarm(name: str) -> bool:
    """The strategy preset's `[viz] rewarm` (default true): whether a window
    longer than a year is split into re-warmed yearly segments.

    The split exists for presets whose published numbers come from separate
    year-long runs, each with its own warmup. A preset whose reference is one
    continuous run with a fixed warmup declares
    `rewarm = false` so `warmup_days` sets the warmup without the
    split changing the boundary trades and the roll-adjust state.
    """
    import tomllib

    path = STRATEGY_DIR / name
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return True
    viz = doc.get("viz")
    if not isinstance(viz, dict):
        return True
    raw = viz.get("rewarm", True)
    return raw is not False


_REWARM_MAX_CONTINUOUS_DAYS = 366


def _anniversary(d: date, years: int) -> date:
    """`d` shifted by whole years (Feb 29 falls back to Feb 28)."""
    try:
        return d.replace(year=d.year + years)
    except ValueError:
        return d.replace(year=d.year + years, day=28)


def _safe_revision(strategy: str, fill: str, dataset: str) -> dict:
    """Engine binary + strategy file hashes for the meta file; {} on failure."""
    try:
        return _run_revision(REPO_ROOT, STRATEGY_DIR / strategy, FILL_DIR / fill,
                             DATASET_DIR / dataset)
    except Exception:
        logger.exception("could not hash the run's revision")
        return {}


def _file_sha256(path: Path) -> str:
    import hashlib
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# The engine keeps each run's report and returns it, without replaying, for a
# later run made from the same inputs (backtest-engine `replay --cache-dir`:
# the engine binary, arguments, every config and script file the run read,
# and the candles it loaded). The viz only says where: BACKTEST_CACHE_DIR from
# its own environment, else this dir beside the sidecar. An engine that
# predates the cache ignores the variable and replays every time.
BT_CACHE_DIRNAME = "backtest_cache"
# What the engine prints on stderr when it returned a kept report.
BT_REUSED_MARKER = "Reused kept result"


def _rewarm_segments(from_str: str, to_str: str, warmup_days: int) -> list[tuple[str, str]]:
    """Split [from, to] into re-warmed yearly segments, or keep it whole.

    Segmentation only applies when the preset declares a viz warmup (its
    published numbers are band-scoped) AND the window exceeds a band year.
    Boundaries fall on anniversaries of `from`, and `--to` is inclusive in the
    replay binary, so each segment ends the day before the next one starts —
    contiguous, no double-counted boundary day. Unparseable dates degrade to a
    single un-split run (the binary rejects them with its own error).
    """
    try:
        d0 = date.fromisoformat(from_str)
        d1 = date.fromisoformat(to_str)
    except ValueError:
        return [(from_str, to_str)]
    if warmup_days <= 0 or (d1 - d0).days <= _REWARM_MAX_CONTINUOUS_DAYS:
        return [(from_str, to_str)]
    segs: list[tuple[str, str]] = []
    k = 0
    while True:
        s = _anniversary(d0, k)
        e = _anniversary(d0, k + 1) - timedelta(days=1)
        if e >= d1:
            segs.append((s.isoformat(), d1.isoformat()))
            return segs
        segs.append((s.isoformat(), e.isoformat()))
        k += 1


def _sum_int_tree(docs: list, node: object) -> object:
    """Sum a nested dict-of-(dict-of-)ints across parallel structures.

    `node` is the first doc's subtree; `docs` are the parallel subtrees from
    every segment (missing keys count as 0). Non-numeric leaves keep the first
    doc's value.
    """
    if isinstance(node, dict):
        keys: list = []
        for d in docs:
            if isinstance(d, dict):
                keys.extend(k for k in d if k not in keys)
        return {
            k: _sum_int_tree(
                [d.get(k) for d in docs if isinstance(d, dict)],
                next((d[k] for d in docs if isinstance(d, dict) and k in d), None),
            )
            for k in keys
        }
    if isinstance(node, (int, float)) and not isinstance(node, bool):
        return sum(d for d in docs if isinstance(d, (int, float)) and not isinstance(d, bool))
    return node


def _merge_backtest_sidecars(docs: list[dict]) -> dict:
    """Stitch per-segment sidecars into one document for the UI.

    Static config fields (sources, label, rr_target, ...) come from the first
    segment; trades/intervals concatenate; counters and R totals sum; win_rate
    and expectancy are recomputed from the merged counters.
    """
    if len(docs) == 1:
        return docs[0]
    out = dict(docs[0])
    out["trades"] = sorted(
        (t for d in docs for t in d.get("trades") or []),
        key=lambda t: t.get("opened_at") or "",
    )
    out["resting_intervals"] = [
        iv for d in docs for iv in d.get("resting_intervals") or []
    ]
    for k in (
        "total_r_pnl", "gross_r_pnl", "total_fees", "wins", "losses",
        "inconclusive", "opportunities_seen", "opportunities_taken",
        "trades_decided",
    ):
        out[k] = sum(d.get(k) or 0 for d in docs)
    for k in ("by_asset", "by_signal_type", "hybrid_fill_paths"):
        if isinstance(out.get(k), dict):
            out[k] = _sum_int_tree([d.get(k) for d in docs], out[k])
    decided = out.get("trades_decided") or 0
    graded = (out.get("wins") or 0) + (out.get("losses") or 0)
    out["win_rate"] = (100.0 * (out.get("wins") or 0) / graded) if graded else 0.0
    if decided:
        out["expectancy"] = (
            sum((d.get("expectancy") or 0.0) * (d.get("trades_decided") or 0) for d in docs)
            / decided
        )
    return out


def _dataset_conflict(strategy: str, dataset: str) -> str | None:
    """Why `strategy` must not run on `dataset`, or None when the pair is valid.

    The single source of truth for the pairing rule — used by the run endpoint
    to reject, and exposed via /api/sources so the UI can pin the picker the
    same way. `live` (or any dataset contributing no [[source]]) is always a
    valid partner for a source-carrying strategy: nothing is dropped, the
    preset runs exactly as written.
    """
    c = _strategy_constraints(strategy)
    # A dataset bringing its own instruments replaces the strategy's asset
    # list, so the strategy's own [[source]] tables back assets that are not
    # in the run: nothing is discarded unless the two lists overlap.
    ds_assets = _instrument_assets(strategy, dataset)
    own_overlap = bool(ds_assets) and bool(
        set(ds_assets) & set(_read_strategy_assets_sources(strategy)["sources"])
    )
    if c["own_sources"] and _read_dataset_sources(dataset) and (not ds_assets or own_overlap):
        return (
            f"{strategy} declares its own [[source]] tables, so pairing it with "
            f"dataset {dataset} (which also declares sources) would SILENTLY "
            f"DISCARD the strategy's own data mapping and grade its parameters "
            f"on {dataset}'s feed instead. Run it against the 'live' dataset "
            f"(it is self-contained), or use a source-free twin of the preset."
        )
    req = c["requires_dataset"]
    if req and dataset not in req:
        return (
            f"{strategy} is only meaningful on dataset(s) {', '.join(req)} — its "
            f"published result was measured there. Running it on {dataset} "
            f"produces a number unrelated to that baseline."
        )
    return None


def _strategy_presets_with_desc(names: list[str]) -> list[dict]:
    """Strategy presets as [{name, desc, requires_dataset, own_sources, fill, window}].

    The two constraint fields let the UI pin the dataset axis exactly as it
    already does for the tick fill lens (see `_fill_presets_with_desc`), rather
    than the user discovering the mismatch in a silently-wrong result. `fill`
    is the preset's pinned lens (`[viz] fill`, see `_strategy_viz_fill`) or
    null; the UI selects it whenever the user / deep link has not named one.
    `window` is the preset's default date range (`[viz] from/to`, see
    `_strategy_viz_window`) or null; the UI seeds the date inputs with it.
    """
    out = []
    for name in names:
        c = _strategy_constraints(name)
        out.append({
            "name": name,
            "desc": _preset_description(STRATEGY_DIR / name),
            "requires_dataset": c["requires_dataset"],
            "own_sources": c["own_sources"],
            "fill": _strategy_viz_fill(name),
            # no window of its own: the design range of the strategies' split.toml
            # (window_design tells the page it is that default, which the
            # "Max history" toggle overrides; a preset's own window it does not)
            "window": _strategy_viz_window(name) or design_window(STRATEGY_DIR),
            "window_design": not _strategy_viz_window(name),
        })
    return out


def _sourceless_datasets(names: list[str]) -> list[str]:
    """Datasets contributing no `[[source]]` tables (e.g. live, transplant).

    These are the only valid partners for a strategy that carries its own
    sources: with nothing to append, `_write_ui_strategy` is skipped entirely
    and the preset runs exactly as written. The UI uses this to pin the picker.
    """
    return [n for n in names if not _read_dataset_sources(n)]


def _fill_presets_with_desc(names: list[str]) -> list[dict]:
    """Fill presets as [{name, desc, tick}]. `tick` flags the tick-resolution
    lens, which derives its tick archive from each asset's candle source stem and
    so ONLY has data under the `tick_dataset` of the settings — any other dataset silently
    falls back to OHLC for every bar. The UI uses `tick` to pin the dataset."""
    return [
        {
            "name": name,
            "desc": _preset_description(FILL_DIR / name),
            "tick": _fill_is_tick(name),
        }
        for name in names
    ]


def _read_dataset_sources(name: str) -> dict:
    """Parse a dataset preset's `[[source]]` tables → {asset: {files, scale, offset}}.

    Datasets are flat source-only files (no `base`). "live" (no [[source]])
    returns {} → every asset loads its own data/<asset>_1m.parquet.
    """
    import tomllib

    # Accept both "donor" and "donor.toml" so callers (UI passes ".toml", the
    # timing estimator may pass a bare stem) resolve to the same preset.
    if not name.endswith(".toml"):
        name = f"{name}.toml"
    path = DATASET_DIR / name
    if not path.exists():
        return {}
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return {}
    return {
        s["asset"]: {
            "files": s.get("files", []),
            "scale": float(s.get("scale", 1.0)),
            "offset": float(s.get("offset", 0.0)),
        }
        for s in (doc.get("source") or []) if "asset" in s
    }


def _read_dataset_assets(name: str) -> list[str] | None:
    """A dataset's own instrument list (`assets = [...]`), or None.

    Most datasets are source-only: they re-back the STRATEGY's assets and drop
    the ones they don't map. A dataset that declares `assets` instead brings
    its own instruments and the run trades
    those with the strategy's rules, in place of the strategy's asset list.
    """
    import tomllib

    if not name.endswith(".toml"):
        name = f"{name}.toml"
    path = DATASET_DIR / name
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    assets = doc.get("assets")
    if not isinstance(assets, list) or not assets or not all(isinstance(a, str) for a in assets):
        return None
    return list(dict.fromkeys(assets))


def _instrument_assets(strategy: str, dataset: str) -> list[str] | None:
    """The instruments a dataset brings in place of the strategy's assets, or
    None when the run keeps the strategy's own list.

    A dataset that declares `assets` always brings its own. A
    source-only dataset that backs NONE of the strategy's assets brings the
    assets it does map: keeping the strategy's list, none of it backed, would
    trade nothing."""
    declared = _read_dataset_assets(dataset)
    if declared:
        return declared
    sources = _read_dataset_sources(dataset)
    if not sources:
        return None
    own = _read_strategy_assets_sources(strategy)["assets"]
    if own and not any(a in sources for a in own):
        return list(sources)
    return None


def _run_assets(strategy: str, dataset: str, dataset_sources: dict) -> list[str] | None:
    """The assets a strategy x dataset run trades: the instruments the dataset
    brings (see _instrument_assets), else the strategy's assets it backs."""
    return _instrument_assets(strategy, dataset) or _backed_assets(strategy, dataset_sources)


def _plan_assets(strategy: str, dataset: str, dataset_sources: dict) -> list[str]:
    """Every asset a strategy x dataset run trades when none is switched off:
    what the dataset brings or backs (see _run_assets), else the strategy's
    own list. Empty when the preset names no assets (the engine then runs
    whatever parquets it finds)."""
    run = _run_assets(strategy, dataset, dataset_sources) if dataset_sources else None
    return list(run or _read_strategy_assets_sources(strategy)["assets"])


def _asset_subset(requested, full: list[str]) -> list[str] | None | str:
    """Validate a run request's `assets` against the run's full list.

    Returns None when the request keeps every asset, the kept assets (in the
    run's own order) when it drops some, or an error string."""
    if requested is None:
        return None
    if (not isinstance(requested, list) or not requested
            or not all(isinstance(a, str) for a in requested)):
        return "assets must be a non-empty list of asset names"
    unknown = [a for a in requested if a not in full]
    if unknown:
        return (f"not assets of this run: {', '.join(unknown)} "
                f"(it trades {', '.join(full) or 'no declared assets'})")
    kept = [a for a in full if a in requested]
    return kept if len(kept) < len(full) else None


def _dataset_contracts(name: str) -> list[dict]:
    """A dataset's `[[contract]]` tables (flat per-contract fee specs), or [].

    The public engine has no built-in contract table, so a dataset that maps
    assets onto CME parquets carries the specs itself; _write_ui_strategy
    copies them into the composed child preset.
    """
    import tomllib

    if not name.endswith(".toml"):
        name = f"{name}.toml"
    path = DATASET_DIR / name
    if not path.exists():
        return []
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return []
    out = []
    for c in doc.get("contract") or []:
        if isinstance(c, dict) and "asset" in c and "point_value" in c and "round_turn" in c:
            out.append(c)
    return out


def _merge_contracts(own: list, dataset: list | None) -> dict[str, dict]:
    """A run's `[[contract]]` tables by asset: the strategy's own, overlaid
    key by key with the dataset's (the dataset wins where both name a key)."""
    merged = {c["asset"]: dict(c) for c in own if isinstance(c, dict) and "asset" in c}
    for c in dataset or []:
        merged[c["asset"]] = {**merged.get(c["asset"], {}), **c}
    return merged


def _run_contract_specs(strategy: str, dataset: str | None) -> dict[str, dict]:
    """The contract specs a strategy x dataset run is sized with:
    {asset: {point_value, round_turn, micro: {point_value, round_turn} | None}}.

    The same tables _write_ui_strategy hands the engine: the strategy's own
    (or its base's), overlaid with the dataset's when the dataset carries
    sources. Empty when the preset cannot be read."""
    import tomllib

    try:
        with (STRATEGY_DIR / strategy).open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return {}
    base_doc: dict = {}
    if doc.get("base"):
        try:
            with ((STRATEGY_DIR / strategy).parent / doc["base"]).open("rb") as f:
                base_doc = tomllib.load(f)
        except (OSError, tomllib.TOMLDecodeError):
            base_doc = {}
    ds = _dataset_contracts(dataset) if dataset and _read_dataset_sources(dataset) else []
    out: dict[str, dict] = {}
    for asset, c in _merge_contracts(doc.get("contract") or base_doc.get("contract") or [], ds).items():
        try:
            spec = {"point_value": float(c["point_value"]), "round_turn": float(c["round_turn"]),
                    "micro": None}
            micro = c.get("micro")
            if isinstance(micro, dict):
                spec["micro"] = {"point_value": float(micro["point_value"]),
                                 "round_turn": float(micro["round_turn"])}
        except (KeyError, TypeError, ValueError):
            continue
        out[asset] = spec
    return out


def _dataset_account(name: str) -> dict | None:
    """A dataset's `[account]` table (size, risk_usd, products), or None.

    A futures dataset names the account a run on it trades through, so a
    strategy preset with no `[account]` of its own is still sized in whole
    contracts when composed with it. The engine refuses a run that declares
    contracts and no account.
    """
    import tomllib

    if not name.endswith(".toml"):
        name = f"{name}.toml"
    path = DATASET_DIR / name
    try:
        with path.open("rb") as f:
            acct = tomllib.load(f).get("account")
    except (OSError, tomllib.TOMLDecodeError):
        return None
    return acct if isinstance(acct, dict) else None


def _dataset_fee_schedule(name: str) -> str | None:
    """A dataset's top-level `fee_schedule` (venue fee model), or None.

    Datasets pin the fee model because the venue is a property of the DATA,
    not the strategy: a futures dataset must not be charged a spot venue's
    basis points. Propagated into the temp
    preset's [strategy] table by _write_ui_strategy.
    """
    import tomllib

    if not name.endswith(".toml"):
        name = f"{name}.toml"
    path = DATASET_DIR / name
    if not path.exists():
        return None
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    fs = doc.get("fee_schedule")
    return fs if isinstance(fs, str) and fs else None


def _dataset_data_dirs(name: str) -> list[Path] | None:
    """A dataset's top-level `data_dirs` (candle dirs the engine searches, in
    order, relative to the repo root), or None for the engine default.

    The engine globs a stem across every dir it is given (`<stem>_1m.parquet`
    plus dated `<stem>_1m_*.parquet` shards), so a stem alone cannot name ONE
    archive file when the same stem also has a live parquet in data/. Pinning
    the dirs is how a dataset does that: with ["data/historical"] a stem is
    exactly its archive shards. Threaded into the run as <prefix>_DATA_DIRS
    and into the viz's own ranging/preflight so both agree on the files.
    Missing/empty/malformed → None (the default dirs).
    """
    import tomllib

    if not name.endswith(".toml"):
        name = f"{name}.toml"
    path = DATASET_DIR / name
    if not path.exists():
        return None
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    dirs = doc.get("data_dirs")
    if not isinstance(dirs, list) or not dirs or not all(isinstance(d, str) and d for d in dirs):
        return None
    return [Path(d) for d in dirs]


def _dataset_transplant(name: str) -> dict | None:
    """A dataset's `[transplant]` table, or None for ordinary datasets.

    A transplant dataset declares NO [[source]] — the backtest detects on each
    asset's own feed — and instead names a
    `graded_on` dataset whose bars re-grade every trade's outcome after the
    run, via scripts/transplant_lens.py --emit-sidecar (detect on
    one feed, execute on the other). Returns {"graded_on": <dataset toml>, "fees": <mode>}.
    """
    import tomllib

    if not name.endswith(".toml"):
        name = f"{name}.toml"
    path = DATASET_DIR / name
    if not path.exists():
        return None
    try:
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    tbl = doc.get("transplant")
    if not isinstance(tbl, dict) or not tbl.get("graded_on"):
        return None
    return {
        "graded_on": str(tbl["graded_on"]),
        "fees": str(tbl.get("fees", "none")),
    }


def _parquet_rows(stem: str, data_dirs: list[Path] | None = None) -> int:
    """Row count of data/<stem>_1m.parquet without loading it (parquet metadata).

    The replay loads each asset's full file (warmup_days=0), so total rows across
    the run's source files ≈ the candle count that drives runtime. Reading just
    the metadata is cheap even for multi-million-row files. With `data_dirs`
    (a dataset's pinned dirs) sum every file the engine loads for the stem there.
    """
    paths = (_stem_files(stem, data_dirs) if data_dirs is not None
             else [DATA_DIR / f"{stem}_1m.parquet"])
    total = 0
    for path in paths:
        if not path.exists():
            continue
        try:
            import pyarrow.parquet as pq
            total += pq.ParquetFile(path).metadata.num_rows
        except Exception:
            try:
                total += pl.scan_parquet(path).select(pl.len()).collect().item()
            except Exception:
                pass
    return total


def _estimate_run_candles(strategy: str, dataset: str) -> int:
    """Total candles a UI backtest of (strategy × dataset) will load.

    A run loads each traded asset's source file(s) in full (warmup_days=0). For a
    dataset with [[source]] overrides the asset is redirected to its donor stems;
    otherwise it loads data/<asset>_1m.parquet (plus the hardcoded SP500 donor
    splice the backtester always applies). Sums rows over the strategy's assets.
    """
    info = _read_strategy_assets_sources(strategy)
    assets = info.get("assets") or TRADER_ASSETS
    sources = _read_dataset_sources(dataset)
    data_dirs = _dataset_data_dirs(dataset)
    total = 0
    for asset in assets:
        src = sources.get(asset)
        if src and src.get("files"):
            total += sum(_parquet_rows(stem, data_dirs) for stem in src["files"])
            continue
        # Source-only semantics: a dataset with [[source]] overrides is the
        # complete asset universe — an undeclared asset is dropped from the
        # run, not backed by its live parquet, so it loads zero candles.
        if sources:
            continue
        total += _parquet_rows(asset)
        donor = HISTORICAL_DONORS.get(asset)
        if donor:
            total += _parquet_rows(donor)
    return total


def _load_timing_model() -> dict | None:
    """Read the fitted timing model (config/backtest_timing.json), or None."""
    if not TIMING_MODEL_PATH.exists():
        return None
    try:
        with TIMING_MODEL_PATH.open() as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return None


# The tick fill lens loads and walks every raw trade print (tens of millions of
# ticks vs ~1M candles), so a tick-mode run is several times slower than the
# candle-only model predicts. Scale the ETA up so the progress bar doesn't fill
# and then sit waiting. A rough factor.
_TICK_LENS_ETA_MULT = 4.0


def _fill_is_tick(fill: str | None) -> bool:
    """True when the fill preset selects tick-resolution mode (entry_fill_mode=tick)."""
    if not fill:
        return False
    path = FILL_DIR / fill
    if not path.exists():
        return False
    try:
        import tomllib
        with path.open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return False
    return doc.get("fill", {}).get("entry_fill_mode") == "tick"


# Observed wall-times of completed UI runs, one entry per strategy preset
# (+"|tick" under a tick fill lens), overwritten by the latest successful run.
# Kept under data/ so it is per host (gitignored).
# The fitted model at TIMING_MODEL_PATH counts candles and knows nothing about
# what a script costs per bar, which can differ a hundredfold. An observation for the same preset on this
# host beats the model whenever one exists.
OBSERVED_TIMING_NAME = "backtest_timing_observed.json"


def _observed_timing_path() -> Path:
    # Resolved per call so a monkeypatched DATA_DIR (tests) is honoured.
    return DATA_DIR / OBSERVED_TIMING_NAME


def _timing_key(strategy: str, fill: str | None) -> str:
    return f"{strategy}|tick" if _fill_is_tick(fill) else strategy


def _run_span_days(
    from_str: str, to_str: str, warmup_days: int, n_segments: int = 1,
) -> int | None:
    """Days of tape a warmup-annotated run walks: the window plus the re-warm
    before each stitched segment. None for full-history presets (warmup 0):
    the engine then loads every candle regardless of the window, so wall-time
    scales with the files, not the dates."""
    if warmup_days <= 0:
        return None
    try:
        d0 = date.fromisoformat(from_str)
        d1 = date.fromisoformat(to_str)
    except (TypeError, ValueError):
        return None
    return max(1, (d1 - d0).days + 1 + warmup_days * max(1, n_segments))


def _load_observed_timing() -> dict:
    try:
        with _observed_timing_path().open() as f:
            doc = json.load(f)
    except (OSError, ValueError):
        return {}
    return doc if isinstance(doc, dict) else {}


def _record_observed_timing(
    strategy: str, fill: str | None, wall_s: float, candles: int, span_days: int | None,
) -> None:
    """Remember a successful run's wall-time so the next ETA for this preset
    is its own measurement (scaled by window span or candle count)."""
    if wall_s <= 0:
        return
    obs = _load_observed_timing()
    obs[_timing_key(strategy, fill)] = {
        "wall_s": round(wall_s, 2),
        "candles": int(candles),
        "span_days": span_days,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    path = _observed_timing_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        with tmp.open("w") as f:
            json.dump(obs, f, indent=1)
        tmp.replace(path)
    except OSError:
        logger.exception("failed to record observed backtest timing")


def _estimate_backtest_seconds(
    strategy: str, dataset: str, fill: str | None = None, span_days: int | None = None,
) -> float:
    """Predicted wall-time for a UI backtest of (strategy × dataset × fill).

    Precedence:
    1. An observed wall-time for this preset (+tick) on this host, scaled by
       the run's day span (warmup-annotated presets) or candle count.
    2. The fitted model seconds = k*n^p + c on the estimated candle count,
       times _TICK_LENS_ETA_MULT under a tick fill lens (the lens walks the
       raw tick archive).
    3. A coarse linear guess (~30k candles/sec + 3 s) when no model file exists.
    Floored at a few seconds so a tiny run still shows a moving bar.
    """
    n = _estimate_run_candles(strategy, dataset)
    obs = _load_observed_timing().get(_timing_key(strategy, fill))
    if isinstance(obs, dict) and (obs.get("wall_s") or 0) > 0:
        wall = float(obs["wall_s"])
        if span_days and obs.get("span_days"):
            est = wall * span_days / float(obs["span_days"])
        elif obs.get("candles") and n:
            est = wall * n / float(obs["candles"])
        else:
            est = wall
        return max(3.0, est)
    model = _load_timing_model()
    coeffs = (model or {}).get("coeffs", {})
    if "k" in coeffs and "p" in coeffs:
        # Power-law fit: seconds = k*candles^p + c (see scripts/backtest_timing.py).
        est = coeffs["k"] * (n ** coeffs["p"]) + coeffs.get("c", 0.0)
    else:
        # No model / unrecognised shape: coarse linear guess so the bar still moves.
        est = n / 30000.0 + 3.0
    if _fill_is_tick(fill):
        est *= _TICK_LENS_ETA_MULT
    return max(3.0, est)


def _trades_to_json(df: pl.DataFrame) -> list[dict]:
    out: list[dict] = []
    for row in df.iter_rows(named=True):
        def _iso(dt: datetime | None) -> str | None:
            if dt is None:
                return None
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt.isoformat()

        def _epoch(dt: datetime | None) -> int | None:
            if dt is None:
                return None
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return int(dt.timestamp())

        out.append({
            "entry_time": _iso(row["entry_time"]),
            "entry_epoch": _epoch(row["entry_time"]),
            "asset": row["asset"],
            "direction": row["direction"],
            "entry_price": row["entry_price"],
            "exit_time": _iso(row["exit_time"]),
            "exit_epoch": _epoch(row["exit_time"]),
            "exit_price": row["exit_price"],
            "size": row["size"],
            "closed_pnl": row["closed_pnl"],
            "fee": row["fee"],
            "outcome": row["outcome"],
            "opportunity_id": row.get("opportunity_id"),
            "score": row.get("score"),
            "intended_entry": row.get("intended_entry"),
            "intended_size": row.get("intended_size"),
            "entry_crossed": row.get("entry_crossed"),
            "exit_crossed": row.get("exit_crossed"),
            "stop_price": row.get("stop_price"),
            "tp_price": row.get("tp_price"),
            "closed_via": row.get("closed_via"),
            "flag": row.get("flag"),
            "flag_detail": row.get("flag_detail"),
            "r_pnl": row.get("r_pnl"),
            "signal_type": row.get("signal_type"),
            "equity": row.get("equity"),
            "pnl_dollars": row.get("pnl_dollars"),
            "steps": json.loads(row["steps"]) if row.get("steps") else None,
            "contracts": row.get("contracts"),
        })
    return out


def _load_candles_from_parquet(
    asset: str, start: datetime, end: datetime,
    override: dict | None = None,
) -> list[dict]:
    """Load 1m candles for `asset` from local parquet.

    `override` (from a backtest JSON's `sources` map) redirects to donor file
    stem(s) and applies the same price transform the engine used:
    `price = raw * scale + offset`. This makes backtest charts render the exact
    scaled series the trades were generated on (e.g. GC <- another gold feed, scaled),
    so trade markers line up with the candles. Without an override, behavior is
    unchanged: read `{asset}_1m.parquet` raw.
    """
    if override and override.get("files"):
        stems = override["files"]
        scale = float(override.get("scale", 1.0))
        offset = float(override.get("offset", 0.0))
    else:
        stems = [asset]
        scale, offset = 1.0, 0.0

    start_naive = start.astimezone(UTC).replace(tzinfo=None)
    end_naive = end.astimezone(UTC).replace(tzinfo=None)

    # Load each source stem in order; first to provide a timestamp wins (matches
    # the rust loader's splice/dedup precedence). Files per stem are the
    # engine's own glob over its default dirs — the main parquet plus dated
    # shards, data/ then data/historical — so a trade the engine took on an
    # archive shard (NQ in 2020, from data/historical) renders on the candles
    # it was graded on instead of an empty chart. The lazy scan prunes each
    # file's row groups by the window, so shards outside it cost a stat read.
    seen_ts: set = set()
    rows: list[dict] = []
    chart_dirs = [DATA_DIR] + [DATA_DIR / Path(d).name for d in ENGINE_DEFAULT_DATA_DIRS[1:]]
    for stem in stems:
        for path in _stem_files(stem, chart_dirs):
            df = pl.scan_parquet(path).filter(
                (pl.col("timestamp") >= start_naive) & (pl.col("timestamp") <= end_naive)
            ).collect().sort("timestamp")
            for row in df.iter_rows(named=True):
                ts = row["timestamp"]
                if ts in seen_ts:
                    continue
                seen_ts.add(ts)
                ts_utc = ts.replace(tzinfo=UTC)
                rows.append({
                    "time": int(ts_utc.timestamp()),
                    "open": row["open"] * scale + offset,
                    "high": row["high"] * scale + offset,
                    "low": row["low"] * scale + offset,
                    "close": row["close"] * scale + offset,
                    "volume": row["volume"],
                })
    rows.sort(key=lambda c: c["time"])
    return rows


def _dedupe_and_sort(candles: list[dict]) -> list[dict]:
    """lightweight-charts rejects duplicate or out-of-order times — a feed's paginated
    candleSnapshot can return the boundary candle twice, so we dedupe by time."""
    by_time: dict[int, dict] = {}
    for c in candles:
        by_time[c["time"]] = c
    return [by_time[t] for t in sorted(by_time)]


async def _get_candles(
    asset: str, start: datetime, end: datetime,
    override: dict | None = None, fetch=None,
) -> tuple[list[dict], str]:
    """(candles, source): the local parquet, and past its end what `fetch` has.

    With `override` (a run's source mapping) the candles are the donor file's,
    scaled, and nothing is fetched: raw venue prices would not line up with the
    series the trades were generated on.
    """
    local = _load_candles_from_parquet(asset, start, end, override=override)
    if override or fetch is None:
        return _dedupe_and_sort(local), "parquet" if local else "none"
    if local:
        last_local_ts = local[-1]["time"]
        if last_local_ts >= int(end.timestamp()) - 90:
            return _dedupe_and_sort(local), "parquet"
        tail_start = datetime.fromtimestamp(last_local_ts + 60, tz=UTC)
        return _dedupe_and_sort(local + await fetch(asset, tail_start, end)), "parquet+api"
    return _dedupe_and_sort(await fetch(asset, start, end)), "api"


def _strategy_roll_adjust(name: str) -> bool:
    """Whether the engine roll-adjusts the candles of a run of this strategy:
    its `roll_adjust`, else its base's (one level, as the engine resolves it).
    """
    import tomllib

    def _load(p: Path) -> dict:
        try:
            with p.open("rb") as f:
                return tomllib.load(f)
        except (OSError, tomllib.TOMLDecodeError):
            return {}

    path = STRATEGY_DIR / name
    doc = _load(path)
    if "roll_adjust" not in doc and doc.get("base"):
        doc = _load(path.parent / doc["base"])
    return doc.get("roll_adjust") is True


# Splices of one loaded series, keyed by everything that decides them: the
# files (with their mtime and size), the price transform and the load range.
_ROLL_SPLICES: dict[tuple, roll_adjust.Splices] = {}


def _roll_splices(
    asset: str, override: dict | None, dataset: str | None,
    load_start: datetime, load_end: datetime,
) -> roll_adjust.Splices:
    """The roll splices the engine removed from `asset` over one load range.

    Reads the same files, in the same order and with the same price transform,
    as a run of that dataset and source mapping (see _load_candles_from_parquet).
    """
    if override and override.get("files"):
        stems = list(override["files"])
        scale = float(override.get("scale", 1.0))
        offset = float(override.get("offset", 0.0))
    else:
        stems, scale, offset = [asset], 1.0, 0.0
    dirs = (_dataset_data_dirs(dataset) if dataset else None) or (
        [DATA_DIR] + [DATA_DIR / Path(d).name for d in ENGINE_DEFAULT_DATA_DIRS[1:]]
    )
    files = [_stem_files(stem, dirs) for stem in stems]
    stamp = tuple((str(f), f.stat().st_mtime_ns, f.stat().st_size) for fs in files for f in fs)
    key = (stamp, scale, offset, load_start, load_end)
    hit = _ROLL_SPLICES.get(key)
    if hit is None:
        times, opens, closes = roll_adjust.load_series(files, load_start, load_end, scale, offset)
        hit = roll_adjust.Splices(roll_adjust.find_splices(times, opens, closes))
        if len(_ROLL_SPLICES) >= 64:
            _ROLL_SPLICES.clear()
        _ROLL_SPLICES[key] = hit
    return hit


def _run_roll_shift(asset: str, override: dict | None, run: dict | None):
    """A function giving what the engine added to `asset`'s bar at an epoch
    time in this run, or None when the run's prices are the file's.

    `run` is a run's axes (strategy, dataset, from, to, warmup_days and, for a
    stitched run, rewarm_segments): the last backtest's meta, or a per-trade
    trace's run.json. Each re-warmed segment is its own engine run over its own
    load range, so each has its own splices; a bar takes those of the segment
    that reports it.
    """
    if not run or not run.get("strategy") or not _strategy_roll_adjust(run["strategy"]):
        return None
    try:
        warmup = int(run.get("warmup_days") or 0)
        segs = (
            _rewarm_segments(run["from"], run["to"], warmup)
            if run.get("rewarm_segments") else [(run["from"], run["to"])]
        )
        spans = []
        for s, e in segs:
            start = datetime.fromisoformat(s) - timedelta(days=warmup)
            end = datetime.fromisoformat(e) + timedelta(days=1)
            spans.append((
                int(end.replace(tzinfo=UTC).timestamp()),
                _roll_splices(asset, override, run.get("dataset"), start, end),
            ))
    except (KeyError, TypeError, ValueError, OSError):
        logger.exception("roll adjustment of %s could not be worked out", asset)
        return None
    if not any(len(sp) for _, sp in spans):
        return None

    def shift(t: int) -> float:
        for end, sp in spans:
            if t < end:
                return sp.offset(t)
        return spans[-1][1].offset(t)

    return shift


@web.middleware
async def _no_store(request: web.Request, handler):
    response = await handler(request)
    if request.path.startswith("/api/"):
        response.headers["Cache-Control"] = "private, no-store"
    return response


class VizServer:
    """The backtest pages. A project with live accounts subclasses this and
    fills in the hooks below; without them there is no Live side at all."""

    # Scripts and stylesheets a subclass adds to the Trades page, by URL. They
    # load before the page's own script and register what they draw (see
    # `VizKinds` in dashboard.html).
    page_scripts: tuple[str, ...] = ()
    page_styles: tuple[str, ...] = ()
    # async (asset, start, end) -> candles newer than the local files, from a
    # venue. None = charts draw the files only.
    _fetch_candles = None

    # ── Hooks for live accounts ─────────────────────────────────────────────
    def _accounts(self) -> list[dict]:
        """The live accounts, in picker order: key, label, kind, configured,
        default, archived, env ("live" | "demo" | "paper" | None). Optional:
        aliases (older names of its page), live_only (no Backtest side on the
        Equity page), instance_id with verified_source (its answers must name
        that instance), bot, and whatever the kind's page script reads."""
        return []

    def _account(self, token: str | None) -> dict | None:
        """The account a ?trader= names, the default one without it."""
        accounts = self._accounts()
        if not (token or "").strip():
            return next((a for a in accounts if a.get("default")), None)
        return next((a for a in accounts if a["key"] == token), None)

    async def _live_trades(self, request: web.Request) -> web.Response:
        """/api/trades?source=live."""
        return web.json_response({"error": "this viz has no live accounts"}, status=404)

    async def _account_backtest(self, request: web.Request) -> web.Response | None:
        """/api/trades?source=backtest for an account with backtests of its
        own; None = the engine's run, which is every other case."""
        return None

    def _more_sources(self) -> dict:
        """Extra keys for /api/sources."""
        return {}

    def _middlewares(self) -> list:
        return [_no_store]

    def _more_routes(self, router) -> None:
        pass

    async def _started(self) -> None:
        """Runs once the server is listening."""

    # ────────────────────────────────────────────────────────────────────────
    def __init__(self, backtest_path: Path = BACKTEST_PATH) -> None:
        self.backtest_path = backtest_path
        # Decision-trace dir (engine --trace): TRACE_DIR, else the sidecar's
        # name with .trace for .json (data/backtest_trades.trace).
        self.trace_dir = Path(
            os.environ.get("TRACE_DIR", "").strip() or backtest_path.with_suffix(".trace")
        )
        self._backtest_lock = asyncio.Lock()
        self._sync_lock = asyncio.Lock()
        # Live backtest-run state, polled by /api/backtest/status to drive the
        # progress bar. Set when a run starts, updated when it finishes/fails.
        self._bt_run: dict | None = None
        self._run_task: asyncio.Task | None = None
        self._launching = False
        self._app = web.Application(middlewares=self._middlewares())
        # "/" is the default account (or the backtest list), "/<key>" an account.
        self._app.router.add_get("/", self._index)
        for account in self._accounts():
            self._app.router.add_get(f"/{account['key']}", self._index)
        self._app.router.add_get("/equity", self._equity)
        # Exhibit: a self-contained chart permalink (markers quoted in the URL,
        # drawn on collector candles) — the citation target for backlog report
        # docs (which render in `backlog browser`; links come from
        # scripts/trade_permalink.py).
        self._app.router.add_get("/exhibit", self._exhibit_page)
        # Replay + decision debugger over a traced backtest: the page, its
        # scripts, and the /api/trace/* reads (trace_store.py).
        self._app.router.add_get("/replay", self._replay_page)
        for name in REPLAY_ASSETS:
            self._app.router.add_get(f"/{name}", self._replay_asset)
        # Per-trade decision replay (trade_replay.py): traced re-runs of the
        # loaded backtest, cached by trace id and served through the same
        # /api/trace/* reads when a request names ?trace=<id>.
        self.trade_replay = TradeReplay(self, REPO_ROOT)
        self.trade_replay.register(self._app.router)
        TraceApi(lambda: self.trace_dir, lambda: self.backtest_path,
                 lambda: STRATEGIES_ROOT, resolver=self.trade_replay.resolve).register(self._app.router)
        # Durability: the date split, looks ledger and resampled statistics of
        # the saved runs and of the loaded backtest (durability.py).
        durability = DurabilityApi(lambda: STRATEGY_DIR, lambda: self.backtest_path,
                                   lambda: self._load_backtest_meta() or self._bt_run)
        durability.register(self._app.router)
        # The saved runs by id (?run=<id>), and the run list with the job queue.
        self.saved_runs = SavedRuns(lambda: STRATEGY_DIR, lambda: self.backtest_path.parent / "run_files")
        RunsApi(self.saved_runs, durability.loaded, self._running_backtest,
                lambda: bool(self._accounts())).register(self._app.router)
        self._app.router.add_get("/theme.css", self._theme_css)
        self._app.router.add_get("/favicon.svg", self._favicon_svg)
        self._app.router.add_get("/favicon.ico", self._favicon_ico)
        self._app.router.add_get("/api/traders", self._api_traders)
        self._app.router.add_get("/api/trades", self._api_trades)
        self._app.router.add_get("/api/chart", self._api_chart)
        self._app.router.add_post("/api/backtest/run", self._api_backtest_run)
        self._app.router.add_get("/api/backtest/status", self._api_backtest_status)
        self._app.router.add_get("/api/backtest/sizing", self._api_backtest_sizing)
        self._app.router.add_get("/api/backtest/range", self._api_backtest_range)
        self._app.router.add_get("/api/sources", self._api_sources)
        self._more_routes(self._app.router)

    async def _sync_data(self) -> str | None:
        """Refresh the candle files with the configured sync script. Returns error string on failure.

        Coalesces concurrent callers behind a lock so the script never runs twice at once.
        """
        if SYNC_SCRIPT is None:
            return None
        if self._sync_lock.locked():
            async with self._sync_lock:
                return None
        async with self._sync_lock:
            if not SYNC_SCRIPT.exists():
                return f"sync script missing: {SYNC_SCRIPT}"
            try:
                proc = await asyncio.create_subprocess_exec(
                    str(SYNC_SCRIPT),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                # Hard cap: an unreachable host leaves it hung in the ssh
                # banner exchange indefinitely, which would hold this lock and
                # freeze every sync-dependent endpoint (range, engine loop).
                try:
                    _, stderr = await asyncio.wait_for(proc.communicate(), timeout=SYNC_TIMEOUT_SECONDS)
                except TimeoutError:
                    proc.kill()
                    return f"data sync timed out after {SYNC_TIMEOUT_SECONDS:.0f}s (host unreachable?)"
                if proc.returncode != 0:
                    return f"data sync failed (rc={proc.returncode}): {stderr.decode('utf-8', errors='replace')}"
                return None
            except Exception as e:
                logger.exception("data sync failed")
                return f"{type(e).__name__}: {e}"

    async def _api_backtest_range(self, request: web.Request) -> web.Response:
        sync_error = await self._sync_data()
        # The selected dataset redirects assets to donor files (deep history),
        # so the date range must reflect those, not just the live parquets.
        dataset = request.query.get("dataset") or DEFAULT_DATASET
        dataset_sources = _read_dataset_sources(dataset)
        # A dataset pinning its candle dirs ranges over the files the engine
        # will load THERE, not
        # the live parquet of the same stem in data/.
        data_dirs = _dataset_data_dirs(dataset) if dataset_sources else None
        # An own-sources strategy runs standalone (every pickable dataset for
        # it is sourceless), so with no `strategy` hint the range would come
        # from the default assets' parquets — files the run never loads. Use the
        # strategy's own [[source]] files instead.
        # Presets are "<dir>/<file>.toml"; validating against the listing (not a flat-name
        # check) keeps traversal out AND lets subdir presets range correctly.
        range_assets = None
        strat = request.query.get("strategy") or ""
        if not dataset_sources and strat and strat in set(_list_strategies(True)):
            info = _read_strategy_assets_sources(strat)
            assets = list(info["assets"])
            if info["sources"] and set(assets) <= set(info["sources"]):
                dataset_sources = info["sources"]
                range_assets = list(info["sources"])
            elif assets and not info["sources"]:
                # A preset with its own asset list ranges over ITS assets'
                # parquets, not the default assets'.
                range_assets = assets
            # A partially sourced preset keeps the
            # default asset list — its other assets load their own
            # parquets, and those bound the run.
        elif dataset_sources and strat and strat in set(_list_strategies(True)):
            # A source-carrying dataset ranges over the STRATEGY's assets it
            # backs. The default list may share no asset with the dataset, and
            # would then report no window at all.
            range_assets = _run_assets(strat, dataset, dataset_sources)
        # `assets=A,B` narrows the window to the assets left switched on.
        only = [a for a in (request.query.get("assets") or "").split(",") if a]
        if only:
            kept = [a for a in (range_assets or TRADER_ASSETS) if a in only]
            range_assets = kept or range_assets
        earliest, latest = _local_data_range(dataset_sources, range_assets, data_dirs)
        earliest_full, latest_full = _local_data_range_union(
            dataset_sources, range_assets, _engine_dirs(data_dirs))
        return web.json_response({
            "earliest": earliest.isoformat() if earliest else None,
            "latest": latest.isoformat() if latest else None,
            # Union span (each asset over its whole file) for the "Max history" option.
            "earliest_full": earliest_full.isoformat() if earliest_full else None,
            "latest_full": latest_full.isoformat() if latest_full else None,
            "assets": range_assets or TRADER_ASSETS,
            "sync_error": sync_error,
            # Post-sync coverage: lets the UI warn before a run that the local
            # data is missing recent candles (lagging asset or interior gap),
            # which would silently drop just-formed trades from the backtest.
            "freshness": _data_freshness(),
        })


    async def _api_traders(self, request: web.Request) -> web.Response:
        """The live accounts, in picker order. See `_accounts`."""
        return web.json_response({"traders": self._accounts()})


    async def _index(self, request: web.Request) -> web.Response:
        """Serve dashboard.html with the registry's trader list injected inline.

        The frontend needs the trader list synchronously (to build the pill nav
        and resolve the current trader) before it fetches anything, so we splice
        the JSON into a placeholder in the HTML at serve time rather than making
        the page fetch /api/traders and race its own init. The file is read per
        request (small, and cache is disabled anyway), so this stays simple.
        """
        if request.query.get("trader") and self._account(request.query["trader"]) is None:
            raise web.HTTPBadRequest(text="unknown trader")
        html = HTML_PATH.read_text()
        payload = json.dumps({"traders": self._accounts()})
        html = html.replace("/*__TRADERS__*/[]", payload, 1)
        html = html.replace("/*__DEFAULTS__*/{}", json.dumps({
            "strategy": DEFAULT_STRATEGY, "fill": DEFAULT_FILL, "dataset": DEFAULT_DATASET,
            "tick_dataset": TICK_DATASET}), 1)
        for mark, tag, urls in (("STYLES", '<link rel="stylesheet" href="%s">', self.page_styles),
                                ("SCRIPTS", '<script src="%s"></script>', self.page_scripts)):
            html = html.replace(f"<!--__PAGE_{mark}__-->", "\n".join(tag % u for u in urls), 1)
        revision = os.environ.get("GIT_SHA", "unversioned")
        html = html.replace('/*__UI_REVISION__*/"local"', json.dumps(revision), 1)
        resp = web.Response(text=html, content_type="text/html")
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        resp.headers["X-Trade-Viz-Revision"] = revision
        return resp

    async def _equity(self, request: web.Request) -> web.Response:
        account = self._account(request.query.get("trader"))
        if account is None and request.query.get("trader"):
            raise web.HTTPBadRequest(text="unknown trader")
        html = EQUITY_HTML_PATH.read_text().replace(
            "/*__TRADER_SPEC__*/null", json.dumps(account), 1)
        resp = web.Response(text=html, content_type="text/html")
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return resp

    async def _exhibit_page(self, request: web.Request) -> web.Response:
        resp = web.FileResponse(EXHIBIT_HTML_PATH)
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return resp

    async def _replay_page(self, request: web.Request) -> web.Response:
        if not REPLAY_HTML_PATH.exists():
            raise web.HTTPNotFound(text="replay.html is not installed")
        resp = web.FileResponse(REPLAY_HTML_PATH)
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return resp

    async def _replay_asset(self, request: web.Request) -> web.Response:
        path = REPLAY_HTML_PATH.parent / request.path.lstrip("/")
        if request.path.lstrip("/") not in REPLAY_ASSETS or not path.exists():
            raise web.HTTPNotFound()
        ctype = REPLAY_ASSETS[request.path.lstrip("/")]
        resp = web.FileResponse(path, headers={"Content-Type": ctype})
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return resp

    async def _theme_css(self, request: web.Request) -> web.Response:
        resp = web.FileResponse(THEME_CSS_PATH)
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return resp

    async def _favicon_svg(self, request: web.Request) -> web.Response:
        return web.FileResponse(FAVICON_SVG_PATH, headers={
            "Content-Type": "image/svg+xml",
            "Cache-Control": "public, max-age=0, must-revalidate",
        })

    async def _favicon_ico(self, request: web.Request) -> web.Response:
        return web.FileResponse(FAVICON_ICO_PATH, headers={
            "Content-Type": "image/x-icon",
            "Cache-Control": "public, max-age=0, must-revalidate",
        })


    async def _api_trades(self, request: web.Request) -> web.Response:
        if request.query.get("source", "live") != "backtest":
            return await self._live_trades(request)
        own = await self._account_backtest(request)
        if own is not None:
            return own
        compound: dict | None = None
        account: dict | None = None
        freshness: dict | None = None
        meta: dict | None = None
        run_sources: dict | None = None
        only: dict | None = None
        path, run_meta = await self._backtest_of(request)
        df = load_backtest_trades(path)
        # Surface the engine-computed compounding block (present only when
        # the strategy set risk_frac > 0). The equity page plots its curve.
        # Also surface the data-freshness snapshot stamped at run time, so a
        # sidecar built on incomplete local data is flagged rather than
        # looking authoritative.
        if path.exists():
            try:
                with path.open() as f:
                    _doc = json.load(f)
                compound = _doc.get("compound")
                # The futures account the engine sized the run through
                # (whole contracts, netting), or None for an any-size run.
                account = _doc.get("account")
                freshness = _doc.get("data_freshness")
                # Per-asset source overrides the replay stamped into the
                # sidecar ({asset: {files, scale, offset}}). The equity
                # page labels series with the real feed (e.g.
                # "SPX_CFD (ES)") so an asset id never passes for a feed the
                # run did not trade on.
                run_sources = _doc.get("sources") or None
            except (OSError, ValueError):
                compound = None
        # Axes (strategy × fill × dataset) that produced this sidecar, so the
        # UI can label the results with what generated them.
        meta = {k: v for k, v in (run_meta or {}).items() if k != "preset_path"} or None
        if meta and meta.get("run"):
            run_sources = meta.get("sources")
        # ?only= keeps the list to the trades behind one Overview number.
        if request.query.get("only") and path.exists():
            only = await asyncio.to_thread(
                behind, STRATEGY_DIR, path, request.query["only"], request.query.get("parts", ""))
        generated_at = None
        if path.exists():
            generated_at = int(path.stat().st_mtime)
        return web.json_response({
            "trades": _trades_to_json(df),
            "count": df.height,
            "source": "backtest",
            "generated_at": generated_at,
            "exists": path.exists(),
            "ingest_error": None,
            "compound": compound,
            "account": account,
            "freshness": freshness,
            "meta": meta,
            "sources": run_sources,
            "only": only,
        })


    async def _api_backtest_sizing(self, request: web.Request) -> web.Response:
        """What the equity page needs to re-size the loaded backtest in the
        browser: the account the engine sized it through, each asset's
        contract specs, and per trade its stop distance and gross R.

        The engine's default rule is floor(risk / (stop distance x point
        value)) whole contracts, so capital, risk and product can be changed
        after the run without re-running it. `available` is false, with a
        `reason`, for a run that was not sized through an account."""
        def unavailable(reason: str) -> web.Response:
            return web.json_response({"available": False, "reason": reason})

        path, meta = await self._backtest_of(request)
        meta = meta or {}
        try:
            with path.open() as f:
                doc = json.load(f)
        except (OSError, ValueError):
            return unavailable("no backtest loaded")
        account = doc.get("account")
        if not isinstance(account, dict):
            return unavailable("this run was graded in R at any size (no [account])")
        specs = _run_contract_specs(
            meta.get("preset_path") or meta.get("strategy") or "", meta.get("dataset_preset") or meta.get("dataset"))
        trades = []
        for t in doc.get("trades") or []:
            entry, stop = t.get("entry"), t.get("stop")
            opened = _parse_naive_utc(t.get("filled_at") or t.get("opened_at"))
            closed = _parse_naive_utc(t.get("closed_at"))
            gross = t.get("gross_r_pnl", t.get("r_pnl"))
            if None in (entry, stop, opened, closed, gross) or not t.get("contracts"):
                continue
            trades.append({
                "id": t.get("opportunity_id"), "asset": t.get("asset"),
                "direction": t.get("direction"),
                "open": int(opened.replace(tzinfo=UTC).timestamp()),
                "close": int(closed.replace(tzinfo=UTC).timestamp()),
                "risk": abs(entry - stop), "gross_r": gross,
                "contracts": int(t["contracts"]), "micro": bool(t.get("micro")),
                "usd": t.get("pnl_dollars"), "result": t.get("result"),
            })
        missing = sorted({t["asset"] for t in trades} - set(specs))
        if missing:
            return unavailable("no contract spec found for " + ", ".join(missing))
        return web.json_response({
            "available": True, "account": account, "specs": specs, "trades": trades,
            "uid": meta.get("uid"),
        })

    async def _api_backtest_status(self, request: web.Request) -> web.Response:
        exists = self.backtest_path.exists()
        running = self._backtest_lock.locked() or bool((self._bt_run or {}).get("running"))
        out: dict = {
            "exists": exists,
            "generated_at": int(self.backtest_path.stat().st_mtime) if exists else None,
            "running": running,
        }
        if self._bt_run is not None:
            # The saved record a queued run made, and whether it still waits.
            out["run"], out["queued"] = self._bt_run.get("run"), bool(running and self._bt_run.get("queued"))
        run = self._bt_run
        if run is not None:
            # Freshness of the data the current/last run was launched against,
            # so the UI can flag a sidecar built on incomplete local data.
            out["freshness"] = run.get("freshness")
            # Set when the run deliberately ignored a strategy×dataset
            # constraint, so the UI can badge the result rather than let a
            # mixed pairing read as the preset's published baseline.
            out["dataset_override"] = run.get("dataset_override")
            eta = run.get("eta_seconds") or 1.0
            if running:
                elapsed = max(0.0, time.time() - run["started_at"])
                # Time-based progress: elapsed/eta, but hold below 1.0 until the
                # run truly finishes so the bar never claims done early. Past the
                # estimate it creeps asymptotically toward 0.99 (model undershot).
                raw = elapsed / eta
                progress = raw if raw < 0.9 else 0.9 + 0.09 * (1 - 1 / (1 + (raw - 0.9)))
                out.update({
                    "elapsed_seconds": round(elapsed, 2),
                    "eta_seconds": round(eta, 2),
                    "progress": round(min(progress, 0.99), 4),
                    "strategy": run.get("strategy"),
                    "fill": run.get("fill"),
                    "fill_from": run.get("fill_from"),
                    "dataset": run.get("dataset"),
                    "warmup_days": run.get("warmup_days"),
                })
                # Stitched long run (re-warmed year segments): which segment
                # the subprocess is on, so the bar can say "year 3/5".
                if (run.get("segments_total") or 1) > 1:
                    out["segments_total"] = run["segments_total"]
                    out["segments_done"] = run.get("segments_done", 0)
            else:
                # Finished (or failed) — report the terminal state once.
                out.update({
                    "progress": 1.0,
                    "error": run.get("error"),
                    # True when the engine returned a kept report for the same
                    # inputs instead of replaying.
                    "cached": bool(run.get("cached")),
                    "strategy": run.get("strategy"),
                    "fill": run.get("fill"),
                    "fill_from": run.get("fill_from"),
                    "dataset": run.get("dataset"),
                    "warmup_days": run.get("warmup_days"),
                })
        # Always surface the persisted axes of the last completed run (survives a
        # server/page reload where _bt_run is None) so results stay labeled.
        out["meta"] = self._load_backtest_meta()
        return web.json_response(out)

    async def _api_sources(self, request: web.Request) -> web.Response:
        """Strategy + fill-lens + dataset presets for the backtest controls.

        Without `?strategy=`: the preset lists (strategies + fills + datasets),
        each entry carrying a short `desc` from the file's leading comment block,
        plus the defaults. With `?strategy=<name>`: that strategy's own asset
        list, shown read-only in the UI (assets belong to the strategy, not the
        dataset). The three axes — strategy (algorithm), fill (fill simulation),
        dataset (data sources) — are orthogonal; the UI picks each independently.
        """
        # `?all=1` lists every preset under the root (the UI's ?presets=all);
        # the default is the picker allowlist (see PICKER_ALLOWLIST_NAME).
        all_presets = request.query.get("all", "").lower() in ("1", "true", "yes")
        strategies = _list_strategies(all_presets)
        datasets = _list_datasets()
        fills = _list_fills()

        strat = request.query.get("strategy")
        if strat:
            # A hidden preset is still a preset (permalinks, direct runs):
            # resolve its assets against the full set, not the picker's.
            if strat not in set(_list_strategies(True)):
                return web.json_response(
                    {"error": f"unknown strategy preset: {strat}"}, status=400,
                )
            info = _read_strategy_assets_sources(strat)
            own_stems = sorted(
                {f for s in info["sources"].values() for f in s["files"]}
            )
            return web.json_response({
                "strategy": strat,
                "assets": info["assets"],
                # File stems of the strategy's OWN [[source]] tables (e.g.
                # ["CL","ES","NQ"]), empty for strategies without any. Lets the UI label the pinned
                # dataset option with what a standalone run actually loads,
                # instead of the name of a dataset it ignores.
                "own_source_stems": own_stems,
                # Registry short name for that stem set (_labels.toml), or
                # null. When present the UI shows it as the pinned dataset
                # label and the run's UID carries the same token.
                "own_dataset_label": _label_for_stems(own_stems) if own_stems else None,
                # {dataset: [assets]} this strategy trades on each dataset, as
                # the run resolves them (_plan_assets): a source-only dataset
                # drops the assets it does not back, and brings its own when
                # it backs none. The Assets chips show this, never the
                # preset's `assets` line.
                "run_assets": {
                    d: _plan_assets(strat, d, _read_dataset_sources(d)) for d in datasets
                },
                "strategies": _strategy_presets_with_desc(strategies),
                "fills": _fill_presets_with_desc(fills),
                "datasets": _presets_with_desc(datasets, DATASET_DIR),
                "default_strategy": DEFAULT_STRATEGY,
                "default_fill": DEFAULT_FILL,
                "default_dataset": DEFAULT_DATASET,
                "tick_dataset": TICK_DATASET,
                "sourceless_datasets": _sourceless_datasets(datasets),
                "asset_datasets": [d for d in datasets if _read_dataset_assets(d)],
                # {dataset: [assets]} for datasets that bring their own
                # instruments; the UI shows those instead of the strategy's.
                "dataset_assets": {d: a for d in datasets if (a := _read_dataset_assets(d))},
            })

        return web.json_response({
            "strategies": _strategy_presets_with_desc(strategies),
            "fills": _fill_presets_with_desc(fills),
            "datasets": _presets_with_desc(datasets, DATASET_DIR),
            "default_strategy": DEFAULT_STRATEGY,
            "default_fill": DEFAULT_FILL,
            "default_dataset": DEFAULT_DATASET,
            "tick_dataset": TICK_DATASET,
            "sourceless_datasets": _sourceless_datasets(datasets),
            "asset_datasets": [d for d in datasets if _read_dataset_assets(d)],
            "dataset_assets": {d: a for d in datasets if (a := _read_dataset_assets(d))},
            **await asyncio.to_thread(self._more_sources),
        })

    @staticmethod
    def _write_ui_strategy(
        strategy: str, sources: dict, fee_schedule: str | None = None,
        contracts: list[dict] | None = None, assets: list[str] | None = None,
        account: dict | None = None,
    ) -> Path:
        """Compose `strategy` (algorithm + assets) with `sources` into a temp preset.

        The Rust loader allows only ONE level of `base` inheritance. A strategy
        may itself be a child (`base = "parent.toml"`), so we
        cannot just `base = strategy` — that would be a second level and fail.
        Instead we FLATTEN: inherit the strategy's OWN base (its grandparent, or
        the strategy itself if it has none) and inline the strategy's own
        `engine`/`assets`/`[strategy]` overrides, then append the dataset
        `[[source]]` tables. The result is exactly one level deep.

        `assets`, when given, replaces the strategy's asset list (a dataset
        that brings its own instruments, see `_read_dataset_assets`).

        `account` is the dataset's `[account]`; the strategy's own (or its
        base's) wins over it.

        `sources` is {asset: {files:[...], scale, offset}}. Returns the path to
        pass as --strategy. Lives in STRATEGY_DIR so relative `base`/`engine`
        paths resolve identically to a hand-written preset.
        """
        import tomllib

        strat_path = STRATEGY_DIR / strategy
        with strat_path.open("rb") as f:
            doc = tomllib.load(f)
        own_base = doc.get("base")  # grandparent, or None

        lines = [
            "# AUTO-GENERATED by trade-viz; overwritten on each UI-driven run.",
            "# Flattened compose of strategy + dataset (one inheritance level).",
        ]
        # Inherit the strategy's own base if it has one (so its base's fields
        # still apply); otherwise the strategy file IS the base.
        lines.append(f'base = "{own_base or strat_path.name}"')
        # Inline the strategy's own top-level overrides (only meaningful when the
        # strategy was itself a child; harmless duplication otherwise).
        if own_base and "engine" in doc:
            lines.append(f'engine = "{doc["engine"]}"')
        # A child's own roll_adjust: the base does not carry it, and a run
        # composed without it trades raw prices while the chart (which reads
        # the strategy file) draws adjusted candles.
        if own_base and isinstance(doc.get("roll_adjust"), bool):
            lines.append(f'roll_adjust = {json.dumps(doc["roll_adjust"])}')
        run_assets = assets or (doc.get("assets") if own_base else None)
        if run_assets:
            assets_toml = ", ".join(f'"{a}"' for a in run_assets)
            lines.append(f"assets = [{assets_toml}]")
        lines.append("")

        base_doc: dict = {}
        if own_base:
            try:
                with (strat_path.parent / own_base).open("rb") as f:
                    base_doc = tomllib.load(f)
            except (OSError, tomllib.TOMLDecodeError):
                base_doc = {}

        # The futures account the run trades through: the strategy's own, its
        # base's, else the dataset's. Written out in full so the composed
        # preset says what sized the run.
        acct = doc.get("account") or base_doc.get("account") or account
        if isinstance(acct, dict) and acct:
            lines.append("[account]")
            for k, v in acct.items():
                lines.append(f"{k} = {json.dumps(v)}")
            lines.append("")

        # The strategy's own [strategy] param overrides (e.g. require_bias=false),
        # plus the dataset's venue fee model when it declares one (child fields
        # win over the base, so the dataset's fee_schedule overrides both the
        # base's and the strategy's — the venue is a property of the data).
        strat_tbl = dict((doc.get("strategy") or {}) if own_base else {})
        if fee_schedule:
            strat_tbl["fee_schedule"] = fee_schedule
        if strat_tbl:
            lines.append("[strategy]")
            for k, v in strat_tbl.items():
                lines.append(f"{k} = {json.dumps(v)}")
            lines.append("")

        # The strategy's own [script] overrides — the rhai script's knobs, and
        # for a child preset the whole reason it exists (a candidate can be
        # two [script] keys over its base). The rust loader takes the child's
        # [script] wholesale, so re-inline it or a composed run silently
        # degrades into its base. Nested tables ([script.per_asset.<ASSET>])
        # are emitted after the scalars so they land inside the right table.
        script_tbl = dict(doc.get("script") or {}) if own_base else {}
        if script_tbl:
            def _emit(header: str, tbl: dict) -> None:
                # Scalars first, then sub-tables: in TOML every key after a
                # table header belongs to that header.
                lines.append(f"[{header}]")
                for k, v in tbl.items():
                    if not isinstance(v, dict):
                        lines.append(f"{k} = {json.dumps(v)}")
                lines.append("")
                for k, v in tbl.items():
                    if isinstance(v, dict):
                        _emit(f"{header}.{k}", v)

            _emit("script", script_tbl)

        for asset, cfg in sources.items():
            files = cfg.get("files") or []
            if not files:
                continue
            files_toml = ", ".join(f'"{f}"' for f in files)
            lines += [
                "[[source]]",
                f'asset = "{asset}"',
                f"files = [{files_toml}]",
                f"scale = {float(cfg.get('scale', 1.0))}",
                f"offset = {float(cfg.get('offset', 0.0))}",
                "",
            ]
        # The rust loader takes a child's [[contract]] list WHOLESALE, so a
        # dataset's specs would erase the strategy's own for assets the
        # dataset does not name. Merge per asset instead, and the DATASET wins
        # where both name an asset: fees are a property of the venue the data
        # comes from, not a strategy choice.
        # The merge is key by key: a dataset table that says nothing about
        # `tick_size` or `micro` leaves the strategy's in place. Dropping the
        # tick turned the tick-denominated fill knobs off for the whole run.
        merged = _merge_contracts(doc.get("contract") or base_doc.get("contract") or [], contracts)
        # With no dataset tables and no base, the strategy file is the base
        # and already carries its own.
        for c in (merged.values() if (contracts or own_base) else []):
            lines += [
                "[[contract]]",
                f'asset = "{c["asset"]}"',
                f"point_value = {float(c['point_value'])}",
                f"round_turn = {float(c['round_turn'])}",
                f'schedule = "{c.get("schedule", "futures")}"',
            ]
            if c.get("tick_size") is not None:
                lines.append(f"tick_size = {float(c['tick_size'])}")
            micro = c.get("micro")
            if isinstance(micro, dict):
                lines.append(
                    f"micro = {{ point_value = {float(micro['point_value'])}, "
                    f"round_turn = {float(micro['round_turn'])} }}"
                )
            lines.append("")
        ui_path = strat_path.parent / UI_STRATEGY_NAME
        ui_path.write_text("\n".join(lines))
        return ui_path

    def _resolve_run_plan(self, payload: dict) -> dict | web.Response:
        """Resolve a run request into what the engine will be given.

        Body fields as for /api/backtest/run (strategy, fill, dataset, from,
        to, allow_dataset_override). Returns the plan (axes, window, re-warm
        segments, the backtest.sh env without sidecar/trace keys) or the
        error response to send. Shared by the run endpoint and the per-trade
        decision replay (trade_replay.py), so a traced re-run of a loaded
        backtest is built by the same code that built the backtest.
        """
        # Resolve strategy (pure algorithm + assets) and dataset (data sources).
        base_strategy = payload.get("strategy") or DEFAULT_STRATEGY
        # Validate against EVERY preset under the root, not the picker
        # allowlist: hidden presets stay runnable by name (curl, permalinks).
        if base_strategy not in set(_list_strategies(True)):
            return web.json_response(
                {"error": f"unknown strategy preset: {base_strategy}"}, status=400,
            )
        dataset = payload.get("dataset") or DEFAULT_DATASET
        if dataset not in _list_datasets():
            return web.json_response(
                {"error": f"unknown dataset preset: {dataset}"}, status=400,
            )
        # Fill lens (how entry fills are simulated). Fallback order: the
        # caller's explicit choice (the UI always sends the picker's value, a
        # deep link seeds that picker) > the strategy's `[viz] fill` pin > the
        # global DEFAULT_FILL. `fill_from` records which rung was taken so the
        # run state / meta say how the lens was chosen, not just which one.
        # Validate against the dir listing so a bad/traversing name can't
        # reach the --fill arg — a pin naming a lens that does not exist is a
        # preset bug and is refused rather than silently downgraded.
        fill = payload.get("fill")
        fill_from = "request"
        if not fill:
            fill = _strategy_viz_fill(base_strategy)
            fill_from = "pin"
        if not fill:
            fill = DEFAULT_FILL
            fill_from = "default"
        if fill not in _list_fills():
            msg = f"unknown fill preset: {fill}"
            if fill_from == "pin":
                msg += f" (pinned by {base_strategy} [viz] fill)"
            return web.json_response({"error": msg}, status=400)
        # Warmup depth comes from the STRATEGY's `[viz] warmup_days`, never
        # from the caller: it is part of the preset's published setup (see the
        # comment on _strategy_viz_warmup). Any payload value is ignored.
        warmup_days = _strategy_viz_warmup(base_strategy)

        # Strategy×dataset pairing guard. The UI pins the picker, but that is
        # cosmetic — a stale tab or a direct POST would otherwise build a run
        # whose sources were silently discarded (see _dataset_conflict). Refuse
        # here so the invalid combination cannot produce a sidecar at all.
        # `allow_dataset_override` is the deliberate escape hatch: mixing and
        # matching stays possible, it just has to be asked for explicitly, and
        # the choice is recorded on the run so the result is never mistaken for
        # the preset's published baseline.
        override = bool(payload.get("allow_dataset_override"))
        conflict = _dataset_conflict(base_strategy, dataset)
        if conflict and not override:
            return web.json_response(
                {"error": conflict, "conflict": True, "overridable": True}, status=400,
            )

        # Fallback range (only used when the payload omits from/to) reflects the
        # selected dataset's backing files, not just the live parquets. An omitted
        # bound means "as wide as possible", so fall back to the UNION span (each
        # asset over its whole file) rather than the intersection: the engine runs
        # one thread per asset over its own range, so an asset whose
        # data starts late simply joins mid-run once its data begins,
        # instead of clamping every asset's start to the latest asset's first bar.
        # This is what the "Max history" toggle expects; the intersection is only
        # meaningful when BOTH bounds are supplied explicitly. For a standalone
        # run of an own-sources strategy the span comes from ITS files (the
        # sourceless dataset would wrongly report the live-parquet window).
        sources = _read_dataset_sources(dataset)
        range_sources = sources or _read_strategy_assets_sources(base_strategy)["sources"]
        # A dataset may pin the candle dirs the engine searches (see
        # _dataset_data_dirs); the viz ranges and preflights the same files.
        data_dirs = _dataset_data_dirs(dataset) if sources else None
        if sources:
            range_assets = _run_assets(base_strategy, dataset, sources)
        else:
            range_assets = list(range_sources) if range_sources else None
        # `assets` switches some of the run's assets off (the form's asset
        # chips). The kept ones go to the engine as --asset, which replaces
        # the preset's list; a request naming every asset is a normal run.
        run_assets = _asset_subset(
            payload.get("assets"), _plan_assets(base_strategy, dataset, sources))
        if isinstance(run_assets, str):
            return web.json_response({"error": run_assets}, status=400)
        if run_assets:
            range_assets = [a for a in (range_assets or run_assets) if a in run_assets] or range_assets
        earliest, latest = _local_data_range_union(range_sources, range_assets, _engine_dirs(data_dirs))
        # Window: the caller's dates > the strategy's `[viz] from/to` default
        # (its published reference window, see _strategy_viz_window) > the
        # local data range.
        window = _strategy_viz_window(base_strategy) or {}
        if not window:
            # No window of its own: the design range of the strategies'
            # split.toml, clipped to the data. A feed that misses the design
            # range (a dataset outside the split) keeps its own data range.
            design = design_window(STRATEGY_DIR) or {}
            lo = max(filter(None, [design.get("from"), earliest.isoformat() if earliest else None]), default=None)
            hi = min(filter(None, [design.get("to"), latest.isoformat() if latest else None]), default=None)
            if design and lo and hi and lo <= hi:
                window = {"from": lo, "to": hi}
        from_str = payload.get("from") or window.get("from") or (
            earliest.isoformat() if earliest else (date.today() - timedelta(days=14)).isoformat()
        )
        to_str = payload.get("to") or window.get("to") or (
            latest.isoformat() if latest else date.today().isoformat()
        )
        # Long window on a warmup-annotated preset → stitched re-warmed year
        # segments (see _rewarm_segments): the chart then shows what the
        # band-validation protocol (and live, which re-warms every restart)
        # would produce, not a years-deep engine state nothing deployed can be
        # in. Single-segment for short windows or unannotated presets.
        segments = (
            _rewarm_segments(from_str, to_str, warmup_days)
            if _strategy_viz_rewarm(base_strategy) else [(from_str, to_str)]
        )
        # Compose: a dataset with [[source]] overrides (e.g. donor) gets a temp
        # child preset inheriting the strategy + appending those sources. A
        # dataset without overrides runs the strategy directly.
        env = dict(os.environ)
        for k in ("TRACE_DIR", "TRACE_FROM", "TRACE_TO", "TRACE_DETAIL", "TRACE_ASSET", "TRACE_MAX_MB", "ASSETS"):
            env.pop(settings.var(k), None)
        if run_assets:
            env[settings.var("ASSETS")] = " ".join(run_assets)
        if sources:
            strat_path = self._write_ui_strategy(
                base_strategy, sources, _dataset_fee_schedule(dataset),
                _dataset_contracts(dataset), _instrument_assets(base_strategy, dataset),
                _dataset_account(dataset),
            )
            env[settings.var("STRATEGY")] = str(strat_path)
        else:
            env[settings.var("STRATEGY")] = str(STRATEGY_DIR / base_strategy)
        # The data axis the run will ACTUALLY load: the dataset's sources when
        # applied, else the strategy's own [[source]] stems (standalone run).
        # Label + preflight both work off this, so a source-carrying preset is
        # never labeled with the name of a dataset it did not load.
        effective_sources = range_sources
        dataset_label = dataset
        if not sources and effective_sources:
            stems = sorted({f for s in effective_sources.values() for f in s["files"]})
            # A registry short name (config/datasets/_labels.toml) beats the
            # raw stem join: "full_contracts" is one stable dataset identity
            # across every window, where "CL+ES+NQ+SI" reads like a new
            # dataset in every UID it appears in.
            dataset_label = _label_for_stems(stems) or "+".join(stems)
        # Preflight: every backing parquet must exist on THIS host, else the
        # engine silently replays an empty tape and the sidecar comes back with
        # zero trades posing as a result.
        if data_dirs is not None:
            # Pinned dirs: the engine globs the stem there (main file or dated
            # shards), so require at least one such file per stem — and hand
            # the same dirs to the run script so the run loads
            # exactly what was preflighted.
            missing = sorted({
                f"{f}_1m*.parquet under {' '.join(str(d) for d in data_dirs)}"
                for s in effective_sources.values() for f in s["files"]
                if not _stem_files(f, data_dirs)
            })
            env[settings.var("DATA_DIRS")] = " ".join(str(d) for d in data_dirs)
        else:
            missing = sorted({
                f"{f}_1m.parquet"
                for s in effective_sources.values() for f in s["files"]
                if not (DATA_DIR / f"{f}_1m.parquet").exists()
                and not (DATA_DIR / "historical" / f"{f}_1m.parquet").exists()
            })
        if missing:
            return web.json_response(
                {"error": "source data missing on this host: " + ", ".join(missing)
                          + " — seed data/ before running"},
                status=400,
            )
        # Fill lens: the run script passes <prefix>_FILL to the engine as --fill.
        # This is the axis that decides how entry fills are simulated.
        env[settings.var("FILL")] = str(FILL_DIR / fill)
        return {
            "strategy": base_strategy, "dataset": dataset, "dataset_label": dataset_label,
            "fill": fill, "fill_from": fill_from, "warmup_days": warmup_days,
            "conflict": conflict, "override": override, "sources": sources,
            "from": from_str, "to": to_str, "segments": segments, "env": env,
            "effective_sources": effective_sources, "transplant": _dataset_transplant(dataset),
            # The assets left on when some were switched off, else None.
            "assets": run_assets,
        }

    async def _api_backtest_run(self, request: web.Request) -> web.Response:
        """Kick off scripts/backtest.sh in the background; return immediately.

        Body: {from, to, strategy?, dataset?}. The run grades the chosen strategy
        (pure algorithm + assets) over the chosen dataset (data sources). When the
        dataset declares [[source]] overrides (e.g. "donor"), a temp child preset
        is written that inherits the strategy and appends those sources. One
        without overrides runs the strategy directly against data/<asset>_1m.parquet.

        Unlike the old synchronous version, this does NOT wait for the backtest
        to finish — it launches a background task and returns {started, eta_seconds}
        so the UI can poll /api/backtest/status to animate a progress bar. The
        estimate comes from the fitted timing model (scripts/backtest_timing.py).
        """
        if self._launching or self._backtest_lock.locked() or (self._bt_run or {}).get("running"):
            return web.json_response({"error": "backtest already running"}, status=409)
        self._launching = True
        try:
            return await self._launch_backtest(request)
        finally:
            self._launching = False

    async def _launch_backtest(self, request: web.Request) -> web.Response:
        """Resolve the axes and start the run."""
        try:
            payload = await request.json() if request.body_exists else {}
        except Exception:
            payload = {}
        await self._sync_data()
        # Coverage snapshot taken AFTER the sync: if the local parquets are
        # missing recent candles (lagging asset or interior gap) the run about
        # to launch will silently omit just-formed trades. Recorded on _bt_run
        # so /status can flag the produced sidecar as built on incomplete data.
        freshness = _data_freshness()

        plan = self._resolve_run_plan(payload)
        if isinstance(plan, web.Response):
            return plan
        base_strategy, dataset, dataset_label = plan["strategy"], plan["dataset"], plan["dataset_label"]
        fill, fill_from, warmup_days = plan["fill"], plan["fill_from"], plan["warmup_days"]
        conflict, override = plan["conflict"], plan["override"]
        from_str, to_str, segments, env = plan["from"], plan["to"], plan["segments"], plan["env"]
        effective_sources = plan["effective_sources"]
        # Optional decision trace: {trace: {detail?}}. A traced run is traced
        # WHOLE, from the first bar the engine loads (warmup included) to the
        # last, so every bar behind the engine's state is on the replay chart.
        # There is no sub-window: a trace starting mid-run would hold setups
        # built from bars it never shows. So the run itself is capped, and it
        # must be one engine process (one re-warm segment).
        trace_req = payload.get("trace")
        trace_seg: int | None = None
        if trace_req:
            if not isinstance(trace_req, dict):
                return web.json_response({"error": "trace must be {detail?}"}, status=400)
            if trace_req.get("from") or trace_req.get("to"):
                return web.json_response(
                    {"error": "trace covers the whole run including warmup; it takes no from/to. "
                              "Shorten the run instead."},
                    status=400,
                )
            t_detail = str(trace_req.get("detail") or "basic")
            try:
                rf_d, rt_d = date.fromisoformat(from_str), date.fromisoformat(to_str)
            except ValueError:
                return web.json_response({"error": "run from/to must be YYYY-MM-DD"}, status=400)
            if t_detail not in ("basic", "full"):
                return web.json_response({"error": "trace detail must be basic or full"}, status=400)
            if (rt_d - rf_d).days + 1 > TRACE_MAX_DAYS:
                return web.json_response(
                    {"error": f"a traced run is traced whole; the run {from_str}..{to_str} is longer "
                              f"than {TRACE_MAX_DAYS} days"},
                    status=400,
                )
            if len(segments) != 1:
                return web.json_response(
                    {"error": f"a traced run must be one engine process; {from_str}..{to_str} "
                              f"re-warms into segments {segments}"},
                    status=400,
                )
            trace_seg = 0
            trace_req = {"detail": t_detail, "segment": trace_seg, "dir": str(self.trace_dir)}
        env.setdefault(
            "BACKTEST_CACHE_DIR", str((self.backtest_path.parent / BT_CACHE_DIRNAME).resolve()))
        # {force: true} replays even when the engine holds a report for the
        # same inputs (the page's "rerun" link on a reused result).
        recompute = bool(payload.get("force"))

        span_days = _run_span_days(from_str, to_str, warmup_days, len(segments))
        eta = _estimate_backtest_seconds(base_strategy, dataset, fill, span_days)
        self.backtest_path.parent.mkdir(parents=True, exist_ok=True)
        # With a job server the run goes to its queue and comes back as a saved
        # record. What the queue cannot do stays here: a whole-run trace, a
        # stitched (re-warmed) window, a transplant re-grade.
        job = None
        if (not trace_req and len(segments) == 1 and not plan["transplant"]
                and await asyncio.to_thread(runs_mod.takes_jobs)):
            try:
                job = await asyncio.to_thread(self._submit_run, plan, recompute,
                                              str(payload.get("project") or ""))
            except (RuntimeError, OSError) as e:
                return web.json_response({"error": str(e)}, status=503)
        # Seed run state BEFORE launching so a status poll racing the spawn still
        # sees "running". The lock is acquired inside the task and released when
        # it completes, so _backtest_lock.locked() tracks the real subprocess.
        self._bt_run = {
            "run_id": uuid.uuid4().hex[:12],
            "running": True,
            "pid": None,
            # Wall clock: a later server reads it back.
            "started_at": time.time(),
            "eta_seconds": eta,
            "strategy": base_strategy,
            "fill": fill,
            # "request" | "pin" | "default" — which rung of the fill fallback
            # order produced `fill` (see the run endpoint).
            "fill_from": fill_from,
            "dataset": dataset_label,
            "from": from_str,
            "to": to_str,
            "warmup_days": warmup_days,
            "error": None,
            "job": job,
            "finished_at": None,
            "freshness": freshness,
            "segments_total": len(segments),
            "segments_done": 0,
            # What the ETA was scaled on; recorded with the run's wall-time on
            # success so the next ETA for this preset is its own measurement.
            "timing_candles": _estimate_run_candles(base_strategy, dataset),
            "timing_span_days": span_days,
            # Non-null only when the user explicitly unlocked the dataset axis
            # for a constrained strategy. Carried through /api/backtest/status
            # so the UI can badge the result: this run is a deliberate mix, not
            # the preset's published pairing.
            "dataset_override": conflict if (conflict and override) else None,
            "trace": trace_req or None,
            "assets": plan["assets"],
            # Parts of the strategies' split.toml this range touches. A run
            # that leaves design is written to the looks ledger (durability.py).
            "dataset_preset": dataset,
            "revision": _safe_revision(base_strategy, fill, dataset),
            "transplant": plan["transplant"],
            "effective_sources": effective_sources,
        }
        if job:  # the job server's runner writes the looks ledger itself
            self._save_run()
            self._drive(self._follow_job(job))
            return web.json_response({"started": True, "eta_seconds": eta, "job": job})
        # Parts of the strategies' split.toml this range touches. A run that
        # leaves design is written to the looks ledger (durability.py), once
        # per distinct setup: the revision (strategy, fill and engine hashes)
        # is in the key, so an edited knob over the same dates counts again.
        self._bt_run["split_parts"] = record_viz_look(
            STRATEGY_DIR, base_strategy, from_str, to_str,
            f"{dataset_label}|{fill}|{json.dumps(self._bt_run['revision'], sort_keys=True)}")
        self._save_run()
        self._drive(self._run_backtest_task(self._bt_run, env, segments, recompute))
        return web.json_response({
            "started": True,
            "eta_seconds": eta,
            "from": from_str,
            "to": to_str,
            "strategy": base_strategy,
            "fill": fill,
            "dataset": dataset_label,
            "warmup_days": warmup_days,
            "segments": len(segments),
            "trace": trace_req or None,
        })

    def _submit_run(self, plan: dict, force: bool, project: str = "") -> int:
        """Queue a resolved run on the job server; its job id. A setup that is
        not a preset on disk (a dataset, assets switched off) is written as one,
        named after the preset it came from."""
        preset, sources, kept = plan["strategy"], plan["sources"], plan["assets"]
        extra = {}
        if sources or kept:
            dataset = plan["dataset"]
            text = self._write_ui_strategy(
                preset, sources or plan["effective_sources"],
                _dataset_fee_schedule(dataset) if sources else None,
                _dataset_contracts(dataset) if sources else None,
                kept or _instrument_assets(preset, dataset),
                _dataset_account(dataset) if sources else None,
            ).read_text()
            name = preset.removesuffix(".toml") + "@" + dataset.removesuffix(".toml")
            if kept:
                name += "+" + "+".join(re.sub(r"[^A-Za-z0-9]+", "-", a) for a in kept)
            preset = name + ".toml"
            extra[preset] = text
        commit, branch = runs_mod.snapshot(STRATEGY_DIR, preset, extra)
        args = [preset, "--fill", plan["fill"], "--from", plan["from"], "--to", plan["to"]]
        if force:
            args.append("--force")
        if plan["warmup_days"] > 0:
            args += ["--", "--warmup-days", str(plan["warmup_days"])]
        env = {k: os.environ[k] for k in ("BACKTEST_BIN", settings.var("TIMEFRAMES")) if os.environ.get(k)}
        dirs = [str(d) for d in (_dataset_data_dirs(plan["dataset"]) or [])] if sources else []
        if dirs and dirs != ENGINE_DEFAULT_DATA_DIRS:
            env[settings.var("DATA_DIRS")] = " ".join(dirs)
        return runs_mod.submit(commit, branch, args, env, project)

    async def _follow_job(self, jid: int) -> None:
        """Wait for a queued run and note the record it made in self._bt_run,
        where /api/backtest/status reads it."""
        async with self._backtest_lock:
            run, misses, error, log = self._bt_run, 0, None, ""
            while True:
                try:
                    j = await asyncio.to_thread(runs_mod.job, jid)
                    misses = 0
                except (OSError, ValueError) as e:
                    misses += 1  # a restarting server requeues the job
                    if misses > 60:
                        error = f"lost the job server while running job {jid}: {e}"
                        break
                    await asyncio.sleep(0.5)
                    continue
                run["queued"] = j["state"] == "queued"
                if run["queued"]:
                    run["started_at"] = time.time()
                elif j["state"] != "running":
                    try:
                        log = await asyncio.to_thread(runs_mod.job_log, jid)
                    except OSError as e:
                        error = f"job {jid}: {e}"
                    break
                await asyncio.sleep(0.25)
            if not error and j["state"] != "done":
                error = f"job {jid} {j['state']}: {log[-800:]}"
            elif not error and not j.get("record"):
                error = f"job {jid} finished without a record: {log[-400:]}"
            cached = "not rerun" in log
            run.update(running=False, finished_at=time.time(), segments_done=1, error=error,
                       run=None if error else j["record"], cached=cached)
            self._save_run()
            if not error and not cached:
                _record_observed_timing(run["strategy"], run["fill"], j["finished"] - j["started"],
                                        run.get("timing_candles") or 0, run.get("timing_span_days"))

    # ── A run outlives the server ───────────────────────────────────────────
    # Three things together keep a run going when the server stops: its own
    # session (a signal to the server's group does not reach it), a plain Popen
    # (asyncio kills the children it owns when the loop closes) and stderr in a
    # file (a pipe dies with its reader, and the engine with its next log line).
    # The run's record is on disk, and it writes its report to a file only it
    # names, so the next server can tell whether it finished.

    def _run_state_path(self) -> Path:
        return self.backtest_path.with_name(self.backtest_path.stem + ".run.json")

    def _run_log_path(self) -> Path:
        return self.backtest_path.with_name(self.backtest_path.stem + ".run.log")

    def _staged_path(self, run: dict) -> Path:
        """Where a run writes its report until it has succeeded."""
        return self.backtest_path.with_name(f"{self.backtest_path.stem}.run-{run['run_id']}.json")

    def _segment_paths(self, run: dict) -> list[Path]:
        stem = self.backtest_path.stem
        return [self.backtest_path.with_name(f"{stem}.seg{i}.json") for i in range(run["segments_total"])]

    def _save_run(self) -> None:
        """Mirror the run record to disk. A failure costs only the re-attach."""
        path = self._run_state_path()
        tmp = path.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps(self._bt_run, default=str))
            os.replace(tmp, path)
        except OSError:
            logger.warning("could not save the backtest run state", exc_info=True)

    def _unfinished_run(self) -> dict | None:
        """The record of a run that was going when the last server stopped."""
        try:
            run = json.loads(self._run_state_path().read_text())
        except (OSError, ValueError):
            return None
        whole = isinstance(run, dict) and run.get("running") is True and (
            isinstance(run.get("run_id"), str) and run["run_id"].isalnum()
            and isinstance(run.get("segments_total"), int)
            and isinstance(run.get("started_at"), (int, float)))
        return run if whole else None

    @staticmethod
    def _pid_alive(pid: object) -> bool:
        if not isinstance(pid, int) or pid <= 0:
            return False
        try:  # an exited process nobody has reaped still answers a signal
            return Path(f"/proc/{pid}/stat").read_bytes().rpartition(b")")[2].split()[0] != b"Z"
        except (OSError, IndexError):
            pass
        try:
            os.kill(pid, 0)
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def _run_log(self) -> str:
        try:
            return self._run_log_path().read_text(errors="replace")
        except OSError:
            return ""

    def adopt_run(self) -> None:
        """At startup: pick up the run the last server left behind, if any."""
        run = self._unfinished_run()
        if run is None:
            return
        run["adopted"] = True
        self._bt_run = run
        self._drive(self._follow_job(run["job"]) if run.get("job") else self._watch_left_run(run))

    async def _watch_left_run(self, run: dict) -> None:
        """Wait for a run this server did not start, then settle it. There is no
        exit code to read, so what it produced decides."""
        async with self._backtest_lock:
            while self._pid_alive(run.get("pid")):
                await asyncio.sleep(0.5)
            if run["segments_total"] > 1:
                # The later segments and the merge were the old server's job.
                error = (f"the server restarted during segment {run.get('segments_done', 0) + 1}/"
                         f"{run['segments_total']}; run it again for the full range")
            else:
                error = await self._finish_run(run, [])
                if error:
                    error = f"the run ended while the server was down: {error}"
            self._end_run(run, error)

    def _drive(self, work) -> None:
        """Run a coroutine that carries a run to its end, whatever happens to it."""
        async def guarded() -> None:
            try:
                await work
            except Exception as e:
                logger.exception("backtest task crashed")
                self._end_run(self._bt_run, f"{type(e).__name__}: {e}")
        self._run_task = asyncio.create_task(guarded())

    def _end_run(self, run: dict, error: str | None) -> None:
        run.update(running=False, finished_at=time.time(), pid=None, error=error)
        if error:
            run["cached"] = False
        for path in (*self._segment_paths(run), self._staged_path(run)):
            path.unlink(missing_ok=True)
        self._save_run()

    async def _run_backtest_task(
        self, run: dict, env: dict, segments: list[tuple[str, str]], recompute: bool = False,
    ) -> None:
        """Run backtest.sh to completion and publish its report.

        Holds _backtest_lock for the run's lifetime, so a second one gets 409.
        Segments (see _rewarm_segments) run one after the other, each into its
        own file, and are merged only after every one succeeded: a failure
        midway never leaves a partial run posing as the result.
        """
        async with self._backtest_lock:
            stitched = len(segments) > 1
            paths = self._segment_paths(run) if stitched else [self._staged_path(run)]
            docs: list[dict] = []
            # True while every segment so far came back as a kept report.
            run["cached"] = True
            for i, (seg_from, seg_to) in enumerate(segments):
                run["segments_done"] = i
                seg_env = {**env, settings.var("BACKTEST_JSON"): str(paths[i].resolve())}
                trace = run.get("trace")
                if trace and trace["segment"] == i:
                    seg_env[settings.var("TRACE_DIR")] = trace["dir"]
                    seg_env[settings.var("TRACE_DETAIL")] = trace["detail"]
                # backtest.sh forwards what it does not know to the engine.
                # No --warmup-days = the engine's full-history default.
                argv = ["scripts/backtest.sh", "--from", seg_from, "--to", seg_to]
                if run["warmup_days"] > 0:
                    argv += ["--warmup-days", str(run["warmup_days"])]
                if recompute:
                    argv += ["--recompute"]
                note = f" (segment {i + 1}/{len(segments)} {seg_from}..{seg_to})" if stitched else ""
                try:
                    with self._run_log_path().open("wb") as log:
                        proc = subprocess.Popen(  # noqa: S603
                            argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log,
                            env=seg_env, start_new_session=True)
                except OSError as e:
                    logger.exception("backtest launch failed")
                    return self._end_run(run, f"{type(e).__name__}: {e}")
                run["pid"] = proc.pid
                self._save_run()
                while proc.poll() is None:
                    await asyncio.sleep(0.1)
                if proc.returncode != 0:
                    return self._end_run(
                        run, f"backtest failed (rc={proc.returncode}){note}: {self._run_log()[-800:]}")
                run["cached"] = run["cached"] and BT_REUSED_MARKER in self._run_log()
                if stitched:
                    try:
                        docs.append(json.loads(paths[i].read_text()))
                    except (OSError, ValueError) as e:
                        return self._end_run(run, f"segment report unreadable{note}: {type(e).__name__}: {e}")
            run["segments_done"] = len(segments)
            self._end_run(run, await self._finish_run(run, docs))

    async def _finish_run(self, run: dict, docs: list[dict]) -> str | None:
        """Turn a completed run's staged report into the result every page
        reads: merge, stamp, publish, label. An error message, or None."""
        staged = self._staged_path(run)
        run["cached"] = bool(run.get("cached")) and BT_REUSED_MARKER in self._run_log()
        trace = run.get("trace")
        try:
            # The trace manifest names the report by the hash the engine wrote.
            engine_sha = await asyncio.to_thread(_file_sha256, staged) if trace else None
            if docs:
                staged.write_text(json.dumps(_merge_backtest_sidecars(docs)))
            if run.get("transplant"):
                error = await self._transplant(run["transplant"], staged)
                if error:
                    return error
            doc = json.loads(staged.read_text())
            # The freshness of the data the run was launched on travels with the
            # result, so one built on incomplete data stays flagged. `sources`
            # is what the chart needs to draw the candles the engine traded on.
            if run.get("freshness") is not None:
                doc["data_freshness"] = run["freshness"]
            if run.get("effective_sources") and not doc.get("sources"):
                doc["sources"] = {
                    a: {"files": list(c.get("files") or []), "scale": float(c.get("scale", 1.0)),
                        "offset": float(c.get("offset", 0.0))}
                    for a, c in run["effective_sources"].items()}
            staged.write_text(json.dumps(doc))
            os.replace(staged, self.backtest_path)
        except (OSError, ValueError) as e:
            return f"the backtest left no readable report: {type(e).__name__}: {e}"
        run["generated_at"] = int(self.backtest_path.stat().st_mtime)
        # A reused result took no engine time and teaches the ETA nothing.
        if not run["cached"] and not run.get("adopted"):
            _record_observed_timing(run["strategy"], run["fill"], time.time() - run["started_at"],
                                    run.get("timing_candles") or 0, run.get("timing_span_days"))
        self._write_backtest_meta(run)
        if trace:
            try:
                restamp_manifest(Path(trace["dir"]), engine_sha, self.backtest_path)
            except OSError:
                logger.exception("failed to restamp trace manifest")
        return None

    async def _transplant(self, transplant: dict, report: Path) -> str | None:
        """Re-grade a report on the `graded_on` dataset's bars, in place. A
        failure fails the run: the report as detected must not pose as the
        transplanted result."""
        try:
            proc = await asyncio.create_subprocess_exec(
                "uv", "run", "scripts/transplant_lens.py", "--sidecar", str(report),
                "--dataset", str(DATASET_DIR / transplant["graded_on"]), "--fees", transplant["fees"],
                "--emit-sidecar", str(report),
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
            _, err = await proc.communicate()
        except Exception as e:
            logger.exception("transplant lens launch failed")
            return f"transplant lens failed: {type(e).__name__}: {e}"
        if proc.returncode != 0:
            return f"transplant lens failed (rc={proc.returncode}): {err.decode('utf-8', errors='replace')[-800:]}"
        return None

    def _write_backtest_meta(self, run: dict) -> None:
        """Record which axes made the report in a small side JSON, so results
        stay labeled after a reload (the engine's report has no fill slot)."""
        # Everything but these is reproducibility or provenance, not part of
        # the uid: strategy, fill, dataset, from, to, assets.
        meta = {k: run.get(k) for k in (
            "strategy", "fill", "fill_from", "dataset", "from", "to", "warmup_days", "generated_at",
            # Non-null when the run deliberately ignored the strategy's dataset
            # constraint: a mixed pairing must not read as the published one.
            "dataset_override",
            # The dataset preset (the label may be a stem join); with the
            # revision below, what a traced re-run rebuilds and checks.
            "dataset_preset", "assets")}
        meta["rewarm_segments"] = run["segments_total"] if run["segments_total"] > 1 else None
        meta.update(run.get("revision") or {})
        meta["uid"] = _backtest_uid(meta)
        try:
            self._backtest_meta_path().write_text(json.dumps(meta))
        except OSError:
            logger.exception("failed to write backtest meta sidecar")

    def _backtest_meta_path(self) -> Path:
        """Side JSON (alongside the sidecar) recording the last run's axes."""
        return self.backtest_path.with_name(self.backtest_path.stem + ".meta.json")

    def _load_backtest_meta(self) -> dict | None:
        """The last UI run's strategy × fill × dataset, or None if unrecorded.

        Injects `uid`, the canonical single-token descriptor of the run
        (see _backtest_uid) — computed at load time so meta files written
        before the uid existed get one too.
        """
        p = self._backtest_meta_path()
        if not p.exists():
            return None
        try:
            with p.open() as f:
                meta = json.load(f)
        except (OSError, ValueError):
            return None
        if isinstance(meta, dict):
            meta["uid"] = _backtest_uid(meta)
        return meta

    def _running_backtest(self) -> dict | None:
        """The backtest this viz is running now, in the shape of a queue job."""
        run = self._bt_run
        if not self._backtest_lock.locked() or not run or not run.get("running") or run.get("job"):
            return None
        return {"id": None, "state": "running", "preset": run.get("strategy"), "branch": "", "note": "run in the viz",
                "args": [], "seconds": round(time.time() - run["started_at"])}

    async def _backtest_of(self, request: web.Request) -> tuple[Path, dict | None]:
        """The trades file and axes of the backtest a request is about: the
        saved record named by ?run=<id>, else the one the viz ran last."""
        rid = request.query.get("run") or "current"
        if rid == "current":
            return self.backtest_path, self._load_backtest_meta()
        rec = self.saved_runs.record(rid)
        if rec is None:
            raise web.HTTPNotFound(text=json.dumps({"error": f"no saved run {rid}"}), content_type="application/json")
        preset = await asyncio.to_thread(self.saved_runs.preset, rec)
        extra = (rec.get("inputs") or {}).get("extra") or []
        warmup = extra[extra.index("--warmup-days") + 1] if "--warmup-days" in extra[:-1] else 0
        meta = {"run": rid, "strategy": rec.get("preset"), "fill": rec.get("fill"), "dataset": DEFAULT_DATASET,
                "from": rec.get("from"), "to": rec.get("to"), "warmup_days": warmup,
                "preset_path": str(preset) if preset else None,
                "sources": _read_strategy_assets_sources(str(preset))["sources"] if preset else {}}
        return self.saved_runs.trades_path(rid), {**meta, "uid": _backtest_uid(meta)}

    def _backtest_source_override(self, asset: str) -> dict | None:
        """Per-asset data-source override embedded in the last backtest JSON.

        The rust backtester writes a `sources` map (asset -> {files, scale,
        offset}) into data/backtest_trades.json for any asset backed by a donor
        feed. Returns that entry so the chart renders the same scaled candles
        the engine traded on; None for assets with no override (read raw).
        """
        if not self.backtest_path.exists():
            return None
        try:
            with self.backtest_path.open() as f:
                report = json.load(f)
        except (json.JSONDecodeError, OSError):
            return None
        sources = report.get("sources") or {}
        return sources.get(asset)

    async def _api_chart(self, request: web.Request) -> web.Response:
        """Return candles for a trade's window.

        Query params:
          asset          (required) e.g. NQ, BTC
          entry          (required) epoch seconds of entry
          exit           (optional) epoch seconds of exit; if omitted the
                         window runs from entry to the latest available bar.
          pad_minutes    (optional, default 60)
          source         (optional) "live" | "backtest" — when "backtest", apply
                         the donor source mapping from the last backtest JSON.
          files          (optional) comma-separated donor stem(s); when given,
                         overrides the source mapping for THIS request (lets the
                         frontend preview a different source/scale live).
          scale, offset  (optional) price transform paired with `files`.
        """
        try:
            asset = request.query["asset"]
            entry = int(request.query["entry"])
        except (KeyError, ValueError):
            return web.json_response(
                {"error": "asset and entry are required"}, status=400,
            )
        chart_source = request.query.get("source", "live")
        # The run whose prices the chart must match: the per-trade trace the
        # link names, else the last backtest.
        run = info = None
        if chart_source == "backtest":
            if request.query.get("trace"):
                info = self.trade_replay.cache.run_info(request.query["trace"])
            run = info or (await self._backtest_of(request))[1]
        # An explicit `files` param (from the frontend source editor) wins over
        # the saved backtest mapping, so edits re-render without a re-run.
        files_raw = request.query.get("files", "").strip()
        if files_raw:
            try:
                override = {
                    "files": [s for s in files_raw.split(",") if s],
                    "scale": float(request.query.get("scale", "1") or 1.0),
                    "offset": float(request.query.get("offset", "0") or 0.0),
                }
            except ValueError:
                return web.json_response(
                    {"error": "scale/offset must be numeric"}, status=400,
                )
        elif chart_source == "backtest" and request.query.get("trace"):
            # A per-trade trace's chart: the source map of the run it re-ran,
            # whatever backtest is loaded now.
            override = (info.get("sources") or {}).get(asset) if info else self._backtest_source_override(asset)
        elif chart_source == "backtest" and run and run.get("run"):
            override = run["sources"].get(asset)
            run = {**run, "strategy": run["preset_path"], "dataset": None}
        elif chart_source == "backtest":
            override = self._backtest_source_override(asset)
        else:
            override = None
        exit_raw = request.query.get("exit", "").strip()
        exit_: int | None
        try:
            exit_ = int(exit_raw) if exit_raw else None
        except ValueError:
            exit_ = None

        pad_min = int(request.query.get("pad_minutes", 60))
        window_start = datetime.fromtimestamp(entry - pad_min * 60, tz=UTC)
        if exit_ is not None:
            window_end = datetime.fromtimestamp(exit_ + pad_min * 60, tz=UTC)
        else:
            # Open trade: chart through "now" so user sees price action since entry.
            window_end = datetime.now(tz=UTC)

        candles, source = await _get_candles(
            asset, window_start, window_end, override=override, fetch=self._fetch_candles,
        )
        # A roll-adjusted run reports every price on the adjusted scale; the
        # candles go onto it too, or the trade is drawn off the bars.
        # A series the engine traded one contract at a time was never adjusted.
        if run and asset in (info["by_contract"] if info and "by_contract" in info else await asyncio.to_thread(
                self.saved_runs.by_contract, (await self._backtest_of(request))[0])):
            run = None
        shift = await asyncio.to_thread(_run_roll_shift, asset, override, run) if candles else None
        if shift:
            for c in candles:
                d = shift(c["time"])
                if d:
                    for k in ("open", "high", "low", "close"):
                        c[k] += d
        return web.json_response({
            "asset": asset,
            "candles": candles,
            "source": source,
            "roll_adjusted": bool(shift),
            "window_start": int(window_start.timestamp()),
            "window_end": int(window_end.timestamp()),
        })

    async def start(self, host: str, port: int) -> None:
        # asyncio.to_thread defaults to min(32, cpus + 4) workers, and a container can report the
        # host's CPUs: up to 32 threads each parsing a big file at once, each peak kept by its own
        # malloc arena. A few workers are plenty for a page with a handful of viewers.
        from concurrent.futures import ThreadPoolExecutor
        asyncio.get_running_loop().set_default_executor(
            ThreadPoolExecutor(max_workers=4, thread_name_prefix="trade-viz")
        )
        runner = web.AppRunner(self._app)
        await runner.setup()
        site = web.TCPSite(runner, host, port)
        await site.start()
        self.adopt_run()
        await self._started()
        logger.info(f"Trade viz running at http://{host}:{port}")


def main() -> None:
    """`viz serve [--host H] [--port P] [--report PATH]`; bare `viz` serves too."""
    import argparse
    import sys

    parser = argparse.ArgumentParser(prog="viz", description="Serve the backtest visualizer.")
    parser.add_argument("--host", default="127.0.0.1", help="bind address")
    parser.add_argument("--port", "-p", type=int, default=8090, help="bind port")
    parser.add_argument("--report", type=Path, default=BACKTEST_PATH,
                        help="JSON report written by the engine (default: data/backtest_trades.json)")
    argv = sys.argv[1:]
    args = parser.parse_args(argv[1:] if argv[:1] == ["serve"] else argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    async def run() -> None:
        await VizServer(backtest_path=args.report).start(args.host, args.port)
        print(f"Backtest viz at http://{args.host}:{args.port}")
        await asyncio.Event().wait()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
