"""Open /replay at one backtest trade's decision, with the state of THAT run.

A full-run trace of a long backtest is gigabytes (about 2.2 MB per asset per
day), so traces are made on demand, one asset at a time:

1. Re-run the loaded backtest exactly: the same strategy, fill lens, dataset,
   window and warmup the run recorded in its meta file, through the same plan
   resolver the run endpoint uses (server._resolve_run_plan), with no data
   sync in between. For a stitched (re-warmed) run, the engine process that
   produced the trade's segment is re-run, not the whole stitch.
2. Trace it with the engine's --trace-asset filter: every asset still runs from
   the same first loaded bar, so cross-asset state (SMT pairs read the sibling
   series) and every trade are unchanged; only the clicked asset's file is
   written, from the first loaded bar (warmup included, no hidden bars) to the
   trade's close day (--trace-to).
3. Verify identity before showing anything: the traced run's trade with the
   clicked opportunity id must equal the clicked trade field for field (entry,
   stop, tp, fill, open/fill/close times, R). The comparison is re-done on every
   open, cached or not, against the sidecar the user is looking at.
4. Locate the decision: the opportunity's admit verdict (`adm.result` of run
   `O{id}`), or for a reclaim re-entry (`{id}_rc`) the `rc.fire` record of the
   watch run `W{id}`; the URL names that bar, run and record index.

Traces are cached under <sidecar>.traces/<trace id>/, where the trace id is the
first 10 hex digits of the traced run's sidecar sha256 (the id /replay links
already carry). Two assets traced from the same run land in one directory.
A key file per (run uid, asset, engine + strategy revision, segment) points at
it, so the second open of any trade on that asset skips the re-run.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import shutil
import time
import tomllib
import uuid
from datetime import date
from pathlib import Path
from urllib.parse import quote

from aiohttp import web

from viz.settings import settings
from viz.trace_store import TraceError, TraceStore, asset_file_name

logger = logging.getLogger(__name__)

TRACE_ID_RE = re.compile(r"^[0-9a-f]{10}$")
# Kinds the /replay cursor skips when counting records on a bar (replay.js
# QUIET_KINDS); the `n` of a frame link counts the others.
QUIET_KINDS = {"snap.levels", "snap.dev", "snap.script", "hook", "lv.prune"}
# Per-asset trace budget for an on-demand trace. One asset over a long run is
# hundreds of MB; the engine default (512) would truncate a late trade.
TRACE_MAX_MB = int(os.environ.get("TRADE_REPLAY_TRACE_MAX_MB", "8192"))
# Whole-cache budget; least recently used traces go first.
CACHE_MAX_BYTES = int(float(os.environ.get("TRADE_REPLAY_CACHE_GB", "6")) * (1 << 30))
# Rough costs of tracing, for the wait estimate and the size warning.
TRACED_RUN_SLOWDOWN = 2.2
TRACE_BYTES_PER_DAY = 2.2e6
INDEX_BYTES_PER_SEC = 33e6
# Floats in two sidecars of one run are byte-identical; the tolerance only
# absorbs a JSON round trip, never a different fill.
REL_TOL = 1e-9


# ── pure helpers (unit-tested) ─────────────────────────────────────────────

def replay_url(trace_id: str, asset: str, b: int, run: str | None, n: int | None = None,
               tf: int | None = None, play: str | None = None) -> str:
    """The /replay frame link, in replay.js frameQuery's key order and escaping.

    `tf` is the chart timeframe in seconds; like frameQuery, the 1m default is
    left out. `play` opens the page focused on that play (the trade's
    opportunity run; the page re-keys it by the setup's dev once it folds the
    link between them).
    """
    parts = [("trace", trace_id), ("asset", asset), ("b", str(int(b)))]
    if run:
        parts.append(("run", run))
        if n is not None:
            parts.append(("n", str(int(n))))
    if tf and int(tf) != 60:
        parts.append(("tf", str(int(tf))))
    if play:
        parts.append(("play", play))
    q = "&".join(f"{k}={quote(v, safe='')}" for k, v in parts)
    return "/replay?" + q.replace("%3A", ":")


def _same(a, b) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b or a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if a == b:
            return True
        return abs(a - b) <= REL_TOL * max(abs(a), abs(b), 1.0)
    return a == b


# The fields the identity card leads with; every other field of the row is
# compared too.
HEADLINE_FIELDS = ("opened_at", "entry", "stop", "tp", "filled_at", "fill", "closed_at",
                   "result", "r_pnl", "gross_r_pnl")


def compare_trades(clicked: dict, traced: dict | None) -> dict:
    """Field-by-field comparison of the clicked trade and the traced run's.

    ok only when the traced trade exists and every field of either row is
    equal. `fields` lists the headline fields first, then the rest.
    """
    if traced is None:
        return {"ok": False, "missing": True, "fields": [],
                "reason": "the traced run has no trade with this opportunity id"}
    keys = [k for k in HEADLINE_FIELDS if k in clicked or k in traced]
    keys += sorted((set(clicked) | set(traced)) - set(keys))
    fields = []
    for k in keys:
        a, b = clicked.get(k), traced.get(k)
        fields.append({"field": k, "clicked": a, "traced": b, "ok": _same(a, b)})
    bad = [f["field"] for f in fields if not f["ok"]]
    return {"ok": not bad, "missing": False, "fields": fields, "differs": bad,
            "reason": None if not bad else "differs in " + ", ".join(bad)}


def _trade_day(t: dict) -> str:
    return str(t.get("opened_at") or "")[:10]


def compare_asset_trades(clicked: list[dict], traced: list[dict], asset: str,
                         day_from: str | None = None, day_to: str | None = None) -> dict:
    """How many of the asset's trades (within a segment's days) agree."""
    def pick(rows):
        out = {}
        for t in rows:
            if t.get("asset") != asset:
                continue
            d = _trade_day(t)
            if (day_from and d < day_from) or (day_to and d > day_to):
                continue
            out[t.get("opportunity_id") or f"{t.get('opened_at')}"] = t
        return out
    a, b = pick(clicked), pick(traced)
    same = sum(1 for k, t in a.items() if k in b and compare_trades(t, b[k])["ok"])
    return {"clicked": len(a), "traced": len(b), "identical": same,
            "all_identical": len(a) == len(b) == same}


def segment_for(segments: list[tuple[str, str]], day: str) -> int | None:
    """Index of the re-warm segment whose report window holds `day`."""
    for i, (a, b) in enumerate(segments):
        if a <= day <= b:
            return i
    return None


# replay.js TF_SEC: the timeframes a record's `tf` names, in seconds.
TF_SEC = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}


def setup_tf(recs: list[dict] | None, hit: dict | None = None) -> int | None:
    """The timeframe a trade's setup was built on, in seconds.

    A v2 opportunity names it in its `opp.min` record (`v.tf`, the model's
    timeframe; its admit records are always stamped 1m). A script strategy
    emits on the setup's own bar, so there the decision record's `tf` is it.
    """
    for r in recs or []:
        if r.get("k") == "opp.min":
            sec = TF_SEC.get(str((r.get("v") or {}).get("tf")))
            if sec:
                return sec
    return TF_SEC.get(str((hit or {}).get("tf")))


def play_of(trade_id: str) -> str:
    """The play a trade's decision link focuses: its opportunity run. A
    reclaim re-entry `{id}_rc` belongs to the play of the trade it re-enters."""
    return "O" + (trade_id[: -len("_rc")] if trade_id.endswith("_rc") else trade_id)


def locate_decision(records_of, trade_id: str) -> dict:
    """The frame of a trade's decision.

    `records_of(run)` returns the run's records (or None when the run is not in
    the trace). A reclaim re-entry `{id}_rc` is decided by the `rc.fire` record
    of watch run `W{id}`; any other trade by the `adm.result` record of its
    opportunity run `O{id}`. `n` is the record's index among the run's records
    on that bar, counted the way /replay's cursor counts them. `tf` is the
    setup's timeframe in seconds (None when the trace does not say), so the
    link opens the chart on the candles the setup was read from; a re-entry
    takes it from the trade it re-enters.
    """
    cands = []
    orig = trade_id
    if trade_id.endswith("_rc"):
        orig = trade_id[: -len("_rc")]
        cands.append(("W" + orig, lambda r: r.get("k") == "rc.fire"
                      and ((r.get("v") or {}).get("id") in (None, trade_id))))
    cands.append(("O" + trade_id, lambda r: r.get("k") == "adm.result"))
    for run, want in cands:
        recs = records_of(run)
        if not recs:
            continue
        hit = next((r for r in recs if want(r)), None)
        kind = hit.get("k") if hit else None
        if hit is None:
            hit = recs[0]
        b = int(hit.get("b", 0))
        here = [r for r in recs if int(r.get("b", 0)) == b and r.get("k") not in QUIET_KINDS]
        n = next((i for i, r in enumerate(here) if r is hit), None)
        tf = setup_tf(records_of("O" + orig), hit) if run.startswith("W") else setup_tf(recs, hit)
        return {"run": run, "b": b, "n": n, "kind": kind, "tf": tf}
    raise TraceError(f"no decision run for {trade_id} in the trace", status=404)


def strategy_files(preset: Path) -> list[Path]:
    """The preset plus every file it pulls in (engine/base tomls, the script)."""
    out: list[Path] = []
    todo = [Path(preset)]
    while todo:
        p = todo.pop()
        try:
            p = p.resolve()
        except OSError:
            continue
        if p in out or not p.is_file():
            continue
        out.append(p)
        if p.suffix != ".toml":
            continue
        try:
            doc = tomllib.loads(p.read_text())
        except (OSError, tomllib.TOMLDecodeError):
            continue
        for key in ("engine", "base"):
            v = doc.get(key)
            if isinstance(v, str):
                todo.append(p.parent / v)
        strat = doc.get("strategy")
        if isinstance(strat, dict) and isinstance(strat.get("script"), str):
            todo.append(p.parent / strat["script"])
    return sorted(out)


_sha_cache: dict[tuple, str] = {}


def file_sha256(path: Path) -> str | None:
    try:
        st = path.stat()
    except OSError:
        return None
    key = (str(path), st.st_size, st.st_mtime_ns)
    sha = _sha_cache.get(key)
    if sha is None:
        h = hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        sha = h.hexdigest()
        _sha_cache[key] = sha
    return sha


def revision(repo: Path, strategy_path: Path, fill_path: Path, dataset_path: Path | None) -> dict:
    """What decides a run's trades besides its axes and data: engine binary
    and every strategy/fill/dataset file it reads."""
    files = strategy_files(strategy_path) + [fill_path.resolve()]
    if dataset_path is not None:
        files.append(dataset_path.resolve())
    h = hashlib.sha256()
    for f in files:
        h.update(str(f.name).encode())
        h.update((file_sha256(f) or "missing").encode())
    return {"engine_sha256": file_sha256(settings.engine_binary()), "strategy_rev": h.hexdigest()}


# ── cache ──────────────────────────────────────────────────────────────────

class TraceCache:
    """<root>/<trace id>/ trace dirs plus <root>/keys/<key>.json pointers."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def dir_for(self, trace_id: str) -> Path | None:
        if not trace_id or not TRACE_ID_RE.match(trace_id):
            return None
        d = self.root / trace_id
        return d if (d / "manifest.json").is_file() else None

    def key_path(self, key: str) -> Path:
        return self.root / "keys" / f"{key}.json"

    def read_key(self, key: str) -> dict | None:
        try:
            return json.loads(self.key_path(key).read_text())
        except (OSError, ValueError):
            return None

    def write_key(self, key: str, body: dict) -> None:
        p = self.key_path(key)
        p.parent.mkdir(parents=True, exist_ok=True)
        _write_json(p, body)

    def touch(self, trace_id: str) -> None:
        d = self.root / trace_id
        try:
            (d / ".used").write_text(str(time.time()))
        except OSError:
            pass

    def install(self, tmp_trace: Path, sidecar: Path, run_info: dict, asset: str) -> str:
        """Move a fresh single-asset trace into the cache; returns its trace id."""
        manifest = json.loads((tmp_trace / "manifest.json").read_text())
        sha = manifest.get("sidecar_sha256") or ""
        if file_sha256(sidecar) != sha:
            raise TraceError("traced sidecar does not match its trace manifest", status=500)
        trace_id = sha[:10]
        entry = (manifest.get("assets") or {}).get(asset)
        if entry is None:
            raise TraceError(f"the traced run wrote no trace for {asset}", status=500)
        entry["trace_from"] = manifest.get("trace_from")
        entry["trace_to"] = manifest.get("trace_to")
        src = tmp_trace / (entry.get("file") or asset_file_name(asset))
        final = self.root / trace_id
        if (final / "manifest.json").is_file():
            # Another asset of the same run (same sidecar bytes): add this
            # asset's file and manifest entry beside it.
            old = json.loads((final / "manifest.json").read_text())
            old.setdefault("assets", {})[asset] = entry
            os.replace(src, final / src.name)
            idx = final / (src.name + ".idx.json")
            idx.unlink(missing_ok=True)
            _write_json(final / "manifest.json", old)
        else:
            final.parent.mkdir(parents=True, exist_ok=True)
            manifest["assets"] = {asset: entry}
            manifest["sidecar"] = "sidecar.json"
            stage = self.root / f".stage-{uuid.uuid4().hex[:8]}"
            stage.mkdir()
            os.replace(src, stage / src.name)
            shutil.copyfile(sidecar, stage / "sidecar.json")
            _write_json(stage / "manifest.json", manifest)
            _write_json(stage / "run.json", run_info)
            # Installs are serialized by TradeReplay's lock, so nothing else
            # creates this directory between the check above and here.
            os.replace(stage, final)
        self.touch(trace_id)
        return trace_id

    def checks(self, trace_id: str) -> dict:
        d = self.dir_for(trace_id)
        if d is None:
            return {}
        try:
            return json.loads((d / "checks.json").read_text())
        except (OSError, ValueError):
            return {}

    def record_check(self, trace_id: str, trade_id: str, body: dict) -> None:
        d = self.dir_for(trace_id)
        if d is None:
            return
        checks = self.checks(trace_id)
        checks[trade_id] = body
        _write_json(d / "checks.json", checks)

    def run_info(self, trace_id: str) -> dict:
        d = self.dir_for(trace_id)
        if d is None:
            return {}
        try:
            return json.loads((d / "run.json").read_text())
        except (OSError, ValueError):
            return {}

    def evict(self, keep: set[str]) -> list[str]:
        """Drop least recently used trace dirs while the cache is over budget."""
        dirs = []
        total = 0
        for d in self.root.iterdir() if self.root.is_dir() else []:
            if not d.is_dir() or not TRACE_ID_RE.match(d.name):
                continue
            size = sum(f.stat().st_size for f in d.iterdir() if f.is_file())
            used = (d / ".used").stat().st_mtime if (d / ".used").exists() else d.stat().st_mtime
            dirs.append((used, d, size))
            total += size
        gone = []
        for _used, d, size in sorted(dirs):
            if total <= CACHE_MAX_BYTES:
                break
            if d.name in keep:
                continue
            shutil.rmtree(d, ignore_errors=True)
            total -= size
            gone.append(d.name)
        return gone


def _write_json(path: Path, body) -> None:
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    tmp.write_text(json.dumps(body, indent=1))
    os.replace(tmp, path)


def _load_trades(path: Path) -> list[dict]:
    with Path(path).open() as f:
        doc = json.load(f)
    return list(doc.get("trades") or [])


def _find(trades: list[dict], trade_id: str) -> dict | None:
    return next((t for t in trades if t.get("opportunity_id") == trade_id), None)


# ── jobs ───────────────────────────────────────────────────────────────────

class TradeReplay:
    """POST /api/trade-replay {trade} starts (or answers from cache) the traced
    re-run for one trade of the loaded backtest; GET /api/trade-replay/status
    ?job= polls it."""

    def __init__(self, server, repo: Path) -> None:
        self.server = server
        self.repo = Path(repo)
        self.jobs: dict[str, dict] = {}
        self.by_key: dict[str, str] = {}
        self._lock = asyncio.Lock()
        self._stores: dict[str, TraceStore] = {}

    @property
    def cache(self) -> TraceCache:
        p = Path(self.server.backtest_path).resolve()  # the engine may run in another folder
        return TraceCache(p.with_name(p.stem + ".traces"))

    def register(self, router) -> None:
        router.add_post("/api/trade-replay", self.start)
        router.add_get("/api/trade-replay/status", self.status)

    # The TraceApi resolver: a cached trace by id.
    def resolve(self, trace_id: str) -> tuple[Path, Path] | None:
        d = self.cache.dir_for(trace_id)
        return (d, d / "sidecar.json") if d else None

    def store(self, trace_id: str) -> TraceStore:
        d = self.cache.dir_for(trace_id)
        if d is None:
            raise TraceError(f"trace {trace_id} is not on this server", status=404)
        st = self._stores.get(trace_id)
        if st is None or st.dir != d:
            st = TraceStore(d, d / "sidecar.json")
            self._stores = {trace_id: st}  # one index in memory at a time
        return st

    async def status(self, request: web.Request) -> web.Response:
        job = self.jobs.get(request.query.get("job", ""))
        if job is None:
            return web.json_response({"error": "no such job"}, status=404)
        return web.json_response(self._public(job))

    def _public(self, job: dict) -> dict:
        out = {k: v for k, v in job.items() if not k.startswith("_")}
        if job.get("state") in ("running", "indexing", "verifying", "queued"):
            out["elapsed"] = round(time.monotonic() - job["_t0"], 1)
        return out

    async def start(self, request: web.Request) -> web.Response:
        try:
            payload = await request.json() if request.body_exists else {}
        except Exception:
            payload = {}
        trade_id = str(payload.get("trade") or "").strip()
        if not trade_id:
            return web.json_response({"error": "trade (opportunity id) is required"}, status=400)
        try:
            spec = await asyncio.to_thread(self._spec, trade_id, payload.get("dataset"), payload.get("run"))
        except TraceError as e:
            return web.json_response({"error": str(e), **e.extra}, status=e.status)
        key = spec["key"]
        running = self.by_key.get(key)
        if running and self.jobs.get(running, {}).get("state") in ("queued", "running", "indexing"):
            # The same trace is already being made: poll that job.
            return web.json_response(self._public(self.jobs[running]))
        job = {"id": uuid.uuid4().hex[:12], "trade": trade_id, "asset": spec["asset"],
               "uid": spec["uid"], "state": "queued", "phase": "checking the cache",
               "eta": spec["eta"], "warnings": spec["warnings"], "_t0": time.monotonic()}
        self.jobs[job["id"]] = job
        self.by_key[key] = job["id"]
        for old in list(self.jobs)[:-50]:  # keep the last 50 jobs pollable
            self.jobs.pop(old, None)
        # A cache hit answers in this request; a miss runs in the background.
        hit = await asyncio.to_thread(self._try_cache, spec, job)
        if not hit:
            asyncio.create_task(self._run(spec, job))
        return web.json_response(self._public(job))

    def _saved_spec(self, trade_id: str, rid: str) -> dict:
        """What the traced re-run of a saved record needs. It is re-run the way
        it was made: the files of its commit, its engine, its data dirs."""
        from viz import runs as runs_mod
        from viz import server as srv

        saved = self.server.saved_runs
        rec = saved.record(rid)
        preset = saved.preset(rec) if rec else None
        if preset is None:
            raise TraceError(f"run {rid} or the files of its commit are not in the store", status=404)
        sidecar = saved.trades_path(rid)
        trades = _load_trades(sidecar)
        clicked = _find(trades, trade_id)
        if clicked is None:
            raise TraceError(f"trade {trade_id} is not in run {rid}", status=404)
        inputs, asset, warnings = rec.get("inputs") or {}, clicked.get("asset"), []
        engine = Path((rec.get("engine") or {}).get("binary") or "")
        if not engine.is_file():
            engine = settings.engine_binary()
        engine_sha = file_sha256(engine)
        if engine_sha != inputs.get("engine_sha"):
            warnings.append("the engine binary has changed since this backtest ran")
        extra = inputs.get("extra") or []
        warmup = int(extra[extra.index("--warmup-days") + 1]) if "--warmup-days" in extra[:-1] else 0
        last = max(str(t.get("closed_at") or t.get("opened_at") or "")[:10] for t in trades)
        seg_from, seg_to = rec.get("from") or _trade_day(trades[0]), rec.get("to") or last
        trace_to = min(max(str(clicked.get("closed_at") or "")[:10], _trade_day(clicked)), seg_to)
        env = {k: v for k, v in os.environ.items() if not k.startswith(settings.var(""))}
        root = preset
        for _ in Path(rec["preset"]).parts:
            root = root.parent
        env.update({settings.var("STRATEGIES_DIR"): str(root), settings.var("STRATEGY"): str(preset),
                    settings.var("FILL"): str(root / "fill" / rec["fill"]), "BACKTEST_BIN": str(engine)})
        for key, name in (("timeframes", settings.var("TIMEFRAMES")), ("data_dirs", settings.var("DATA_DIRS"))):
            if inputs.get(key):
                env[name] = inputs[key]
        plan = {"strategy": str(preset), "fill": rec["fill"], "dataset": None, "dataset_label": "saved", "env": env,
                "effective_sources": srv._read_strategy_assets_sources(str(preset))["sources"]}
        rev = {"engine_sha256": engine_sha, "strategy_rev": rid}
        key_doc = {"run": rid, "asset": asset, **rev}
        days = (date.fromisoformat(trace_to) - date.fromisoformat(seg_from)).days + 1 + warmup
        eta = {"run": round(max(5.0, days / 60) * TRACED_RUN_SLOWDOWN, 1),
               "index": round(days * TRACE_BYTES_PER_DAY / INDEX_BYTES_PER_SEC, 1)}
        return {"trade_id": trade_id, "asset": asset, "clicked": clicked, "clicked_trades": trades,
                "clicked_sha": file_sha256(sidecar), "uid": f"{rec['preset']} ({rid})", "meta": {}, "plan": plan,
                "warmup": warmup, "segment": (seg_from, seg_to), "segment_index": 0, "segments": 1,
                "trace_to": trace_to,
                "key": hashlib.sha256(json.dumps(key_doc, sort_keys=True).encode()).hexdigest()[:24],
                "key_doc": key_doc, "rev": rev, "eta": eta, "warnings": warnings, "cwd": runs_mod.RUNS_WORKSPACE}

    def _spec(self, trade_id: str, dataset_hint: str | None, run: str | None = None) -> dict:
        """Everything the traced re-run needs, from the loaded run's meta, or
        from the saved record `run` names."""
        from viz import server as srv

        if run and run != "current":
            return self._saved_spec(trade_id, run)
        s = self.server
        meta = s._load_backtest_meta()
        if not meta:
            raise TraceError("the loaded backtest has no recorded setup (meta file missing); "
                             "re-run it from the form", status=409)
        sidecar = Path(s.backtest_path)
        try:
            clicked_trades = _load_trades(sidecar)
        except (OSError, ValueError) as e:
            raise TraceError(f"loaded backtest unreadable: {e}", status=409) from None
        clicked = _find(clicked_trades, trade_id)
        if clicked is None:
            raise TraceError(f"trade {trade_id} is not in the loaded backtest ({meta.get('uid')}); "
                             "it was probably re-run since this page loaded, so reload the page "
                             "and pick the trade again", status=404)
        asset = clicked.get("asset")
        payload = {"strategy": meta.get("strategy"), "fill": meta.get("fill"),
                   "from": meta.get("from"), "to": meta.get("to"),
                   "allow_dataset_override": bool(meta.get("dataset_override")),
                   "assets": meta.get("assets")}
        datasets = srv._list_datasets()
        cands = [meta.get("dataset_preset"), dataset_hint,
                 f"{meta.get('dataset')}.toml"]
        cands += [d for d in datasets if not srv._read_dataset_sources(d)]
        plan = None
        tried = []
        for c in cands:
            if not c or c in tried or c not in datasets:
                continue
            tried.append(c)
            p = s._resolve_run_plan({**payload, "dataset": c})
            # The meta names the dataset by the label the run printed: the
            # preset's own name (older runs, and source-carrying datasets) or
            # the strategy's source stems for a sourceless one.
            named = meta.get("dataset") in (c, c.removesuffix(".toml"))
            if isinstance(p, dict) and (p["dataset_label"] == meta.get("dataset") or named):
                plan = p
                break
        if plan is None:
            raise TraceError(f"cannot rebuild the loaded run's dataset {meta.get('dataset')!r} "
                             f"from the dataset presets (tried {', '.join(tried) or 'none'})",
                             status=409)
        if plan["transplant"]:
            raise TraceError("a transplant-lens run is re-graded after the engine; its decisions "
                             "cannot be traced to these trades", status=409)
        warnings = []
        warmup = meta.get("warmup_days")
        if warmup is None:
            warmup = plan["warmup_days"]
        elif warmup != plan["warmup_days"]:
            warnings.append(f"the preset's warmup is now {plan['warmup_days']} days; "
                            f"re-running with the {warmup} the run used")
        segments = plan["segments"]
        if meta.get("rewarm_segments") in (None, 1) and len(segments) != 1:
            segments = [(plan["from"], plan["to"])]
        seg_i = segment_for(segments, _trade_day(clicked))
        if seg_i is None:
            raise TraceError(f"trade {trade_id} opened outside the run's window", status=409)
        seg_from, seg_to = segments[seg_i]
        close_day = str(clicked.get("closed_at") or "")[:10] or seg_to
        trace_to = min(max(close_day, _trade_day(clicked)), seg_to)
        strat_path = srv.STRATEGY_DIR / plan["strategy"]
        rev = revision(self.repo, strat_path, srv.FILL_DIR / plan["fill"],
                       srv.DATASET_DIR / plan["dataset"])
        if meta.get("engine_sha256") and meta["engine_sha256"] != rev["engine_sha256"]:
            warnings.append("the engine binary has changed since this backtest ran")
        if meta.get("strategy_rev") and meta["strategy_rev"] != rev["strategy_rev"]:
            warnings.append("the strategy files have changed since this backtest ran")
        key_doc = {"uid": meta.get("uid"), "dataset": plan["dataset"], "warmup": warmup,
                   "segment": [seg_from, seg_to], "asset": asset, **rev}
        key = hashlib.sha256(json.dumps(key_doc, sort_keys=True).encode()).hexdigest()[:24]
        try:
            days = (date.fromisoformat(trace_to) - date.fromisoformat(seg_from)).days + 1 + warmup
        except ValueError:
            days = 30
        span = srv._run_span_days(seg_from, seg_to, warmup, 1)
        run_eta = srv._estimate_backtest_seconds(plan["strategy"], plan["dataset"], plan["fill"], span)
        est_bytes = days * TRACE_BYTES_PER_DAY
        eta = {"run": round(run_eta * TRACED_RUN_SLOWDOWN, 1),
               "index": round(est_bytes / INDEX_BYTES_PER_SEC, 1)}
        return {"trade_id": trade_id, "asset": asset, "clicked": clicked,
                "clicked_trades": clicked_trades, "clicked_sha": file_sha256(sidecar),
                "uid": meta.get("uid"), "meta": meta, "plan": plan, "warmup": warmup,
                "segment": (seg_from, seg_to), "segment_index": seg_i,
                "segments": len(segments), "trace_to": trace_to, "key": key,
                "key_doc": key_doc, "rev": rev, "eta": eta, "warnings": warnings}

    # ── cache hit ──
    def _try_cache(self, spec: dict, job: dict) -> bool:
        k = self.cache.read_key(spec["key"])
        if not k or not self.cache.dir_for(k.get("trace_id", "")):
            return False
        if (k.get("trace_to") or "") < spec["trace_to"]:
            job["phase"] = (f"cached trace ends {k.get('trace_to')}; this trade needs "
                            f"{spec['trace_to']}")
            return False
        try:
            self._finish(spec, job, k["trace_id"], cached=True, timings={})
        except TraceError as e:
            job.update(state="error", phase="error", error=str(e))
        return True

    # ── cache miss ──
    async def _run(self, spec: dict, job: dict) -> None:
        if self._lock.locked():
            job["phase"] = "waiting for another trade's trace to finish"
        async with self._lock:
            try:
                await self._run_locked(spec, job)
            except TraceError as e:
                job.update(state="error", phase="error", error=str(e))
            except Exception as e:  # never leave a poller spinning
                logger.exception("trade replay failed")
                job.update(state="error", phase="error", error=f"{type(e).__name__}: {e}")

    async def _run_locked(self, spec: dict, job: dict) -> None:
        cache = self.cache
        cache.root.mkdir(parents=True, exist_ok=True)
        work = cache.root / f".job-{job['id']}"
        work.mkdir()
        try:
            plan = spec["plan"]
            seg_from, seg_to = spec["segment"]
            env = dict(plan["env"])
            env[settings.var("BACKTEST_JSON")] = str(work / "sidecar.json")
            env[settings.var("TRACE_DIR")] = str(work / "trace")
            env[settings.var("TRACE_TO")] = spec["trace_to"]
            env[settings.var("TRACE_ASSET")] = spec["asset"]
            env[settings.var("TRACE_MAX_MB")] = str(TRACE_MAX_MB)
            env[settings.var("TRACE_DETAIL")] = "basic"
            argv = ["scripts/backtest.sh", "--from", seg_from, "--to", seg_to]
            if spec["warmup"] > 0:
                argv += ["--warmup-days", str(spec["warmup"])]
            if shutil.which("nice"):
                argv = ["nice", "-n", "10"] + argv
            seg_note = (f" (segment {spec['segment_index'] + 1}/{spec['segments']})"
                        if spec["segments"] > 1 else "")
            job.update(state="running", phase=f"re-running {spec['uid']}{seg_note} "
                       f"with {spec['asset']} traced to {spec['trace_to']}")
            t0 = time.monotonic()
            proc = await asyncio.create_subprocess_exec(
                *argv, cwd=str(spec.get("cwd") or self.repo), env=env,
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
            _, stderr = await proc.communicate()
            run_s = time.monotonic() - t0
            if proc.returncode != 0:
                tail = stderr.decode("utf-8", errors="replace")[-800:]
                raise TraceError(f"traced re-run failed (rc={proc.returncode}): {tail}", status=500)
            m = json.loads((work / "trace" / "manifest.json").read_text())
            entry = (m.get("assets") or {}).get(spec["asset"]) or {}
            if entry.get("failed"):
                raise TraceError("the engine could not write the trace (I/O error)", status=500)
            run_info = {"uid": spec["uid"], "strategy": plan["strategy"], "fill": plan["fill"],
                        "dataset": plan["dataset"], "dataset_label": plan["dataset_label"],
                        "from": seg_from, "to": seg_to, "warmup_days": spec["warmup"],
                        "sources": plan["effective_sources"], **spec["rev"],
                        "by_contract": sorted(self.server.saved_runs.by_contract(work / "sidecar.json")),
                        "created": time.time()}
            trace_id = await asyncio.to_thread(
                cache.install, work / "trace", work / "sidecar.json", run_info, spec["asset"])
            job.update(state="indexing", phase=f"indexing the {spec['asset']} trace "
                       f"({entry.get('bytes', 0) / 1e6:.0f} MB)")
            t1 = time.monotonic()
            await asyncio.to_thread(self.store(trace_id).index, spec["asset"])
            index_s = time.monotonic() - t1
            cache.write_key(spec["key"], {"trace_id": trace_id, "trace_to": spec["trace_to"],
                                          "asset": spec["asset"], **spec["key_doc"]})
            gone = await asyncio.to_thread(cache.evict, {trace_id})
            if gone:
                logger.info("trade replay cache evicted %s", gone)
            await asyncio.to_thread(self._finish, spec, job, trace_id, False,
                                    {"run_s": round(run_s, 1), "index_s": round(index_s, 1)})
        finally:
            shutil.rmtree(work, ignore_errors=True)

    # ── identity + frame ──
    def _finish(self, spec: dict, job: dict, trace_id: str, cached: bool, timings: dict) -> None:
        job.update(state="verifying", phase="checking the traced trade against the clicked one")
        cache = self.cache
        d = cache.dir_for(trace_id)
        traced_trades = _load_trades(d / "sidecar.json")
        ident = compare_trades(spec["clicked"], _find(traced_trades, spec["trade_id"]))
        seg_from, seg_to = spec["segment"]
        ident["asset_trades"] = compare_asset_trades(
            spec["clicked_trades"], traced_trades, spec["asset"],
            seg_from if spec["segments"] > 1 else None, seg_to if spec["segments"] > 1 else None)
        manifest = json.loads((d / "manifest.json").read_text())
        entry = (manifest.get("assets") or {}).get(spec["asset"]) or {}
        store = self.store(trace_id)
        prior = cache.checks(trace_id).get(spec["trade_id"]) or {}
        frame = prior.get("frame")
        if not frame or "tf" not in frame:      # a frame cached before links carried tf
            frame = locate_decision(
                lambda run: _run_records(store, spec["asset"], run), spec["trade_id"])
        trunc = entry.get("truncated_at")
        if trunc is not None and trunc <= frame["b"]:
            raise TraceError(f"the trace was truncated at {trunc}, before the decision bar "
                             f"{frame['b']} (raise TRADE_REPLAY_TRACE_MAX_MB)", status=500)
        url = replay_url(trace_id, spec["asset"], frame["b"], frame["run"], frame.get("n"),
                         frame.get("tf"), play_of(spec["trade_id"]))
        result = {"url": url, "trace_id": trace_id, "frame": frame, "identity": ident,
                  "cached": cached, "timings": timings,
                  "trace_bytes": entry.get("bytes"), "trace_records": entry.get("records"),
                  "trace_from": entry.get("trace_from"), "trace_to": entry.get("trace_to")}
        cache.record_check(trace_id, spec["trade_id"], {
            "ok": ident["ok"], "differs": ident.get("differs"), "missing": ident.get("missing"),
            "frame": frame, "run": frame["run"], "clicked_sidecar_sha256": spec["clicked_sha"],
            "clicked_uid": spec["uid"], "checked_at": time.time()})
        cache.touch(trace_id)
        timings["total_s"] = round(time.monotonic() - job["_t0"], 1)
        job.update(state="ready" if ident["ok"] else "mismatch",
                   phase="identical" if ident["ok"] else "MISMATCH", result=result)


def _run_records(store: TraceStore, asset: str, run: str) -> list[dict] | None:
    try:
        return store.run(asset, run)["records"]
    except TraceError as e:
        if e.status == 404:
            return None
        raise
