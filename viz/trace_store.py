"""Read side of the backtest decision trace.

The engine's `replay --trace <dir>` writes `manifest.json` plus one
`<asset>.trace.jsonl` per asset (':' in the asset name becomes '_'). Each line
is one record: `k` kind, `n` node, `b` base-bar time (unix s, non-decreasing),
`t`/`tf` candle, `ph` phase, `q` sequence, `run`, optional `p` parent, `o`
outcome, `v` values, `cmp` comparisons.

This module serves that trace to the replay page:

* `TraceStore` validates the manifest against the sidecar it describes (by
  sha256), and builds a per-asset offset index on first access, cached next to
  the file as `<file>.idx.json` and keyed by the file's size and mtime.
* `TraceApi` holds the aiohttp handlers for `/api/trace/*`; server.py only
  registers them.

Run ids: `L{epoch}.{lid}` level, `S{epoch}.{lid}.{tf}.{start_ts}` sweep
crossing, `D{id}` developing sweep, `O{opportunity_id}` opportunity,
`W{trade id}` reclaim watch, `CX.*` context. A run's parent comes from its
records' `p` field; where a record carries none it is derived: `S..` belongs to
the level `L{epoch}.{lid}`, `D..` to the sweep named by its `dev.new` record
(resolved with the epoch current at that record), `W{id}` to `O{id}`.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path

from aiohttp import web

from viz.settings import settings

logger = logging.getLogger(__name__)

INDEX_VERSION = 1
MARK_SECONDS = 15 * 60          # offset mark every 15 minutes of b
MAX_WINDOW_SECONDS = 2 * 86400  # /api/trace/window span cap
MAX_RUN_RECORDS = 5000          # /api/trace/run record cap (CX.* runs span the trace)
DIAGRAM_FILES = ("geometry", "candidate", "details", "node_map")


class TraceError(Exception):
    """A request the store cannot answer; `status` is the HTTP status."""

    def __init__(self, message: str, status: int = 400, **extra) -> None:
        super().__init__(message)
        self.status = status
        self.extra = extra


def asset_file_name(asset: str) -> str:
    return asset.replace(":", "_") + ".trace.jsonl"


def parse_time(value: str | None, name: str) -> int:
    """Unix seconds from an int string or an ISO date/datetime (UTC when naive)."""
    if value is None or value == "":
        raise TraceError(f"missing {name}")
    s = value.strip()
    try:
        return int(s)
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        raise TraceError(f"bad {name}: {value!r} (unix seconds or ISO date)") from None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp())


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def derived_parent(run: str, info: dict | None, dev_sweep: dict) -> str | None:
    """Parent run id: the records' own `p`, else the id grammar's implied parent."""
    if run.startswith("CX."):
        return None
    if info and info.get("p"):
        return info["p"]
    if run.startswith("S"):
        parts = run[1:].split(".")
        if len(parts) >= 2:
            return f"L{parts[0]}.{parts[1]}"
        return None
    if run.startswith("D"):
        return dev_sweep.get(run)
    if run.startswith("W"):
        return "O" + run[1:]
    # A reclaim re-entry `{id}_rc` is placed by the watch on `{id}` (the
    # watch's rc.fire record names it); its book records carry no parent.
    if run.startswith("O") and run.endswith("_rc") and len(run) > 4:
        return "W" + run[1:-3]
    return None


class TraceStore:
    """One trace directory, checked against one sidecar."""

    def __init__(self, trace_dir: Path, sidecar_path: Path) -> None:
        self.dir = Path(trace_dir)
        self.sidecar_path = Path(sidecar_path)
        self._manifest: dict | None = None
        self._manifest_key: tuple | None = None
        self._sha_cache: dict[tuple, str] = {}
        self._indexes: dict[str, tuple[tuple, dict]] = {}

    # ── manifest ────────────────────────────────────────────────────────
    def manifest(self) -> dict | None:
        p = self.dir / "manifest.json"
        try:
            st = p.stat()
        except OSError:
            self._manifest = None
            self._manifest_key = None
            return None
        key = (st.st_size, st.st_mtime_ns)
        if key != self._manifest_key:
            try:
                self._manifest = json.loads(p.read_text())
            except (OSError, ValueError) as e:
                logger.warning("trace manifest unreadable: %s", e)
                self._manifest = None
            self._manifest_key = key
        return self._manifest

    def sidecar_sha256(self) -> str | None:
        try:
            st = self.sidecar_path.stat()
        except OSError:
            return None
        key = (str(self.sidecar_path), st.st_size, st.st_mtime_ns)
        sha = self._sha_cache.get(key)
        if sha is None:
            sha = _sha256_file(self.sidecar_path)
            self._sha_cache = {key: sha}
        return sha

    def _side_doc(self, name: str) -> dict:
        try:
            doc = json.loads((self.dir / name).read_text())
        except (OSError, ValueError):
            return {}
        return doc if isinstance(doc, dict) else {}

    def status(self, asset: str | None = None) -> dict:
        """The `/api/trace/manifest` body.

        A per-trade trace (trade_replay.py) carries `run.json` (the run it
        re-ran) and `checks.json` (the identity check of each trade opened
        from it), and its assets may end on different days; `asset` picks
        that asset's window.
        """
        m = self.manifest()
        if m is None:
            return {"available": False, "stale": False, "reason": f"no trace at {self.dir}"}
        current = self.sidecar_sha256()
        stale = current is None or current != m.get("sidecar_sha256")
        assets = m.get("assets") or {}
        entry = assets.get(asset) or {} if asset else {}
        run_info = self._side_doc("run.json")
        return {
            "uid": run_info.get("uid"),
            "per_trade": bool(run_info),
            "checks": self._side_doc("checks.json") or None,
            "available": True,
            # Short id of the traced run, carried in /replay frame links so a
            # link opened against a different trace says so.
            "trace_id": (m.get("sidecar_sha256") or "")[:10] or None,
            "stale": stale,
            "reason": ("the sidecar has changed since this trace was written" if stale else None),
            "from": entry.get("trace_from") or m.get("trace_from"),
            "to": entry.get("trace_to") or m.get("trace_to"),
            "run_from": m.get("run_from"),
            "run_to": m.get("run_to"),
            "detail": m.get("detail"),
            "schema": m.get("schema"),
            "engine_rev": m.get("engine_rev"),
            "strategy_file": m.get("strategy_file"),
            "assets": sorted(assets),
            "counts": {a: (e or {}).get("records") for a, e in assets.items()},
            "truncated": {a: (e or {}).get("truncated_at") for a, e in assets.items()
                          if (e or {}).get("truncated_at") is not None},
            "snap_level_fields": m.get("snap_level_fields"),
            "snap_dev_fields": m.get("snap_dev_fields"),
        }

    def require_fresh(self) -> dict:
        m = self.manifest()
        if m is None:
            raise TraceError(f"no trace at {self.dir}", status=404)
        if self.sidecar_sha256() != m.get("sidecar_sha256"):
            raise TraceError("trace is stale: the sidecar has changed since it was written",
                             status=409, stale=True)
        return m

    def asset_path(self, asset: str, manifest: dict | None = None) -> Path:
        m = manifest if manifest is not None else self.manifest()
        if not asset:
            raise TraceError("missing asset")
        entry = ((m or {}).get("assets") or {}).get(asset)
        if entry is None:
            raise TraceError(f"asset not in trace: {asset}", status=404)
        name = entry.get("file") or asset_file_name(asset)
        if "/" in name or "\\" in name or name.startswith("."):
            raise TraceError(f"bad trace file name in manifest: {name}", status=500)
        return self.dir / name

    # ── index ───────────────────────────────────────────────────────────
    def index(self, asset: str) -> dict:
        path = self.asset_path(asset)
        try:
            st = path.stat()
        except OSError:
            raise TraceError(f"trace file missing: {path.name}", status=404) from None
        key = (st.st_size, st.st_mtime_ns)
        cached = self._indexes.get(asset)
        if cached and cached[0] == key:
            return cached[1]
        idx_path = path.with_name(path.name + ".idx.json")
        idx = None
        try:
            doc = json.loads(idx_path.read_text())
            if (doc.get("version") == INDEX_VERSION and doc.get("size") == st.st_size
                    and doc.get("mtime_ns") == st.st_mtime_ns):
                idx = doc
        except (OSError, ValueError):
            pass
        if idx is None:
            idx = build_index(path)
            idx["size"] = st.st_size
            idx["mtime_ns"] = st.st_mtime_ns
            try:
                tmp = idx_path.with_name(idx_path.name + ".tmp")
                tmp.write_text(json.dumps(idx, separators=(",", ":")))
                os.replace(tmp, idx_path)
            except OSError as e:  # a read-only trace dir still serves
                logger.info("trace index not cached (%s): %s", idx_path, e)
        self._indexes[asset] = (key, idx)
        return idx

    # ── queries ─────────────────────────────────────────────────────────
    def window(self, asset: str, frm: int, to: int) -> dict:
        if to < frm:
            raise TraceError("to is before from")
        if to - frm > MAX_WINDOW_SECONDS:
            raise TraceError(f"window longer than {MAX_WINDOW_SECONDS // 86400} days; page through it")
        self.require_fresh()
        idx = self.index(asset)
        path = self.asset_path(asset)
        snap_off = None
        snap_b = None
        for b, off in idx["snaps"]:
            if b <= frm:
                snap_off, snap_b = off, b
            else:
                break
        snapshot = None
        records: list[dict] = []
        with path.open("rb") as f:
            f.seek(snap_off if snap_off is not None else 0)
            in_snap = snap_off is not None
            for line in f:
                if not line.strip():
                    continue
                rec = json.loads(line)
                b = rec.get("b", 0)
                if in_snap and rec.get("b") == snap_b and str(rec.get("k", "")).startswith("snap."):
                    if snapshot is None:
                        snapshot = {"b": snap_b, "epoch": None, "levels": None, "dev": None, "script": None, "ms": None}
                    v = rec.get("v") or {}
                    kind = rec["k"]
                    if kind == "snap.levels":
                        snapshot["levels"] = v.get("levels")
                        snapshot["epoch"] = v.get("epoch")
                    elif kind == "snap.dev":
                        snapshot["dev"] = v.get("dev")
                        if snapshot["epoch"] is None:
                            snapshot["epoch"] = v.get("epoch")
                    elif kind == "snap.script":
                        snapshot["script"] = v
                    elif kind == "snap.ms":
                        snapshot["ms"] = v.get("points")
                    continue
                in_snap = False
                if b > to:
                    break
                records.append(rec)
        return {"asset": asset, "from": frm, "to": to, "snapshot": snapshot, "records": records}

    def bar(self, asset: str, b: int) -> dict:
        self.require_fresh()
        idx = self.index(asset)
        path = self.asset_path(asset)
        start = 0
        for mb, off in idx["marks"]:
            if mb <= b:
                start = off
            else:
                break
        records: list[dict] = []
        with path.open("rb") as f:
            f.seek(start)
            for line in f:
                if not line.strip():
                    continue
                rec = json.loads(line)
                rb = rec.get("b", 0)
                if rb < b:
                    continue
                if rb > b:
                    break
                records.append(rec)
        runs: dict[str, dict] = {}
        for rec in records:
            run = rec.get("run") or ""
            if not run:
                continue
            r = runs.setdefault(run, {"run": run, "p": None, "kinds": [], "nodes": [], "outcome": None})
            if rec.get("p") and not r["p"] and not run.startswith("CX."):
                r["p"] = rec["p"]
            if rec.get("k") not in r["kinds"]:
                r["kinds"].append(rec.get("k"))
            if rec.get("n") and rec["n"] not in r["nodes"]:
                r["nodes"].append(rec["n"])
            if rec.get("o") is not None:
                r["outcome"] = rec["o"]
        for r in runs.values():
            if not r["p"]:
                r["p"] = derived_parent(r["run"], idx["runs"].get(r["run"]), idx["dev_sweep"])
        return {"asset": asset, "b": b, "runs": list(runs.values()), "records": records}

    def run(self, asset: str, run_id: str) -> dict:
        if not run_id:
            raise TraceError("missing run")
        self.require_fresh()
        idx = self.index(asset)
        info = idx["runs"].get(run_id)
        if info is None:
            raise TraceError(f"run not in trace: {run_id}", status=404)
        path = self.asset_path(asset)
        records: list[dict] = []
        truncated = False
        with path.open("rb") as f:
            f.seek(info["f"])
            while f.tell() <= info["l"]:
                line = f.readline()
                if not line:
                    break
                if run_id.encode() not in line:
                    continue
                rec = json.loads(line)
                if rec.get("run") == run_id:
                    if len(records) >= MAX_RUN_RECORDS:
                        truncated = True
                        break
                    records.append(rec)
        chain = []
        seen = {run_id}
        parent = derived_parent(run_id, info, idx["dev_sweep"])
        while parent and parent not in seen:
            seen.add(parent)
            pinfo = idx["runs"].get(parent)
            chain.append({"run": parent, "present": pinfo is not None,
                          "fb": pinfo["fb"] if pinfo else None, "lb": pinfo["lb"] if pinfo else None,
                          "kinds": pinfo["kinds"] if pinfo else [], "nodes": pinfo["nodes"] if pinfo else []})
            parent = derived_parent(parent, pinfo, idx["dev_sweep"])
        children = [
            {"run": c, "fb": idx["runs"][c]["fb"], "lb": idx["runs"][c]["lb"], "kinds": idx["runs"][c]["kinds"]}
            for c in idx["children"].get(run_id, [])
        ]
        return {"asset": asset, "run": run_id, "fb": info["fb"], "lb": info["lb"],
                "kinds": info["kinds"], "nodes": info["nodes"], "records": records,
                "truncated": truncated, "chain": chain, "children": children}


def build_index(path: Path) -> dict:
    """One sequential pass over a trace file.

    marks:     [[b floored to 15 min, byte offset of the first record in it], ...]
    snaps:     [[b, offset of the first snap.* record of a snapshot group], ...]
    runs:      {run: {f, l (first/last record offsets), fb, lb, kinds, nodes, p, n}}
    dev_sweep: {D run: S run}, from each dev.new record's sweep reference and
               the epoch current at that record
    sweeps:    {"epoch.lid.tf.start_ts": S run} for every S run in the file
    children:  {run: [child runs]}, by derived parent
    """
    marks: list[list[int]] = []
    snaps: list[list[int]] = []
    runs: dict[str, dict] = {}
    dev_sweep: dict[str, str] = {}
    epoch = 0
    last_mark = None
    prev_snap_b = None
    first_b = last_b = None
    n = 0
    off = 0
    with path.open("rb") as f:
        for line in f:
            start = off
            off += len(line)
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                logger.warning("trace %s: bad line at byte %d", path.name, start)
                continue
            n += 1
            b = int(rec.get("b", 0))
            if first_b is None:
                first_b = b
            last_b = b
            mb = b - b % MARK_SECONDS
            if mb != last_mark:
                marks.append([mb, start])
                last_mark = mb
            kind = rec.get("k") or ""
            v = rec.get("v") or {}
            if kind.startswith("snap."):
                if prev_snap_b != b:
                    snaps.append([b, start])
                prev_snap_b = b
                if kind == "snap.levels" and isinstance(v.get("epoch"), int):
                    epoch = v["epoch"]
            else:
                prev_snap_b = None
            if kind == "lv.rebuild" and isinstance(v.get("epoch_to"), int):
                epoch = v["epoch_to"]
            run = rec.get("run") or ""
            if not run:
                continue
            r = runs.get(run)
            if r is None:
                r = runs[run] = {"f": start, "l": start, "fb": b, "lb": b,
                                 "kinds": [], "nodes": [], "p": None, "n": 0}
            r["l"] = start
            r["lb"] = b
            r["n"] += 1
            if kind and kind not in r["kinds"]:
                r["kinds"].append(kind)
            node = rec.get("n")
            if node and node not in r["nodes"]:
                r["nodes"].append(node)
            # A CX.* run lives for the whole trace; its records' `p` points at
            # the opportunity each reading was taken for, not at a parent.
            if rec.get("p") and not r["p"] and not run.startswith("CX."):
                r["p"] = rec["p"]
            if kind == "dev.new" and run.startswith("D"):
                sw = v.get("sweep") or {}
                if sw.get("level_id") is not None and sw.get("start_ts") is not None and v.get("tf"):
                    dev_sweep[run] = f"S{epoch}.{sw['level_id']}.{v['tf']}.{sw['start_ts']}"
    sweeps = {r[1:]: r for r in runs if r.startswith("S")}
    children: dict[str, list[str]] = {}
    for run, info in runs.items():
        p = derived_parent(run, info, dev_sweep)
        if p:
            children.setdefault(p, []).append(run)
    return {"version": INDEX_VERSION, "records": n, "first_b": first_b, "last_b": last_b,
            "marks": marks, "snaps": snaps, "runs": runs, "dev_sweep": dev_sweep,
            "sweeps": sweeps, "children": children}


def load_diagram(strategies_root: Path, strategy: str) -> dict:
    """`{geometry, candidate, details, node_map}` from <root>/<strategy>/debugger/."""
    if not strategy or "/" in strategy or "\\" in strategy or strategy.startswith("."):
        raise TraceError(f"bad strategy name: {strategy!r}")
    d = Path(strategies_root) / strategy / "debugger"
    if not d.is_dir():
        raise TraceError(f"no decision diagram for {strategy}: {d} does not exist", status=404)
    missing = [f"{n}.json" for n in DIAGRAM_FILES if not (d / f"{n}.json").is_file()]
    if missing:
        raise TraceError(f"decision diagram for {strategy} is incomplete: missing {', '.join(missing)}",
                         status=404)
    out = {}
    for n in DIAGRAM_FILES:
        try:
            out[n] = json.loads((d / f"{n}.json").read_text())
        except ValueError as e:
            raise TraceError(f"{strategy}/debugger/{n}.json does not parse: {e}", status=500) from None
    out["strategy"] = strategy
    return out


class TraceApi:
    """aiohttp handlers for /api/trace/*. Getters are read per request so the
    server's (and tests') current paths always apply."""

    def __init__(self, trace_dir, sidecar_path, strategies_root, resolver=None) -> None:
        self._trace_dir = trace_dir
        self._sidecar_path = sidecar_path
        self._strategies_root = strategies_root
        # resolver(trace_id) -> (dir, sidecar) | None: other traces this server
        # holds (the per-trade traces of trade_replay.py), named by `?trace=`.
        self._resolver = resolver
        self._store: TraceStore | None = None
        self._others: dict[Path, TraceStore] = {}

    def default_store(self) -> TraceStore:
        d, s = Path(self._trace_dir()), Path(self._sidecar_path())
        if self._store is None or self._store.dir != d or self._store.sidecar_path != s:
            self._store = TraceStore(d, s)
        return self._store

    def store(self, trace_id: str | None = None) -> TraceStore:
        """The trace a request names. No id, or the default trace's own id,
        is the default trace; any other id must be one the resolver holds."""
        default = self.default_store()
        if not trace_id:
            return default
        m = default.manifest()
        if m and (m.get("sidecar_sha256") or "")[:10] == trace_id:
            return default
        hit = self._resolver(trace_id) if self._resolver else None
        if hit is None:
            raise TraceError(f"trace {trace_id} is not on this server (evicted, or made on "
                             f"another server); open the trade's replay again", status=404)
        d, s = Path(hit[0]), Path(hit[1])
        st = self._others.get(d)
        if st is None or st.sidecar_path != s:
            # One per-trade index in memory at a time: they run to 40 MB of JSON.
            st = TraceStore(d, s)
            self._others = {d: st}
        return st

    def register(self, router) -> None:
        router.add_get("/api/trace/manifest", self.manifest)
        router.add_get("/api/trace/window", self.window)
        router.add_get("/api/trace/bar", self.bar)
        router.add_get("/api/trace/run", self.run)
        router.add_get("/api/trace/diagram", self.diagram)
        router.add_get("/replay/diagram.html", self.diagram_html)

    @staticmethod
    async def _answer(fn, *args) -> web.Response:
        import asyncio
        try:
            body = await asyncio.to_thread(fn, *args)
        except TraceError as e:
            return web.json_response({"error": str(e), **e.extra}, status=e.status)
        return web.json_response(body)

    def _named(self, request: web.Request, method: str):
        """Bound method `method` of the store the request's ?trace= names."""
        def call(*args):
            return getattr(self.store(request.query.get("trace") or None), method)(*args)
        return call

    async def manifest(self, request: web.Request) -> web.Response:
        tid = request.query.get("trace") or None
        try:
            store = self.store(tid)
        except TraceError as e:
            return web.json_response({"available": False, "stale": False, "missing": True,
                                      "trace_id": tid, "reason": str(e)})
        return await self._answer(store.status, request.query.get("asset") or None)

    async def window(self, request: web.Request) -> web.Response:
        q = request.query
        try:
            frm = parse_time(q.get("from"), "from")
            to = parse_time(q.get("to"), "to")
        except TraceError as e:
            return web.json_response({"error": str(e)}, status=e.status)
        return await self._answer(self._named(request, "window"), q.get("asset", ""), frm, to)

    async def bar(self, request: web.Request) -> web.Response:
        q = request.query
        try:
            b = parse_time(q.get("b"), "b")
        except TraceError as e:
            return web.json_response({"error": str(e)}, status=e.status)
        return await self._answer(self._named(request, "bar"), q.get("asset", ""), b)

    async def run(self, request: web.Request) -> web.Response:
        q = request.query
        return await self._answer(self._named(request, "run"), q.get("asset", ""), q.get("run", ""))

    async def diagram(self, request: web.Request) -> web.Response:
        return await self._answer(load_diagram, Path(self._strategies_root()),
                                  request.query.get("strategy") or settings.default_diagram)

    async def diagram_html(self, request: web.Request) -> web.Response:
        """The archify page itself (<root>/<strategy>/debugger/diagram.html).

        The /replay debugger loads it same-origin in an iframe and paints the
        selected run onto its own nodes and edges, so what the user reads
        standalone is exactly what the debugger lights up.
        """
        strategy = request.query.get("strategy") or settings.default_diagram
        if not strategy or "/" in strategy or "\\" in strategy or strategy.startswith("."):
            return web.json_response({"error": f"bad strategy name: {strategy!r}"}, status=400)
        path = Path(self._strategies_root()) / strategy / "debugger" / "diagram.html"
        if not path.is_file():
            return web.json_response({"error": f"no diagram page for {strategy}: {path} does not exist"}, status=404)
        resp = web.FileResponse(path, headers={"Content-Type": "text/html; charset=utf-8"})
        resp.headers["Cache-Control"] = "no-cache"
        return resp


def restamp_manifest(trace_dir: Path, engine_sha: str | None, sidecar_path: Path) -> bool:
    """Point a trace at a sidecar the viz rewrote after the engine wrote it.

    The run endpoint stamps freshness/sources into the sidecar (and stitches
    segments), which changes its bytes. The trace still describes the same
    trades when the manifest's sha is the one the engine wrote; then record the
    rewritten file's sha so the trace is not reported stale. Returns True when
    the manifest was updated.
    """
    p = Path(trace_dir) / "manifest.json"
    try:
        m = json.loads(p.read_text())
    except (OSError, ValueError):
        return False
    if engine_sha is None or m.get("sidecar_sha256") != engine_sha:
        return False
    try:
        new_sha = _sha256_file(Path(sidecar_path))
    except OSError:
        return False
    m["engine_sidecar_sha256"] = engine_sha
    m["sidecar_sha256"] = new_sha
    m["restamped_by"] = "trade-viz"
    tmp = p.with_name("manifest.json.tmp")
    tmp.write_text(json.dumps(m, indent=1))
    os.replace(tmp, p)
    return True
