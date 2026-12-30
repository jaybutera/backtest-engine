"""Saved backtests by id, and the run list every backtest page shows.

The run store keeps each run as <runs>/<id>/record.json with its trades
beside it. A page names one with ?run=<id>; "current" is the
backtest the viz itself ran last. The strategy files a record used are read from
its own commit, so the chart, contract specs and roll adjustment are those of
the run even after the preset changes or when it only exists on a branch.

The list is the backtest job server's (scripts/jobs.py): the
results of one project, or of all of them, and what is queued, running or
recently failed there. /api/runs passes it on. With $JOBS_URL set, the viz's own
Run goes there too, so it is the same engine, data and record as a run an agent
submits. Unset (a host with no job server), the viz runs the engine itself and
the list holds only that run. A read-only server, which shows a copy of another
machine's jobs, gives the list and leaves the runs to the viz.
"""
from __future__ import annotations

import asyncio
import io
import json
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from aiohttp import web

from viz.durability import runs_dir
from viz.settings import settings

JOBS_URL = os.environ.get("JOBS_URL", "").rstrip("/")
JOBS_DOWN = settings.jobs_hint
# The checkout saved runs were made from (its data/ and run script).
RUNS_WORKSPACE = settings.runs_workspace or settings.workspace
# Runs of what is on master. Everything else has its own project; a run started
# here from edited files, with no project picked, goes to UNSAVED.
ESTABLISHED, UNSAVED = "established", "unsaved-edits"
JS_PATH = Path(__file__).parent / "runs.js"
# The contract the engine appends to a trade's id (`...-NQU9`) when the series has
# a roll table and is traded one contract at a time.
CONTRACT_ID = re.compile(r"-[A-Z0-9]{1,4}[FGHJKMNQUVXZ]\d{1,2}$")
FAILED_SHOWN_S = 24 * 3600
ROW_KEYS = ("id", "strategy", "preset", "fill", "from", "to", "band", "branch", "note", "star", "last_run",
            "expectancy", "t", "trades", "project")


def _json(path: Path) -> dict | None:
    try:
        doc = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def _jobs(path: str, body: dict | None = None) -> str:
    req = urllib.request.Request(JOBS_URL + path, None if body is None else json.dumps(body).encode(),
                                 {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=2 if body is None else 30) as r:
        return r.read().decode()


def snapshot(root: Path, preset: str, extra: dict[str, str]) -> tuple[str, str]:
    """(commit, branch) holding the strategies as they are on disk (new files:
    the preset's folder and the fill lenses only), plus `extra` files. That is HEAD when nothing differs, else a
    commit of its own under refs/viz/: no branch, index or file is touched, and
    the same content always gives the same commit."""
    def git(*a, stdin=None, env=None):
        r = subprocess.run(["git", "-C", str(root), *a], input=stdin, capture_output=True, text=True,
                           env={**os.environ, **(env or {})})
        if r.returncode:
            raise RuntimeError(f"git {a[0]}: {r.stderr.strip()[-300:]}")
        return r.stdout.strip()

    head = git("rev-parse", "HEAD")
    with tempfile.TemporaryDirectory() as tmp:
        index = {"GIT_INDEX_FILE": os.path.join(tmp, "index")}
        git("read-tree", "HEAD", env=index)
        dirs = [d for d in (os.path.dirname(preset) or ".", "fill") if (root / d).is_dir()]
        git("add", "-u", env=index)  # an edit in any folder: a script may read another strategy's
        git("add", "-A", "--", *dirs, env=index)
        for name, text in extra.items():
            blob = git("hash-object", "-w", "--stdin", stdin=text)
            git("update-index", "--add", "--cacheinfo", f"100644,{blob},{name}", env=index)
        tree = git("write-tree", env=index)
    if tree == git("rev-parse", "HEAD^{tree}"):
        return head, git("branch", "--show-current")
    when = git("log", "-1", "--format=%cI")
    commit = git("commit-tree", tree, "-p", head, "-m", f"viz run of {', '.join(extra) or preset}",
                 env={"GIT_AUTHOR_DATE": when, "GIT_COMMITTER_DATE": when})
    git("update-ref", f"refs/viz/{commit}", commit)  # keeps it from being pruned
    return commit, "viz"


def takes_jobs() -> bool:
    """Whether a run started here goes to the job server. When it does not
    answer: yes, and submit() says what is wrong."""
    if not JOBS_URL:
        return False
    try:
        return not json.loads(_jobs("/config")).get("read_only")
    except (OSError, ValueError):
        return True


def submit(commit: str, branch: str, args: list[str], env: dict[str, str], project: str = "") -> int:
    """Queue one run; its job id. Raises RuntimeError with what to tell the user."""
    if project in ("", ESTABLISHED):
        project = ESTABLISHED if branch == "master" else UNSAVED
    try:
        if project == UNSAVED:
            _jobs("/projects", {"name": UNSAVED, "note": "runs started in the viz from edited files"})
        return json.loads(_jobs("/jobs", {"commit": commit, "branch": branch, "args": args, "env": env,
                                          "project": project}))["id"]
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"job server refused the run: {e.read().decode()[:300]}") from None
    except (OSError, ValueError) as e:
        raise RuntimeError(f"{JOBS_DOWN} ({e})") from None


def job(jid: int) -> dict:
    return json.loads(_jobs(f"/jobs/{jid}"))


def job_log(jid: int) -> str:
    return _jobs(f"/jobs/{jid}/log")


class SavedRuns:
    """The run store, and what the viz needs to draw one of its records."""

    def __init__(self, strategies_root: Callable[[], Path], files_dir: Callable[[], Path]):
        self._root, self._files = strategies_root, files_dir
        self._by_contract: dict[tuple, set[str]] = {}

    def record(self, rid: str) -> dict | None:
        return _json(runs_dir() / rid / "record.json") if re.fullmatch(r"[0-9a-z]{4,40}", rid) else None

    def trades_path(self, rid: str) -> Path:
        return runs_dir() / rid / "trades.json"

    def by_contract(self, path: Path) -> set[str]:
        """The assets the run in this trades file traded one contract at a time. Their prices are
        the file's own: the engine does not roll-adjust such a series, whatever
        the preset says."""
        try:
            key = (str(path), path.stat().st_mtime_ns)
        except OSError:
            return set()
        if key not in self._by_contract:
            trades = (_json(path) or {}).get("trades") or []
            self._by_contract[key] = {t.get("asset") for t in trades
                                      if CONTRACT_ID.search(t.get("opportunity_id") or "")}
        return self._by_contract[key]

    def preset(self, rec: dict) -> Path | None:
        """The record's preset in a copy of its commit (whole: a script may read
        another strategy's folder). Absolute, so it stands in for a preset name
        anywhere the server joins one onto the strategies root. Kept on disk:
        a decision trace made from it is read long after."""
        commit, preset = rec.get("commit") or "", rec.get("preset") or ""
        if not re.fullmatch(r"[0-9a-f]{40}", commit) or not preset or ".." in preset or preset.startswith("/"):
            return None
        out = (self._files() / commit).resolve()
        if not out.is_dir():
            r = subprocess.run(["git", "-C", str(self._root()), "archive", commit], capture_output=True)
            if r.returncode:
                return None
            out.parent.mkdir(parents=True, exist_ok=True)
            tmp = Path(tempfile.mkdtemp(dir=out.parent))
            tarfile.open(fileobj=io.BytesIO(r.stdout)).extractall(tmp, filter="data")
            try:
                tmp.rename(out)
            except OSError:  # another request wrote it first
                shutil.rmtree(tmp)
        path = out / preset
        return path if path.is_file() else None

    def row(self, rid: str) -> dict | None:
        """The list's line for one record, read from the store."""
        rec = self.record(rid)
        if rec is None:
            return None
        dur = _json(runs_dir() / rid / "durability.json") or {}
        return {k: {**(rec.get("metrics") or {}), **dur, **rec}.get(k) for k in ROW_KEYS}


class RunsApi:
    def __init__(self, saved: SavedRuns, current: Callable[[], dict | None], running: Callable[[], dict | None],
                 has_live: Callable[[], bool] = lambda: False):
        self._saved, self._current, self._running, self._has_live = saved, current, running, has_live

    def register(self, router) -> None:
        router.add_get("/runs.js", self._js)
        router.add_get("/api/runs", self._list)
        router.add_get("/api/runs/job/{id:[0-9]+}", self._job_log)

    async def _js(self, request: web.Request) -> web.Response:
        text = JS_PATH.read_text().replace("/*__HAS_LIVE__*/true", json.dumps(self._has_live()), 1)
        return web.Response(text=text, content_type="text/javascript",
                            headers={"Cache-Control": "no-cache, no-store, must-revalidate"})

    async def _list(self, request: web.Request) -> web.Response:
        """?project= narrows the list to one; ?run= is the run on screen, sent
        as `picked` when the list does not have it."""
        project, rid = request.query.get("project", ""), request.query.get("run", "")

        def fetch():
            if not JOBS_URL:
                return [], [], [], None
            try:
                q = "?" + urllib.parse.urlencode({"n": 300, **({"project": project} if project else {})})
                got, projects = json.loads(_jobs("/runs" + q)), json.loads(_jobs("/projects"))
                own = (json.loads(_jobs(f"/runs?n=1&project={UNSAVED}"))
                       if any(p["name"] == UNSAVED for p in projects) else None)
            except (OSError, ValueError):
                return [], [], [], JOBS_DOWN
            now = time.time()

            def shown(j):  # a failure is worth a line for a day
                return j["state"] != "failed" or now - (j["finished"] or 0) < FAILED_SHOWN_S
            if own and not own["runs"] and not any(map(shown, own["jobs"])):  # offered only while it lists something
                projects = [p for p in projects if p["name"] != UNSAVED]
            jobs = [{"id": j["id"], "state": j["state"], "preset": j["args"][0], "branch": j["branch"],
                     "note": j["note"], "args": j["args"][1:], "project": j["project"],
                     "seconds": round(now - j["started"]) if j["state"] == "running" else None}
                    for j in got["jobs"] if shown(j)]
            jobs.sort(key=lambda j: ("running", "queued", "failed").index(j["state"]))
            # A project's list is in the order it ran things: a run whose record
            # already existed counts from when this project asked for it.
            rows = [{**{k: r.get(k) for k in ROW_KEYS},
                     "last_run": datetime.fromtimestamp(r["finished"]).astimezone().isoformat(timespec="seconds")}
                    for r in got["runs"]]
            return rows, jobs, projects, None

        rows, jobs, projects, error = await asyncio.to_thread(fetch)
        if project in ("", ESTABLISHED, UNSAVED):  # the viz's own, made without the queue
            own, current = self._running(), self._current()
            jobs = [own, *jobs] if own else jobs
            if current:
                rows = sorted([*rows, current], key=lambda r: r.get("last_run") or "", reverse=True)
        picked = None
        if rid and rid != "current" and all(r["id"] != rid for r in rows):
            picked = await asyncio.to_thread(self._saved.row, rid)
        return web.json_response({"runs": rows, "jobs": jobs, "projects": projects, "picked": picked,
                                  "jobs_error": error})

    async def _job_log(self, request: web.Request) -> web.Response:
        try:
            return web.Response(text=await asyncio.to_thread(job_log, int(request.match_info["id"])))
        except (OSError, urllib.error.URLError) as e:
            return web.Response(text=f"job server: {e}", status=502)
