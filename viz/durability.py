"""Strategy durability: the date split, the looks ledger and the /durability page.

The numbers are computed by resample.py (day-level resampling of a run's
trades), or by the strategies tree's own tools/durability.py when it has one, so
the page and that tree's tools agree. This module reads:

  <strategies>/split.toml         design / validation / holdout dates
  <runs>/<id>/record.json, durability.json          the saved runs
  <runs>/looks.jsonl              runs that touched validation or holdout

and writes one thing: a line in looks.jsonl when a run started from the viz
touches validation or holdout, so the count stays honest whichever tool ran it.
"""
from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import re
import tomllib
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path

from aiohttp import web

from viz import resample
from viz.settings import settings

PARTS = ("design", "validation", "holdout")
HTML_PATH = Path(__file__).parent / "durability.html"


def runs_dir() -> Path:
    return settings.runs_dir()


def load_split(strategies_root: Path) -> dict | None:
    try:
        with (strategies_root / "split.toml").open("rb") as f:
            doc = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError):
        return None
    return doc if isinstance(doc.get("design"), dict) else None


def design_window(strategies_root: Path) -> dict | None:
    """The split's design range, the default window of a run whose preset names none."""
    split = load_split(strategies_root)
    if not split:
        return None
    out = {k: str(split["design"][k]) for k in ("from", "to") if split["design"].get(k)}
    return out or None


def parts(frm: str | None, to: str | None, split: dict) -> list[str]:
    """The parts of the split an inclusive date range overlaps."""
    lo, hi = frm or "0000", to or "9999"
    return [p for p in PARTS if p in split
            and lo <= str(split[p].get("to", "9999")) and hi >= str(split[p].get("from", "0000"))]


def read_looks() -> list[dict]:
    try:
        return [json.loads(row) for row in (runs_dir() / "looks.jsonl").read_text().splitlines() if row.strip()]
    except (OSError, json.JSONDecodeError):
        return []


def look_counts(looks: list[dict]) -> dict:
    seen: dict = {}
    for look in looks:
        for p in look.get("parts", []):
            if p != "design":
                seen.setdefault(look["strategy"], {}).setdefault(p, set()).add(look["id"])
    return {s: {p: len(ids) for p, ids in d.items()} for s, d in seen.items()}


def record_viz_look(strategies_root: Path, preset: str, frm: str, to: str, extra: str = "") -> list[str]:
    """Note a viz run in the ledger when its range leaves design. Returns the
    parts the range touches (empty when there is no split)."""
    split = load_split(strategies_root)
    if not split:
        return []
    touched = parts(frm, to, split)
    if not set(touched) - {"design"}:
        return touched
    rid = "viz-" + hashlib.sha256(f"{preset}|{frm}|{to}|{extra}".encode()).hexdigest()[:10]
    if any(look.get("id") == rid for look in read_looks()):
        return touched
    entry = {"id": rid, "time": datetime.now().astimezone().isoformat(timespec="seconds"),
             "strategy": preset.split("/")[0], "preset": preset, "from": frm, "to": to,
             "parts": touched, "scratch": True, "source": "viz", "branch": "", "commit": ""}
    try:
        runs_dir().mkdir(parents=True, exist_ok=True)
        with (runs_dir() / "looks.jsonl").open("a") as f:
            f.write(json.dumps(entry, sort_keys=True) + "\n")
    except OSError:
        pass
    return touched


_tool_cache: dict = {}


def _tool(strategies_root: Path):
    """The strategies tree's tools/durability.py, reloaded when it changes, or
    resample.py when the tree has none."""
    path = strategies_root / "tools" / "durability.py"
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return resample
    if _tool_cache.get("key") != (str(path), mtime):
        spec = importlib.util.spec_from_file_location("strategies_durability", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _tool_cache.update(key=(str(path), mtime), mod=mod)
    return _tool_cache["mod"]


_subset_cache: dict = {}


def _subset(tool, split: dict, source: Path, wanted: list[str], full: dict | None) -> dict:
    """The numbers for only the trades dated inside the `wanted` parts of the
    split, from a sidecar's trade list. Kept until that file changes. The
    per-part table stays the whole run's, so the unselected parts still show."""
    key = (str(source), source.stat().st_mtime, tuple(wanted))
    if key not in _subset_cache:
        side = json.loads(source.read_text())
        acct = side.get("account")
        risk = acct["risk_usd"] if acct else None
        spans = [(str(split[p].get("from", "0000")), str(split[p].get("to", "9999"))) for p in wanted]
        trades = [t for t in side.get("trades", []) if any(lo <= tool.day_of(t) <= hi for lo, hi in spans)]
        if len(_subset_cache) > 64:
            _subset_cache.clear()
        _subset_cache[key] = tool.compute(trades, risk, split)
    out = dict(_subset_cache[key])
    if full and full.get("by_part"):
        out["by_part"] = full["by_part"]
    return out


def behind(root: Path, source: Path, only: str, wanted: str) -> dict | None:
    """The trades one Overview number is made of: a year, "drawdown", "streak",
    "underwater" or "top5", over the shown parts of the split. Same order, same R
    and same rules as tools/durability.py, so the list adds up to the number."""
    tool, split = _tool(root), load_split(root) or {}
    if tool is None or not re.fullmatch(r"\d{4}|drawdown|streak|underwater|top5", only):
        return None
    side = json.loads(source.read_text())
    risk = (side.get("account") or {}).get("risk_usd")
    spans = [(str(split[p].get("from", "0000")), str(split[p].get("to", "9999")))
             for p in wanted.split(",") if p in split]
    trades = [t for t in side.get("trades", [])
              if not spans or any(lo <= tool.day_of(t) <= hi for lo, hi in spans)]
    trades.sort(key=lambda t: (str(t.get("closed_at") or ""), str(t.get("opened_at") or "")))
    rs = [tool.trade_r(t, risk) for t in trades]
    lo = hi = 0  # the stretch is trades[lo:hi]
    if only == "top5":
        top = sorted(range(len(rs)), key=lambda i: -rs[i])[:5]
        picked = [trades[i] for i in top]
    elif only.isdigit():
        picked = [t for t in trades if tool.day_of(t)[:4] == only]
    else:
        eq = peak = worst = 0.0
        start = losing = 0  # first trade after the last high; after the last non-loss
        high = str(trades[0].get("closed_at") or "")[:10] if trades else ""
        for i, r in enumerate(rs):
            eq += r
            day = str(trades[i].get("closed_at") or "")[:10]
            if eq > peak:
                peak, start, high = eq, i + 1, day
            losing = losing if r < 0 else i + 1
            if only == "drawdown":
                size, first = peak - eq, start
            elif only == "streak":
                size, first = i + 1 - losing, losing
            else:
                size, first = (date.fromisoformat(day) - date.fromisoformat(high)).days if day and high else 0, start
            if size > worst:
                worst, lo, hi = size, first, i + 1
        picked = trades[lo:hi]
    label = {"drawdown": "max drawdown", "streak": "losing streak", "underwater": "under water", "top5": "top 5 trades"}
    return {"label": label.get(only, only), "trades": [f"{t.get('asset')}|{t.get('opportunity_id')}" for t in picked]}


def _wanted(request: web.Request, available: list[str]) -> list[str] | None:
    """The parts a request asks for, when that is a real subset of the run's."""
    asked = [p for p in request.query.get("parts", "").split(",") if p in available]
    return asked if asked and len(asked) < len(available) else None


def _records() -> list[dict]:
    out = []
    for path in runs_dir().glob("*/record.json"):
        try:
            rec = json.loads(path.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        dur = None
        try:
            dur = json.loads((path.parent / "durability.json").read_text())
        except (OSError, json.JSONDecodeError):
            pass
        row = {k: rec.get(k) for k in ("id", "strategy", "preset", "fill", "from", "to", "band", "branch",
                                       "note", "star", "last_run")}
        row["commit"] = (rec.get("commit") or "")[:7]
        row["risk_usd"] = (rec.get("account") or {}).get("risk_usd")
        row["durability"] = {k: v for k, v in dur.items() if k != "fan"} if dur else None
        out.append(row)
    return sorted(out, key=lambda r: r.get("last_run") or "", reverse=True)


class DurabilityApi:
    def __init__(self, strategies_root: Callable[[], Path], backtest_path: Callable[[], Path],
                 current_run: Callable[[], dict | None]):
        self._root, self._backtest_path, self._current_run = strategies_root, backtest_path, current_run

    def register(self, router) -> None:
        router.add_get("/durability", self._page)
        router.add_get("/api/durability", self._index)
        router.add_get("/api/durability/record", self._record)
        router.add_get("/api/durability/current", self._current)
        router.add_get("/api/durability/split", self._split)

    async def _page(self, request: web.Request) -> web.Response:
        resp = web.FileResponse(HTML_PATH)
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return resp

    async def _index(self, request: web.Request) -> web.Response:
        root = self._root()
        split = load_split(root)
        records = await asyncio.to_thread(_records)
        looks = read_looks()
        return web.json_response({
            "split": {p: {k: str(v) for k, v in split[p].items()} for p in PARTS if p in split} if split else None,
            "looks": look_counts(looks),
            "records": records,
            "current": self.loaded(),
        })

    def loaded(self) -> dict | None:
        """What the viz has loaded (its last Run) and when, for the picker."""
        try:
            mtime = self._backtest_path().stat().st_mtime
        except OSError:
            return None
        run = self._current_run() or {}
        preset = run.get("strategy")
        return {"id": "current", "preset": preset, "strategy": preset.split("/")[0] if preset else None,
                "fill": run.get("fill"), "from": run.get("from"), "to": run.get("to"),
                "last_run": datetime.fromtimestamp(mtime).astimezone().isoformat(timespec="seconds")}

    async def _split(self, request: web.Request) -> web.Response:
        """The split's dates and the per-strategy look counts, for the Run form."""
        split = load_split(self._root())
        return web.json_response({
            "split": {p: {k: str(v) for k, v in split[p].items()} for p in PARTS if p in split} if split else None,
            "looks": look_counts(read_looks()),
        })

    async def _record(self, request: web.Request) -> web.Response:
        rid = request.query.get("id", "")
        if not rid.isalnum():
            return web.json_response({"error": "bad id"}, status=400)
        rdir = runs_dir() / rid
        try:
            rec = json.loads((rdir / "record.json").read_text())
        except (OSError, json.JSONDecodeError):
            return web.json_response({"error": "no such record"}, status=404)
        dur = None
        try:
            dur = json.loads((rdir / "durability.json").read_text())
        except (OSError, json.JSONDecodeError):
            tool = _tool(self._root())
            if tool is not None:
                # a record from before the tool: compute it now, leave the store alone
                side = json.loads((rdir / "trades.json").read_text())
                acct = rec.get("account") or side.get("account")
                dur = await asyncio.to_thread(tool.compute, side.get("trades", []),
                                              acct["risk_usd"] if acct else None, load_split(self._root()))
        split = load_split(self._root())
        available = parts(rec.get("from"), rec.get("to"), split) if split else []
        wanted = _wanted(request, available)
        tool = _tool(self._root())
        if wanted and tool is not None:
            dur = await asyncio.to_thread(_subset, tool, split, rdir / "trades.json", wanted, dur)
        return web.json_response({"record": {k: rec.get(k) for k in (
            "id", "strategy", "preset", "fill", "from", "to", "band", "branch", "commit", "note", "star",
            "last_run", "metrics", "account")}, "durability": dur,
            "parts": {"available": available, "shown": wanted or available}})

    async def _current(self, request: web.Request) -> web.Response:
        """The numbers for the backtest the viz has loaded (its last Run)."""
        root = self._root()
        tool = _tool(root)
        if tool is None:
            return web.json_response({"error": "tools/durability.py not found in the strategies checkout"}, status=503)
        try:
            side = json.loads(self._backtest_path().read_text())
        except (OSError, json.JSONDecodeError):
            return web.json_response({"error": "no backtest loaded"}, status=404)
        acct = side.get("account")
        split = load_split(root)
        dur = await asyncio.to_thread(tool.compute, side.get("trades", []),
                                      acct["risk_usd"] if acct else None, split)
        loaded = self.loaded() or {}
        frm, to = loaded.get("from"), loaded.get("to")
        available = parts(frm, to, split) if split and (frm or to) else []
        wanted = _wanted(request, available)
        if wanted:
            dur = await asyncio.to_thread(_subset, tool, split, self._backtest_path(), wanted, dur)
        return web.json_response({
            "record": {**loaded, "band": "+".join(available) or None, "account": acct},
            "durability": dur,
            "parts": {"available": available, "shown": wanted or available},
        })
