"""Saved runs by id (?run=) and the run list (trade_viz/runs.py)."""
import asyncio
import json
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from aiohttp.test_utils import TestClient, TestServer

from viz import runs as runs_mod
from viz import server as srv

TRADE = {"asset": "xyz:XYZ100", "direction": "long", "entry": 100.0, "stop": 90.0, "tp": 120.0, "fill": 100.0,
         "opened_at": "2025-01-02T15:00:00", "filled_at": "2025-01-02T15:01:00", "closed_at": "2025-01-02T16:00:00",
         "r_pnl": 1.0, "gross_r_pnl": 1.0, "result": "win", "opportunity_id": "o1", "contracts": 2, "micro": False,
         "pnl_dollars": 400.0}
BASE = """roll_adjust = false
assets = ["xyz:XYZ100"]
[[source]]
asset = "xyz:XYZ100"
files = ["NQ"]
scale = 2.0
[[contract]]
asset = "xyz:XYZ100"
point_value = 20.0
round_turn = 4.0
"""


@pytest.fixture
def world(tmp_path, monkeypatch):
    strategies, store = tmp_path / "strategies", tmp_path / "runs"
    (strategies / "s").mkdir(parents=True)

    def git(*a):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], cwd=strategies,
                              check=True, capture_output=True, text=True).stdout.strip()
    git("init", "-q")
    (strategies / "s/base.toml").write_text(BASE)
    (strategies / "s/child.toml").write_text('base = "base.toml"\n')
    git("add", ".")
    git("commit", "-qm", "x")
    commit = git("rev-parse", "HEAD")
    # the checkout has moved on since the run
    (strategies / "s/base.toml").write_text(BASE.replace("NQ", "ES"))
    (strategies / "s/child.toml").unlink()

    def save(rid, last_run, **extra):
        d = store / rid
        d.mkdir(parents=True)
        rec = {"id": rid, "strategy": "s", "preset": "s/child.toml", "fill": "limit.toml", "from": "2025-01-01",
               "to": "2025-02-01", "commit": commit, "last_run": last_run, "metrics": {"trades": 1}, **extra}
        (d / "record.json").write_text(json.dumps(rec))
        (d / "trades.json").write_text(json.dumps({"trades": [TRADE], "account": {"size": 1, "risk_usd": 200}}))
        (d / "durability.json").write_text(json.dumps({"expectancy": 0.5, "t": 2.0}))
    save("aaaa11112222", "2026-01-01T00:00:00-06:00")
    save("bbbb11112222", "2026-01-02T00:00:00-06:00", star=True)
    monkeypatch.setenv("BT_RUNS_DIR", str(store))
    monkeypatch.setattr(srv, "STRATEGY_DIR", strategies)
    monkeypatch.setattr(runs_mod, "JOBS_URL", "http://127.0.0.1:1")
    return tmp_path


def get(world, *paths):
    async def go():
        server = srv.VizServer(backtest_path=world / "bt.json")
        async with TestClient(TestServer(server._app)) as c:
            out = []
            for p in paths:
                r = await c.get(p)
                out.append((r.status, await r.json()))
            return out
    loop = asyncio.new_event_loop()  # its own: other files here use the thread's default loop
    try:
        return loop.run_until_complete(go())
    finally:
        loop.close()


@pytest.fixture
def jobserver(monkeypatch):
    """A stand-in job server: replies[path] answers a GET, POST bodies land in `sent`."""
    class Fake:
        replies, sent = {"/projects": [{"name": "established"}, {"name": "raid"}]}, []

    class H(BaseHTTPRequestHandler):
        def answer(self, body):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def do_GET(self):
            self.answer(Fake.replies[self.path])

        def do_POST(self):
            Fake.sent.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
            self.answer({"id": 7})

        def log_message(self, *a):
            pass
    http = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=http.serve_forever, daemon=True).start()
    monkeypatch.setattr(runs_mod, "JOBS_URL", f"http://127.0.0.1:{http.server_port}")
    yield Fake
    http.shutdown()


def test_the_list_says_when_the_queue_is_down_and_still_names_the_picked_run(world):
    (status, body), = get(world, "/api/runs?project=raid&run=bbbb11112222")
    assert status == 200 and body["runs"] == body["jobs"] == body["projects"] == [] and "scripts/jobs.py serve" in body["jobs_error"]
    assert body["picked"]["preset"] == "s/child.toml" and body["picked"]["expectancy"] == 0.5


def test_list_carries_one_projects_runs_and_queue(world, jobserver):
    now = time.time()
    job = {"branch": "b", "note": "n", "args": ["s/child.toml", "--fill", "x"], "started": now - 5, "finished": None,
           "project": "raid"}
    run = {"id": "aaaa11112222", "strategy": "s", "preset": "s/child.toml", "expectancy": 0.5, "project": "raid",
           "last_run": "2020-01-01T00:00:00-06:00", "finished": now, "net_p5": 1}
    jobserver.replies["/runs?n=300&project=raid"] = {"runs": [run], "jobs": [
        {**job, "id": 4, "state": "queued"}, {**job, "id": 3, "state": "running"},
        {**job, "id": 2, "state": "failed", "finished": now - 60},
        {**job, "id": 1, "state": "failed", "finished": now - 9e5}]}
    jobserver.replies["/runs?n=300"] = {"runs": [], "jobs": []}
    (_, body), (_, every) = get(world, "/api/runs?project=raid&run=aaaa11112222", "/api/runs?run=cccc11112222")
    assert [(j["id"], j["state"]) for j in body["jobs"]] == [(3, "running"), (4, "queued"), (2, "failed")]
    assert body["jobs_error"] is None and body["jobs"][0]["seconds"] >= 5
    row, = body["runs"]
    assert row["expectancy"] == 0.5 and "net_p5" not in row and row["last_run"] > "2025"  # when this project ran it
    assert [p["name"] for p in body["projects"]] == ["established", "raid"] and body["picked"] is None
    assert every["runs"] == [] and every["picked"] is None


def test_the_vizs_own_run_stays_out_of_an_agents_project(world, jobserver):
    (world / "bt.json").write_text(json.dumps({"trades": []}))
    for q in ("", "&project=established", "&project=unsaved-edits", "&project=raid"):
        jobserver.replies["/runs?n=300" + q] = {"runs": [], "jobs": []}
    got = get(world, "/api/runs", *(f"/api/runs?project={p}" for p in ("established", "unsaved-edits", "raid")))
    assert [[r["id"] for r in b["runs"]] for _, b in got] == [["current"], ["current"], ["current"], []]


@pytest.mark.parametrize("picked, branch, project", [
    ("raid", "viz", "raid"), ("established", "master", "established"), ("", "master", "established"),
    ("established", "viz", "unsaved-edits"), ("", "viz", "unsaved-edits")])
def test_a_run_goes_to_the_picked_project_unless_edits_would_enter_established(jobserver, picked, branch, project):
    jobserver.sent.clear()
    assert runs_mod.submit("0" * 40, branch, ["s/x.toml"], {}, picked) == 7
    assert jobserver.sent[-1][0] == "/jobs" and jobserver.sent[-1][1]["project"] == project
    assert ("/projects" in [path for path, _ in jobserver.sent]) == (project == "unsaved-edits")


def test_the_vizs_own_running_backtest_is_listed(world):
    async def go():
        server = srv.VizServer(backtest_path=world / "bt.json")
        async with TestClient(TestServer(server._app)) as c:
            server._bt_run = {"running": True, "strategy": "s/child.toml", "started_at": time.time() - 3}
            async with server._backtest_lock:
                during = await (await c.get("/api/runs")).json()
            return during["jobs"], (await (await c.get("/api/runs")).json())["jobs"]
    loop = asyncio.new_event_loop()
    try:
        during, after = loop.run_until_complete(go())
    finally:
        loop.close()
    assert [(j["state"], j["preset"], j["seconds"]) for j in during] == [("running", "s/child.toml", 3)] and after == []


def test_a_saved_run_opens_by_id_with_the_files_of_its_commit(world):
    (s1, trades), (s2, sizing) = get(world, "/api/trades?source=backtest&run=aaaa11112222",
                                     "/api/backtest/sizing?run=aaaa11112222")
    assert s1 == 200 and trades["count"] == 1 and trades["trades"][0]["opportunity_id"] == "o1"
    assert trades["sources"]["xyz:XYZ100"]["files"] == ["NQ"]  # not the edited ES
    assert trades["meta"]["strategy"] == "s/child.toml" and "preset_path" not in trades["meta"]
    assert s2 == 200 and sizing["available"] and sizing["specs"]["xyz:XYZ100"]["point_value"] == 20.0


def test_the_chart_uses_the_runs_own_price_source(world, monkeypatch):
    seen = []

    async def candles(asset, start, end, override=None, fetch=None):
        seen.append(override)
        return [], "x"
    monkeypatch.setattr(srv, "_get_candles", candles)
    get(world, "/api/chart?asset=xyz:XYZ100&entry=1735830000&source=backtest&run=aaaa11112222")
    assert seen == [{"files": ["NQ"], "scale": 2.0, "offset": 0.0}]


@pytest.mark.parametrize("trade_id, shifted", [("o1", True), ("o1-NQH5", False)])
def test_candles_are_shifted_only_when_the_run_was_roll_adjusted(world, monkeypatch, trade_id, shifted):
    path = world / "runs/aaaa11112222/trades.json"
    path.write_text(json.dumps({"trades": [{**TRADE, "opportunity_id": trade_id}]}))

    async def candles(*a, **k):
        return [{"time": 1735830000, "open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0}], "x"
    monkeypatch.setattr(srv, "_get_candles", candles)
    monkeypatch.setattr(srv, "_run_roll_shift", lambda asset, override, run: (lambda t: 7.0) if run else None)
    (_, body), = get(world, "/api/chart?asset=xyz:XYZ100&entry=1735830000&source=backtest&run=aaaa11112222")
    assert body["candles"][0]["open"] == (8.0 if shifted else 1.0)


@pytest.mark.parametrize("rid", ["cccc11112222", "..", "../x"])
def test_an_unknown_run_is_a_404_not_the_loaded_one(world, rid):
    (status, body), = get(world, f"/api/trades?source=backtest&run={rid}")
    assert status == 404 and "no saved run" in body["error"]


def test_a_saved_run_counts_wins_and_r_as_the_overview_does(world):
    path = world / "runs/aaaa11112222/trades.json"
    timed = {**TRADE, "opportunity_id": "o2", "result": "inconclusive", "r_pnl": 0.9, "pnl_dollars": 50.0}
    lost = {**TRADE, "opportunity_id": "o3", "result": "loss", "pnl_dollars": -100.0}
    path.write_text(json.dumps({"trades": [TRADE, timed, lost], "account": {"size": 1, "risk_usd": 200}}))
    (_, body), = get(world, "/api/trades?source=backtest&run=aaaa11112222")
    got = {t["opportunity_id"]: (t["outcome"], t["r_pnl"]) for t in body["trades"]}
    assert got == {"o1": ("win", 2.0), "o2": ("win", 0.25), "o3": ("loss", -0.5)}


def test_snapshot_is_head_until_something_differs(world):
    root = world / "strategies"

    def git(*a):
        return subprocess.run(["git", *a], cwd=root, check=True, capture_output=True, text=True).stdout
    subprocess.run(["git", "checkout", "-q", "."], cwd=root, check=True)
    head = git("rev-parse", "HEAD").strip()
    assert runs_mod.snapshot(root, "s/child.toml", {})[0] == head
    # an edit in another folder, a new file beside the preset, a composed preset
    (root / "s/base.toml").write_text("edited = 1\n")
    (root / "t").mkdir()
    (root / "t/p.toml").write_text("p = 1\n")
    (root / "loose.md").write_text("not the run's\n")
    status = git("status", "--porcelain")
    commit, branch = runs_mod.snapshot(root, "t/p.toml", {"t/p@d.toml": "q = 1\n"})
    assert (commit, branch) != (head, "") and runs_mod.snapshot(root, "t/p.toml", {"t/p@d.toml": "q = 1\n"})[0] == commit
    assert git("show", f"{commit}:s/base.toml") == "edited = 1\n"
    assert git("show", f"{commit}:t/p@d.toml") == "q = 1\n"
    assert "loose.md" not in git("ls-tree", "-r", "--name-only", commit)
    assert git("status", "--porcelain") == status and git("rev-parse", "HEAD").strip() == head


@pytest.mark.parametrize("state, log, want", [
    ("done", "  aaaa11112222  2026-01-01  master ...", ("aaaa11112222", None, False)),
    ("done", "same inputs as an existing record, not rerun\n* aaaa11112222  2026-01-01  x", ("aaaa11112222", None, True)),
    ("failed", "engine failed", (None, "job 7 failed: engine failed", False)),
    ("done", "nothing", (None, "job 7 finished without a record: nothing", False)),
])
def test_a_run_goes_to_the_queue_and_comes_back_as_its_record(world, monkeypatch, state, log, want):
    subprocess.run(["git", "checkout", "-q", "."], cwd=world / "strategies", check=True)
    sent = []
    states = iter(["queued", "running", state])
    monkeypatch.setattr(runs_mod, "submit", lambda *a: sent.append(a) or 7)
    monkeypatch.setattr(runs_mod, "job", lambda jid: {"state": next(states), "started": 1.0, "finished": 2.0,
                                                       "record": want[0]})
    monkeypatch.setattr(runs_mod, "job_log", lambda jid: log)
    monkeypatch.setattr(srv, "_record_observed_timing", lambda *a: None)
    monkeypatch.setattr(srv, "record_viz_look", lambda *a: pytest.fail("the job server writes the looks ledger"))
    plan = {"strategy": "s/child.toml", "dataset": "live.toml", "dataset_label": "live", "fill": "limit.toml",
            "fill_from": "request", "warmup_days": 30, "conflict": None, "override": False, "sources": {},
            "from": "2025-01-01", "to": "2025-02-01", "segments": [("2025-01-01", "2025-02-01")], "env": {},
            "effective_sources": {}, "transplant": None, "assets": None}
    monkeypatch.setattr(srv.VizServer, "_resolve_run_plan", lambda self, payload: plan)

    async def go():
        server = srv.VizServer(backtest_path=world / "bt.json")

        async def nothing():
            pass
        monkeypatch.setattr(server, "_sync_data", nothing)
        async with TestClient(TestServer(server._app)) as c:
            started = await (await c.post("/api/backtest/run", json={})).json()
            while True:
                s = await (await c.get("/api/backtest/status")).json()
                if not s["running"] and not server._bt_run["running"]:
                    return started, s
                await asyncio.sleep(0.05)
    loop = asyncio.new_event_loop()
    try:
        started, s = loop.run_until_complete(asyncio.wait_for(go(), 20))
    finally:
        loop.close()
    assert started["job"] == 7 and (s["run"], s.get("error"), bool(s.get("cached"))) == want
    assert sent[0][2] == ["s/child.toml", "--fill", "limit.toml", "--from", "2025-01-01", "--to", "2025-02-01",
                          "--", "--warmup-days", "30"]


def test_a_run_is_refused_when_the_queue_is_down(world):
    with pytest.raises(RuntimeError, match="scripts/jobs.py serve"):
        runs_mod.submit("0" * 40, "b", [], {})


@pytest.mark.parametrize("config, takes", [({"slots": 2}, True), ({"read_only": True}, False)])
def test_a_server_showing_a_copy_leaves_runs_to_the_viz(jobserver, monkeypatch, config, takes):
    monkeypatch.setitem(jobserver.replies, "/config", config)
    assert runs_mod.takes_jobs() is takes


def test_runs_stay_here_without_a_server_and_are_refused_by_a_dead_one(world, monkeypatch):
    assert runs_mod.takes_jobs()  # submit() then says it is down
    monkeypatch.setattr(runs_mod, "JOBS_URL", "")
    assert not runs_mod.takes_jobs()


@pytest.mark.parametrize("state, ago, runs, offered", [
    ("failed", 9e5, [], False), ("failed", 60, [], True), ("queued", None, [], True), (None, None, ["r"], True)])
def test_unsaved_edits_is_offered_only_while_it_lists_something(world, jobserver, monkeypatch, state, ago, runs, offered):
    """Its jobs outlive deleted results, so the job count does not tell."""
    monkeypatch.setitem(jobserver.replies, "/projects", [{"name": "established"}, {"name": "unsaved-edits", "jobs": 3}])
    monkeypatch.setitem(jobserver.replies, "/runs?n=300&project=raid", {"runs": [], "jobs": []})
    jobs = [{"state": state, "finished": ago and time.time() - ago}] if state else []
    monkeypatch.setitem(jobserver.replies, "/runs?n=1&project=unsaved-edits", {"runs": runs, "jobs": jobs})
    (_, body), = get(world, "/api/runs?project=raid")
    assert body["jobs_error"] is None and ("unsaved-edits" in [p["name"] for p in body["projects"]]) is offered
