"""/api/trace/*, /replay and the traced backtest run, against tests/fixtures/trace/."""
from __future__ import annotations

import asyncio
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from viz import server as srv

FIXTURE = Path(__file__).parent / "fixtures" / "trace"
ASSET = "xyz:SP500"


def _t(s: str) -> int:
    return int(datetime.fromisoformat(s).replace(tzinfo=UTC).timestamp())


# One loop for the module: an aiohttp app stays bound to the first it served on.
_LOOP = asyncio.new_event_loop()


def _run(coro):
    return _LOOP.run_until_complete(coro)


@pytest.fixture
def viz(tmp_path, monkeypatch):
    """A server whose sidecar and trace dir are copies of the fixture."""
    monkeypatch.chdir(tmp_path)
    data = tmp_path / "data"
    data.mkdir()
    trace = data / "backtest_trades.trace"
    shutil.copytree(FIXTURE, trace)
    shutil.copy(FIXTURE / "backtest_trades.json", data / "backtest_trades.json")
    monkeypatch.delenv("TRACE_DIR", raising=False)
    monkeypatch.setattr(srv, "STRATEGIES_ROOT", tmp_path / "strategies")
    s = srv.VizServer(backtest_path=data / "backtest_trades.json")
    assert s.trace_dir == data / "backtest_trades.trace"   # default: sidecar name, .trace
    return s


async def _get(s, path):
    client = TestClient(TestServer(s._app))
    await client.start_server()
    try:
        resp = await client.get(path)
        ctype = resp.headers.get("Content-Type", "")
        body = await (resp.json() if "json" in ctype else resp.text())
        return resp.status, body
    finally:
        await client.close()


def test_trace_dir_env(tmp_path, monkeypatch):
    monkeypatch.setenv("TRACE_DIR", str(tmp_path / "elsewhere"))
    s = srv.VizServer(backtest_path=tmp_path / "bt.json")
    assert s.trace_dir == tmp_path / "elsewhere"


def test_manifest(viz):
    st, body = _run(_get(viz, "/api/trace/manifest"))
    assert st == 200
    assert body["available"] is True and body["stale"] is False
    assert body["assets"] == [ASSET] and body["counts"][ASSET] == 47
    assert body["from"] == "2026-07-14T00:00:00" and body["detail"] == "basic"
    # Frame links carry this id; it is the trace's own sidecar sha, shortened.
    assert isinstance(body["trace_id"], str) and len(body["trace_id"]) == 10


def test_manifest_stale(viz):
    viz.backtest_path.write_text('{"trades": []}\n')
    st, body = _run(_get(viz, "/api/trace/manifest"))
    assert st == 200 and body["stale"] is True
    st, body = _run(_get(viz, f"/api/trace/window?asset={ASSET}&from=2026-07-14&to=2026-07-15"))
    assert st == 409 and body["stale"] is True


def test_window(viz):
    st, body = _run(_get(viz, f"/api/trace/window?asset={ASSET}&from=2026-07-14T13:30:00&to=2026-07-14T14:00:00"))
    assert st == 200
    assert body["snapshot"]["b"] == _t("2026-07-14T00:00:00")
    assert any(r["k"] == "sw.final" for r in body["records"])
    st, body = _run(_get(viz, f"/api/trace/window?asset={ASSET}&from=2026-07-14&to=2026-07-17"))
    assert st == 400 and "days" in body["error"]
    st, body = _run(_get(viz, f"/api/trace/window?asset={ASSET}&from=nope&to=2026-07-14"))
    assert st == 400
    st, body = _run(_get(viz, "/api/trace/window?asset=xyz:CL&from=2026-07-14&to=2026-07-15"))
    assert st == 404


def test_bar(viz):
    b = _t("2026-07-14T13:33:00")
    st, body = _run(_get(viz, f"/api/trace/bar?asset={ASSET}&b={b}"))
    assert st == 200
    runs = {r["run"]: r for r in body["runs"]}
    assert runs["Ov2_xyz:SP500_7"]["outcome"] == "pass"
    assert runs["Ov2_xyz:SP500_7"]["p"] == "D7"
    assert "trg.fire" in runs["D7"]["kinds"]


def test_run(viz):
    st, body = _run(_get(viz, f"/api/trace/run?asset={ASSET}&run=Ov2_xyz:SP500_8"))
    assert st == 200
    assert body["chain"][0]["run"] == "D8"
    assert body["chain"][-1]["run"] == "L0.5" and body["chain"][-1]["present"] is False
    st, _ = _run(_get(viz, f"/api/trace/run?asset={ASSET}&run=nope"))
    assert st == 404


def test_diagram_missing_then_present(viz, tmp_path):
    st, body = _run(_get(viz, "/api/trace/diagram?strategy=trend-v2"))
    assert st == 404 and "does not exist" in body["error"]
    d = tmp_path / "strategies" / "trend-v2" / "debugger"
    d.mkdir(parents=True)
    for name in ("geometry", "candidate", "details"):
        (d / f"{name}.json").write_text(json.dumps({"name": name}))
    st, body = _run(_get(viz, "/api/trace/diagram?strategy=trend-v2"))
    assert st == 404 and "node_map.json" in body["error"]
    (d / "node_map.json").write_text(json.dumps({"name": "node_map"}))
    st, body = _run(_get(viz, "/api/trace/diagram"))
    assert st == 200
    assert {k: body[k]["name"] for k in ("geometry", "candidate", "details", "node_map")} == {
        "geometry": "geometry", "candidate": "candidate", "details": "details", "node_map": "node_map"}
    st, _ = _run(_get(viz, "/api/trace/diagram?strategy=../etc"))
    assert st == 400


def test_replay_page(viz, tmp_path, monkeypatch):
    page = tmp_path / "replay.html"
    page.write_text("<!doctype html><title>replay</title>")
    (tmp_path / "replay.js").write_text("// replay")
    monkeypatch.setattr(srv, "REPLAY_HTML_PATH", page)
    st, body = _run(_get(viz, "/replay"))
    assert st == 200 and "replay" in body
    st, body = _run(_get(viz, "/replay.js"))
    assert st == 200 and body == "// replay"
    st, _ = _run(_get(viz, "/overlay.js"))
    assert st == 404


def test_replay_page_installed(viz):
    if not srv.REPLAY_HTML_PATH.exists():
        pytest.skip("replay.html not installed yet")
    st, _ = _run(_get(viz, "/replay"))
    assert st == 200


# ── POST /api/backtest/run with a trace window ──────────────────────────────

def _presets(root: Path) -> None:
    for sub in ("config/strategy", "config/fill", "config/datasets"):
        (root / sub).mkdir(parents=True, exist_ok=True)
    (root / "config/strategy/live.toml").write_text('assets = ["xyz:SP500"]\n[strategy]\nmin_score = 5.0\n')
    (root / "config/fill/market_hybrid_a.toml").write_text("[fill]\n")
    (root / "config/datasets/live.toml").write_text("# Dataset: live\n")


def _stub_traced_backtest(root: Path) -> None:
    """A backtest.sh that records its BT_TRACE_* env, writes a sidecar and,
    when asked to trace, a manifest naming that sidecar's sha256."""
    sh = root / "scripts" / "backtest.sh"
    sh.parent.mkdir(parents=True, exist_ok=True)
    sh.write_text(f"""#!/usr/bin/env bash
printf '%s\\n' "${{BT_TRACE_DIR-<unset>}}" "${{BT_TRACE_FROM-<unset>}}" "${{BT_TRACE_TO-<unset>}}" \\
  "${{BT_TRACE_DETAIL-<unset>}}" > "{root}/data/_trace_env.txt"
printf '{{"trades":[]}}' > "$BT_BACKTEST_JSON"
if [[ -n "${{BT_TRACE_DIR:-}}" ]]; then
  mkdir -p "$BT_TRACE_DIR"
  sha=$(sha256sum "$BT_BACKTEST_JSON" | cut -d' ' -f1)
  printf '{{"schema":1,"sidecar_sha256":"%s","assets":{{}}}}' "$sha" > "$BT_TRACE_DIR/manifest.json"
fi
""")
    sh.chmod(0o755)


@pytest.fixture
def run_root(tmp_path, monkeypatch):
    _presets(tmp_path)
    _stub_traced_backtest(tmp_path)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data").mkdir()
    monkeypatch.delenv("TRACE_DIR", raising=False)
    monkeypatch.setattr(srv, "STRATEGY_DIR", tmp_path / "config" / "strategy")
    monkeypatch.setattr(srv, "FILL_DIR", tmp_path / "config" / "fill")
    monkeypatch.setattr(srv, "DATASET_DIR", tmp_path / "config" / "datasets")
    monkeypatch.setattr(srv, "DATA_DIR", tmp_path / "data")

    async def _no_sync(self):
        return None
    monkeypatch.setattr(srv.VizServer, "_sync_data", _no_sync)
    return tmp_path


async def _post_and_wait(s, payload):
    client = TestClient(TestServer(s._app))
    await client.start_server()
    try:
        resp = await client.post("/api/backtest/run", json=payload)
        body = await resp.json()
        if resp.status != 200:
            return resp.status, body, None
        for _ in range(50):
            st = await (await client.get("/api/backtest/status")).json()
            if not st["running"]:
                break
            await asyncio.sleep(0.1)
        man = await (await client.get("/api/trace/manifest")).json()
        return resp.status, st, man
    finally:
        await client.close()


def _mk(root: Path) -> srv.VizServer:
    return srv.VizServer(
                              backtest_path=root / "data" / "backtest_trades.json")


def test_run_with_trace_sets_env_and_keeps_trace_fresh(run_root):
    s = _mk(run_root)
    st, status, man = _run(_post_and_wait(s, {
        "from": "2026-07-01", "to": "2026-07-20", "strategy": "live.toml", "dataset": "live.toml",
        "trace": {"detail": "full"},
    }))
    assert st == 200 and status.get("error") is None
    env = (run_root / "data" / "_trace_env.txt").read_text().split("\n")
    # The whole run is traced from the engine's first loaded bar: no window env.
    assert env[:4] == [str(run_root / "data" / "backtest_trades.trace"), "<unset>", "<unset>", "full"]
    # The server rewrote the sidecar after the engine (freshness stamp); the
    # manifest followed it, so the trace is not stale.
    assert man["available"] is True and man["stale"] is False
    m = json.loads((run_root / "data" / "backtest_trades.trace" / "manifest.json").read_text())
    assert m["restamped_by"] == "trade-viz" and m["engine_sidecar_sha256"] != m["sidecar_sha256"]


def test_run_without_trace_passes_no_trace_env(run_root, monkeypatch):
    monkeypatch.setenv("BT_TRACE_DIR", "/should/not/leak")
    s = _mk(run_root)
    st, status, _ = _run(_post_and_wait(s, {"from": "2026-07-01", "to": "2026-07-20",
                                            "strategy": "live.toml", "dataset": "live.toml"}))
    assert st == 200 and status.get("error") is None
    env = (run_root / "data" / "_trace_env.txt").read_text().split("\n")
    assert env[:4] == ["<unset>"] * 4


@pytest.mark.parametrize("trace,needle", [
    ({"from": "2026-07-13", "to": "2026-07-15"}, "whole run including warmup"),
    ({"to": "2026-07-15"}, "whole run including warmup"),
    ({"detail": "verbose"}, "basic or full"),
])
def test_run_rejects_bad_trace_request(run_root, trace, needle):
    s = _mk(run_root)
    st, body, _ = _run(_post_and_wait(s, {"from": "2026-07-01", "to": "2026-07-20",
                                          "strategy": "live.toml", "dataset": "live.toml", "trace": trace}))
    assert st == 400 and needle in body["error"]


def test_run_rejects_trace_over_cap(run_root):
    s = _mk(run_root)
    st, body, _ = _run(_post_and_wait(s, {"from": "2026-05-01", "to": "2026-07-20",
                                          "strategy": "live.toml", "dataset": "live.toml",
                                          "trace": {"detail": "basic"}}))
    assert st == 400 and "31 days" in body["error"]


def test_run_rejects_trace_across_rewarm_segments(run_root, monkeypatch):
    monkeypatch.setattr(srv, "_strategy_viz_rewarm", lambda name: True)
    monkeypatch.setattr(srv, "_strategy_viz_warmup", lambda name: 10)
    monkeypatch.setattr(srv, "_rewarm_segments", lambda f, t, w: [("2026-07-01", "2026-07-10"), ("2026-07-11", "2026-07-20")])
    s = _mk(run_root)
    st, body, _ = _run(_post_and_wait(s, {"from": "2026-07-01", "to": "2026-07-20",
                                          "strategy": "live.toml", "dataset": "live.toml",
                                          "trace": {"detail": "basic"}}))
    assert st == 400 and "one engine process" in body["error"]
