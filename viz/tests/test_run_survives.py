"""A backtest outlives the server that started it."""
from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time

import pytest

from viz import server as srv


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data").mkdir()
    monkeypatch.setattr(srv, "DATA_DIR", tmp_path / "data")
    return tmp_path


def _record(root, **over) -> dict:
    run = {"run_id": "abc123", "running": True, "pid": None, "started_at": time.time() - 5, "strategy": "s.toml",
           "fill": "f.toml", "dataset": "d.toml", "from": "2024-01-01", "to": "2024-02-01", "warmup_days": 0,
           "segments_total": 1, "segments_done": 0, "error": None, "job": None, **over}
    (root / "data" / "bt.run.json").write_text(json.dumps(run))
    return run


def _restart(root) -> srv.VizServer:
    """A new server over the same files, run until the run it found is settled."""
    server = srv.VizServer(backtest_path=root / "data" / "bt.json")

    async def go():
        server.adopt_run()
        if server._run_task:
            await asyncio.wait_for(server._run_task, 10)
    asyncio.run(go())
    return server


def test_a_run_that_finished_unwatched_is_published_and_labeled(root):
    _record(root, effective_sources={"ES": {"files": ["MES"]}})
    (root / "data" / "bt.run-abc123.json").write_text('{"trades": []}')
    server = _restart(root)
    assert server._bt_run["running"] is False and server._bt_run["error"] is None
    assert json.loads(server.backtest_path.read_text())["sources"]["ES"]["files"] == ["MES"]
    assert server._load_backtest_meta()["uid"] == "s×f×d@2024-01-01..2024-02-01"
    assert not (root / "data" / "bt.run-abc123.json").exists()


@pytest.mark.parametrize("left", [None, '{"trades": ['])
def test_a_run_without_a_whole_report_leaves_the_last_result_alone(root, left):
    (root / "data" / "bt.json").write_text('{"trades": [], "label": "before"}')
    _record(root)
    if left:
        (root / "data" / "bt.run-abc123.json").write_text(left)
    server = _restart(root)
    assert "while the server was down" in server._bt_run["error"]
    assert json.loads(server.backtest_path.read_text())["label"] == "before"
    assert not (root / "data" / "bt.run-abc123.json").exists()


def test_a_stitched_run_cut_short_is_not_a_result(root):
    _record(root, segments_total=3, segments_done=1)
    (root / "data" / "bt.seg0.json").write_text('{"trades": []}')
    server = _restart(root)
    assert "segment 2/3" in server._bt_run["error"] and not server.backtest_path.exists()
    assert not (root / "data" / "bt.seg0.json").exists()


@pytest.mark.parametrize("text", ["", "[]", '{"running": true}', '{"running": false, "run_id": "a"}'])
def test_a_record_that_is_not_an_unfinished_run_is_ignored(root, text):
    (root / "data" / "bt.run.json").write_text(text)
    server = _restart(root)
    assert server._bt_run is None and server._run_task is None


def test_a_killed_server_leaves_the_run_going_and_the_next_one_picks_it_up(root):
    (root / "scripts").mkdir()
    sh = root / "scripts" / "backtest.sh"
    sh.write_text('#!/bin/sh\nsleep 1.5\necho progress >&2\nprintf \'{"trades": []}\' > "$BT_BACKTEST_JSON"\n')
    sh.chmod(0o755)
    (root / "first.py").write_text(f"""
import asyncio, json, os
from viz import server as srv
s = srv.VizServer(backtest_path=srv.Path("data/bt.json"))
async def go():
    s._bt_run = run = json.loads({json.dumps(json.dumps(_record(root)))})
    s._drive(s._run_backtest_task(run, dict(os.environ), [("2024-01-01", "2024-02-01")]))
    await asyncio.sleep(60)
asyncio.run(go())
""")
    env = {**os.environ, "PYTHONPATH": str(srv.Path(srv.__file__).parents[1])}
    first = subprocess.Popen([sys.executable, "first.py"], env=env, start_new_session=True)
    state = root / "data" / "bt.run.json"
    for _ in range(100):
        if json.loads(state.read_text()).get("pid"):
            break
        time.sleep(0.05)
    os.killpg(first.pid, signal.SIGINT)  # as Ctrl-C in its terminal would
    first.wait(5)
    server = _restart(root)
    assert server._bt_run["error"] is None and server._bt_run["adopted"] is True
    assert json.loads(server.backtest_path.read_text()) == {"trades": []}
