"""The date split, the looks ledger and the /durability reads (trade_viz/durability.py)."""
import asyncio
import json

import pytest
from aiohttp.test_utils import TestClient, TestServer

from viz import durability as dur
from viz import server as srv

SPLIT = """
[design]
from = "2019-08-01"
to = "2025-12-31"
[validation]
from = "2026-01-01"
to = "2026-06-30"
[holdout]
from = "2026-07-01"
"""

# Stands in for the strategies tree' tools/durability.py: same entry point, fixed answer.
TOOL = """
def day_of(t):
    return str(t.get("opened_at") or "")[:10]

def compute(trades, risk_usd=None, split=None):
    by_part = {p: {} for p in ("design", "validation", "holdout") if split and any(
        split[p].get("from", "0000") <= day_of(t) <= split[p].get("to", "9999") for t in trades)}
    return {"trades": len(trades), "risk_usd": risk_usd, "has_split": bool(split), "fan": {"actual": [0.0]},
            "net_r": sum(t.get("r_pnl", 0.0) for t in trades), "by_part": by_part}
"""


@pytest.fixture
def roots(tmp_path, monkeypatch):
    strategies, runs = tmp_path / "strategies", tmp_path / "runs"
    (strategies / "tools").mkdir(parents=True)
    (strategies / "split.toml").write_text(SPLIT)
    (strategies / "tools" / "durability.py").write_text(TOOL)
    runs.mkdir()
    monkeypatch.setenv("BT_RUNS_DIR", str(runs))
    monkeypatch.setattr(srv, "STRATEGY_DIR", strategies)
    dur._tool_cache.clear()
    return strategies, runs


def test_parts_of_a_range(roots):
    split = dur.load_split(roots[0])
    assert dur.parts("2019-08-01", "2025-12-31", split) == ["design"]
    assert dur.parts("2026-01-01", "2026-06-30", split) == ["validation"]
    assert dur.parts("2025-12-31", "2026-01-01", split) == ["design", "validation"]
    assert dur.parts("2026-07-01", None, split) == ["holdout"]
    assert dur.parts(None, None, split) == ["design", "validation", "holdout"]
    assert dur.design_window(roots[0]) == {"from": "2019-08-01", "to": "2025-12-31"}


def test_no_split_file_means_no_default_and_no_ledger(tmp_path, monkeypatch):
    monkeypatch.setenv("BT_RUNS_DIR", str(tmp_path / "runs"))
    assert dur.design_window(tmp_path) is None
    assert dur.record_viz_look(tmp_path, "plan/plan.toml", "2026-08-01", "2026-09-01") == []
    assert not (tmp_path / "runs").exists()


def test_viz_run_outside_design_is_counted_once(roots):
    strategies, runs = roots
    assert dur.record_viz_look(strategies, "plan/plan.toml", "2020-01-01", "2021-01-01") == ["design"]
    assert not (runs / "looks.jsonl").exists()
    for _ in range(2):
        assert dur.record_viz_look(strategies, "plan/plan.toml", "2026-03-01", "2026-08-01") == ["validation", "holdout"]
    dur.record_viz_look(strategies, "plan/plan_cme.toml", "2026-07-01", "2026-08-01")
    # the same preset and dates with a different setup (an edited knob) is another look
    dur.record_viz_look(strategies, "plan/plan_cme.toml", "2026-07-01", "2026-08-01", "rev-a")
    dur.record_viz_look(strategies, "plan/plan_cme.toml", "2026-07-01", "2026-08-01", "rev-a")
    looks = dur.read_looks()
    assert [l["preset"] for l in looks] == ["plan/plan.toml", "plan/plan_cme.toml", "plan/plan_cme.toml"]
    assert looks[0]["source"] == "viz" and looks[0]["strategy"] == "plan"
    assert dur.look_counts(looks) == {"plan": {"validation": 1, "holdout": 3}}


def test_strategy_listing_defaults_to_the_design_range(roots, monkeypatch):
    strategies, _ = roots
    monkeypatch.setattr(srv, "STRATEGY_DIR", strategies)
    (strategies / "a").mkdir()
    (strategies / "a" / "plain.toml").write_text('factory = "x"\n')
    (strategies / "a" / "own.toml").write_text('factory = "x"\n[viz]\nfrom = "2024-01-01"\nto = "2024-06-01"\n')
    listed = srv._strategy_presets_with_desc(["a/plain.toml", "a/own.toml"])
    rows = {r["name"]: r["window"] for r in listed}
    # only the split's default is marked, so Max history can override it
    assert {r["name"]: r["window_design"] for r in listed} == {"a/plain.toml": True, "a/own.toml": False}
    assert rows["a/plain.toml"] == {"from": "2019-08-01", "to": "2025-12-31"}
    assert rows["a/own.toml"] == {"from": "2024-01-01", "to": "2024-06-01"}


def test_api_reads_records_and_the_loaded_backtest(roots, tmp_path):
    strategies, runs = roots
    rdir = runs / "abc123"
    rdir.mkdir()
    (rdir / "record.json").write_text(json.dumps({
        "id": "abc123", "strategy": "plan", "preset": "plan/plan.toml", "from": "2019-08-01", "to": "2025-12-31",
        "band": "design", "branch": "b", "commit": "0123456789", "note": "n", "star": False,
        "last_run": "2026-12-25T00:00:00", "account": {"risk_usd": 500}}))
    (rdir / "trades.json").write_text(json.dumps({"trades": [{"r_pnl": 1.0}, {"r_pnl": -1.0}]}))
    dur.record_viz_look(strategies, "plan/plan.toml", "2026-07-01", "2026-08-01")
    bt = tmp_path / "bt.json"
    bt.write_text(json.dumps({"trades": [{"r_pnl": 1.0}], "account": {"risk_usd": 350}}))
    async def scenario():
        server = srv.VizServer(bt)
        client = TestClient(TestServer(server._app))
        await client.start_server()
        try:
            assert (await client.get("/durability")).status == 200
            body = await (await client.get("/api/durability")).json()
            assert body["split"]["holdout"] == {"from": "2026-07-01"}
            assert body["looks"] == {"plan": {"holdout": 1}}
            assert [r["id"] for r in body["records"]] == ["abc123"]
            assert body["current"]["id"] == "current" and body["current"]["last_run"]
            assert "runs_dir" not in body  # no filesystem paths on the page
            assert body["records"][0]["durability"] is None  # no durability.json yet
            # a record from before the tool is computed on read, with its own risk unit
            one = await (await client.get("/api/durability/record?id=abc123")).json()
            assert one["durability"]["trades"] == 2 and one["durability"]["risk_usd"] == 500
            (rdir / "durability.json").write_text(json.dumps({"trades": 7, "fan": {"actual": [0.0]}}))
            one = await (await client.get("/api/durability/record?id=abc123")).json()
            assert one["durability"]["trades"] == 7
            body = await (await client.get("/api/durability")).json()
            assert body["records"][0]["durability"] == {"trades": 7}  # the list leaves the fan out
            cur = await (await client.get("/api/durability/current")).json()
            assert cur["durability"]["trades"] == 1 and cur["durability"]["risk_usd"] == 350
            # one part of a run that covers several: only that part's trades are measured
            two = runs / "def456"
            two.mkdir()
            (two / "record.json").write_text(json.dumps({
                "id": "def456", "strategy": "plan", "preset": "plan/plan.toml", "from": "2019-08-01", "to": "2026-03-01"}))
            (two / "trades.json").write_text(json.dumps({"trades": [
                {"r_pnl": 1.0, "opened_at": "2025-03-03T10:00:00"}, {"r_pnl": 2.0, "opened_at": "2025-03-04T10:00:00"},
                {"r_pnl": -1.0, "opened_at": "2026-02-02T10:00:00"}]}))
            both = await (await client.get("/api/durability/record?id=def456")).json()
            assert both["parts"] == {"available": ["design", "validation"], "shown": ["design", "validation"]}
            assert both["durability"]["trades"] == 3
            val = await (await client.get("/api/durability/record?id=def456&parts=validation")).json()
            assert val["parts"]["shown"] == ["validation"]
            assert val["durability"]["trades"] == 1 and val["durability"]["net_r"] == -1.0
            assert set(val["durability"]["by_part"]) == {"design", "validation"}  # the table keeps the whole run
            same = await (await client.get("/api/durability/record?id=def456&parts=design,validation")).json()
            assert same["durability"]["trades"] == 3
            assert (await client.get("/api/durability/record?id=../x")).status == 400
            assert (await client.get("/api/durability/record?id=nope")).status == 404
        finally:
            await client.close()

    asyncio.run(scenario())


def test_split_endpoint_gives_dates_and_look_counts(roots):
    strategies, runs = roots
    dur.record_viz_look(strategies, "plan/plan.toml", "2026-03-01", "2026-08-01")
    api = dur.DurabilityApi(lambda: strategies, lambda: runs / "none.json", lambda: None)
    body = json.loads(asyncio.run(api._split(None)).body)
    assert body["split"]["validation"] == {"from": "2026-01-01", "to": "2026-06-30"}
    assert body["split"]["holdout"] == {"from": "2026-07-01"}
    assert body["looks"] == {"plan": {"validation": 1, "holdout": 1}}


def test_the_trades_behind_an_overview_number(roots, tmp_path):
    tool = roots[0] / "tools" / "durability.py"
    tool.write_text(TOOL + "\ndef trade_r(t, risk_usd=None):\n    return t['r_pnl']\n")
    # equity: 2, 1, 0, 3 (a high), 2.5, 2.6, 0.6, 0.6
    rs = [2, -1, -1, 3, -0.5, 0.1, -2, 0]
    days = ["2024-01-01", "2024-01-02", "2024-06-01", "2024-06-02", "2025-01-01", "2025-01-02", "2025-01-03", "2026-02-01"]
    side = tmp_path / "side.json"
    side.write_text(json.dumps({"trades": [
        {"asset": "A", "opportunity_id": str(i), "r_pnl": r, "opened_at": d + "T10:00:00", "closed_at": d + "T11:00:00"}
        for i, (r, d) in enumerate(zip(rs, days))][::-1]}))

    def ids(only, parts=""):
        return sorted(int(t.split("|")[1]) for t in dur.behind(roots[0], side, only, parts)["trades"])
    assert ids("2024") == [0, 1, 2, 3] and ids("2026") == [7]
    assert ids("drawdown") == [4, 5, 6]
    assert ids("streak") == [1, 2]
    assert ids("underwater") == [4, 5, 6, 7]  # 609 days, against 152 for the first dip
    assert ids("underwater", "design") == [4, 5, 6]
    assert ids("top5") == [0, 3, 4, 5, 7]
    assert dur.behind(roots[0], side, "nope", "") is None
