"""Per-trade decision replay (trade_replay.py): URL building, the identity
check, decision location, the cache, and POST /api/trade-replay end to end
against a stub engine that writes tests/fixtures/trace/."""
from __future__ import annotations

import asyncio
import json
import shutil
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from viz import server as srv
from viz import trade_replay as tr
from viz.trace_store import TraceStore, derived_parent

FIXTURE = Path(__file__).parent / "fixtures" / "trace"
ASSET = "xyz:SP500"
TRADE = "v2_xyz:SP500_7"


# One loop for the module: an aiohttp app stays bound to the first it served on.
_LOOP = asyncio.new_event_loop()


def _run(coro):
    return _LOOP.run_until_complete(coro)


# ── pure helpers ───────────────────────────────────────────────────────────

def test_replay_url_matches_frame_query_order_and_keeps_colons():
    assert tr.replay_url("0123456789", "xyz:CL", 1793365740, "Wv2_xyz:CL_16988", 3) == \
        "/replay?trace=0123456789&asset=xyz:CL&b=1793365740&run=Wv2_xyz:CL_16988&n=3"
    # No run: no n either (a frame names n only inside a run).
    assert tr.replay_url("0123456789", "xyz:CL", 60, None, 3) == \
        "/replay?trace=0123456789&asset=xyz:CL&b=60"
    # The chart timeframe follows n; the 1m default is left out, as in frameQuery.
    assert tr.replay_url("0123456789", "xyz:CL", 60, "Oplan_xyz:CL_1", 0, 300) == \
        "/replay?trace=0123456789&asset=xyz:CL&b=60&run=Oplan_xyz:CL_1&n=0&tf=300"
    assert tr.replay_url("0123456789", "xyz:CL", 60, "Oplan_xyz:CL_1", 0, 60).endswith("&n=0")
    # A decision link opens focused on the trade's play, after tf as in frameQuery.
    assert tr.replay_url("0123456789", "xyz:CL", 60, "Oplan_xyz:CL_1", 0, 300, "Oplan_xyz:CL_1") == \
        "/replay?trace=0123456789&asset=xyz:CL&b=60&run=Oplan_xyz:CL_1&n=0&tf=300&play=Oplan_xyz:CL_1"


def test_play_of_a_reentry_is_the_trade_it_re_enters():
    assert tr.play_of("v2_xyz:CL_16988") == "Ov2_xyz:CL_16988"
    assert tr.play_of("v2_xyz:CL_16988_rc") == "Ov2_xyz:CL_16988"


def _trade(**kw):
    t = {"asset": ASSET, "opportunity_id": TRADE, "opened_at": "2026-07-14T13:33:00",
         "filled_at": "2026-07-14T13:34:00", "closed_at": "2026-07-14T14:10:00",
         "entry": 6254.0, "fill": 6254.0, "stop": 6249.25, "tp": 6266.25,
         "r_pnl": -1.19, "result": "loss", "direction": "bull"}
    t.update(kw)
    return t


def test_compare_trades_identical():
    out = tr.compare_trades(_trade(), _trade())
    assert out["ok"] and not out["differs"]
    assert [f["field"] for f in out["fields"]][:4] == ["opened_at", "entry", "stop", "tp"]


def test_compare_trades_names_every_differing_field():
    out = tr.compare_trades(_trade(), _trade(fill=6254.25, r_pnl=-1.25))
    assert not out["ok"]
    assert out["differs"] == ["fill", "r_pnl"]
    assert "fill" in out["reason"] and "r_pnl" in out["reason"]


def test_compare_trades_tolerates_only_round_trip_noise():
    assert tr.compare_trades(_trade(), _trade(r_pnl=-1.19 * (1 + 1e-14)))["ok"]
    assert not tr.compare_trades(_trade(), _trade(r_pnl=-1.1901))["ok"]


def test_compare_trades_missing_trade_and_extra_field():
    assert tr.compare_trades(_trade(), None)["missing"]
    out = tr.compare_trades(_trade(), _trade(extra=1))
    assert not out["ok"] and out["differs"] == ["extra"]


def test_compare_asset_trades_counts_within_segment_days():
    a = [_trade(), _trade(opportunity_id="b", opened_at="2026-07-20T00:00:00"),
         _trade(asset="xyz:CL", opportunity_id="c")]
    b = [_trade(), _trade(opportunity_id="b", opened_at="2026-07-20T00:00:00", fill=1.0)]
    whole = tr.compare_asset_trades(a, b, ASSET)
    assert whole == {"clicked": 2, "traced": 2, "identical": 1, "all_identical": False}
    seg = tr.compare_asset_trades(a, b, ASSET, "2026-07-01", "2026-07-15")
    assert seg["all_identical"] and seg["clicked"] == 1


def test_segment_for():
    segs = [("2025-01-01", "2025-12-31"), ("2026-01-01", "2026-06-30")]
    assert tr.segment_for(segs, "2026-03-01") == 1
    assert tr.segment_for(segs, "2025-01-01") == 0
    assert tr.segment_for(segs, "2026-07-01") is None


def test_locate_decision_opportunity_lands_on_admit_verdict(tmp_path):
    d = tmp_path / "t"
    shutil.copytree(FIXTURE, d)
    store = TraceStore(d, d / "backtest_trades.json")
    f = tr.locate_decision(lambda run: _records(store, run), TRADE)
    assert f["run"] == "O" + TRADE and f["kind"] == "adm.result"
    recs = [r for r in store.run(ASSET, f["run"])["records"]
            if r["b"] == f["b"] and r["k"] not in tr.QUIET_KINDS]
    assert recs[f["n"]]["k"] == "adm.result"
    assert f["tf"] == 60      # the opp.min record's model timeframe


def test_locate_decision_names_the_setup_timeframe():
    # A script strategy's admit verdict is stamped with the setup's bar.
    own = {"Oplan_xyz:XYZ100_5": [{"k": "adm.result", "b": 600, "tf": "5m"},
                               {"k": "book.entry_placed", "b": 600, "tf": "1m"}]}
    assert tr.locate_decision(own.get, "plan_xyz:XYZ100_5")["tf"] == 300
    # An opportunity admits on 1m bars; opp.min carries the model's timeframe.
    v2 = {"Ov2_xyz:CL_4": [{"k": "opp.min", "b": 60, "tf": "1m", "v": {"tf": "15m"}},
                           {"k": "adm.result", "b": 60, "tf": "1m"}]}
    assert tr.locate_decision(v2.get, "v2_xyz:CL_4")["tf"] == 900
    # A reclaim re-entry opens on the timeframe of the trade it re-enters.
    rc = {"Wv2_xyz:CL_4": [{"k": "rc.fire", "b": 120, "tf": "1m", "v": {"id": "v2_xyz:CL_4_rc"}}], **v2}
    assert tr.locate_decision(rc.get, "v2_xyz:CL_4_rc")["tf"] == 900


def test_locate_decision_reclaim_reentry_lands_on_the_watch_fire():
    recs = {
        "Wv2_xyz:CL_9": [
            {"k": "rc.arm", "b": 100, "run": "Wv2_xyz:CL_9"},
            {"k": "rc.step", "b": 160, "run": "Wv2_xyz:CL_9"},
            {"k": "snap.levels", "b": 220, "run": "Wv2_xyz:CL_9"},
            {"k": "rc.step", "b": 220, "run": "Wv2_xyz:CL_9"},
            {"k": "rc.fire", "b": 220, "run": "Wv2_xyz:CL_9", "v": {"id": "v2_xyz:CL_9_rc"}},
        ],
        "Ov2_xyz:CL_9_rc": [{"k": "book.entry_filled", "b": 280}],
    }
    f = tr.locate_decision(recs.get, "v2_xyz:CL_9_rc")
    assert f == {"run": "Wv2_xyz:CL_9", "b": 220, "n": 1, "kind": "rc.fire", "tf": None}


def test_locate_decision_without_runs_is_404():
    with pytest.raises(tr.TraceError) as e:
        tr.locate_decision(lambda run: None, "nope")
    assert e.value.status == 404


def test_reclaim_reentry_book_run_chains_to_its_watch():
    assert derived_parent("Ov2_xyz:CL_9_rc", {"p": None}, {}) == "Wv2_xyz:CL_9"
    assert derived_parent("Wv2_xyz:CL_9", None, {}) == "Ov2_xyz:CL_9"


def test_strategy_files_follow_engine_base_and_script(tmp_path):
    (tmp_path / "base").mkdir()
    (tmp_path / "base" / "engine.toml").write_text('base = "core.toml"\n')
    (tmp_path / "base" / "core.toml").write_text("x = 1\n")
    (tmp_path / "s").mkdir()
    (tmp_path / "s" / "p.toml").write_text('engine = "../base/engine.toml"\n[strategy]\nscript = "p.rhai"\n')
    (tmp_path / "s" / "p.rhai").write_text("fn x() {}\n")
    names = sorted(p.name for p in tr.strategy_files(tmp_path / "s" / "p.toml"))
    assert names == ["core.toml", "engine.toml", "p.rhai", "p.toml"]


def _records(store, run):
    try:
        return store.run(ASSET, run)["records"]
    except tr.TraceError:
        return None


# ── POST /api/trade-replay against a stub engine ─────────────────────────────

def _stub_engine(root: Path) -> None:
    """backtest.sh: records its argv + trace env, writes the fixture sidecar
    (with fill nudged when MISMATCH is set) and, for the traced asset, the
    fixture trace and a manifest naming the sidecar's sha256."""
    sh = root / "scripts" / "backtest.sh"
    sh.parent.mkdir(parents=True, exist_ok=True)
    sh.write_text(f"""#!/usr/bin/env bash
echo "$@" >> "{root}/data/_argv.txt"
printf '%s\\n' "$BT_TRACE_ASSET" "$BT_TRACE_TO" "$BT_TRACE_MAX_MB" "$BT_TRACE_DETAIL" > "{root}/data/_env.txt"
if [[ -f "{root}/MISMATCH" ]]; then
  sed 's/"fill": 6254.0/"fill": 6254.5/' "{FIXTURE}/backtest_trades.json" > "$BT_BACKTEST_JSON"
else
  cp "{FIXTURE}/backtest_trades.json" "$BT_BACKTEST_JSON"
fi
mkdir -p "$BT_TRACE_DIR"
cp "{FIXTURE}/xyz_SP500.trace.jsonl" "$BT_TRACE_DIR/"
sha=$(sha256sum "$BT_BACKTEST_JSON" | cut -d' ' -f1)
cat > "$BT_TRACE_DIR/manifest.json" <<EOF
{{"schema":1,"sidecar_sha256":"$sha","trace_from":"2026-07-14T00:00:00","trace_to":"${{BT_TRACE_TO}}T23:59:59",
 "assets":{{"$BT_TRACE_ASSET":{{"file":"xyz_SP500.trace.jsonl","records":59,"bytes":17286,"truncated_at":null}}}},
 "snap_level_fields":["lid","price","side","source","ltf","lts","touch","sig","decay","last_touch","developing"],
 "snap_dev_fields":["lid","tf","start_ts","extreme","extreme_ts","count"]}}
EOF
""")
    sh.chmod(0o755)


@pytest.fixture
def root(tmp_path, monkeypatch):
    for sub in ("config/strategy", "config/fill", "config/datasets"):
        (tmp_path / sub).mkdir(parents=True, exist_ok=True)
    (tmp_path / "config/strategy/live.toml").write_text('assets = ["xyz:SP500"]\n[strategy]\nmin_score = 5.0\n')
    (tmp_path / "config/fill/market_hybrid_a.toml").write_text("[fill]\n")
    (tmp_path / "config/datasets/live.toml").write_text("# Dataset: live\n")
    _stub_engine(tmp_path)
    data = tmp_path / "data"
    data.mkdir()
    # The loaded backtest: the fixture's sidecar, stamped by the viz after
    # the engine (so its bytes differ from the engine's), plus its meta.
    doc = json.loads((FIXTURE / "backtest_trades.json").read_text())
    doc["data_freshness"] = {"ok": True}
    (data / "backtest_trades.json").write_text(json.dumps(doc))
    meta = {"strategy": "live.toml", "fill": "market_hybrid_a.toml", "dataset": "live.toml",
            "from": "2026-07-14", "to": "2026-07-15", "warmup_days": 0}
    (data / "backtest_trades.meta.json").write_text(json.dumps(meta))
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("TRACE_DIR", raising=False)
    monkeypatch.setattr(srv, "STRATEGY_DIR", tmp_path / "config" / "strategy")
    monkeypatch.setattr(srv, "FILL_DIR", tmp_path / "config" / "fill")
    monkeypatch.setattr(srv, "DATASET_DIR", tmp_path / "config" / "datasets")
    monkeypatch.setattr(srv, "DATA_DIR", data)
    monkeypatch.setattr(srv, "REPO_ROOT", tmp_path)
    return tmp_path


def _mk(root: Path) -> srv.VizServer:
    return srv.VizServer(
                              backtest_path=root / "data" / "backtest_trades.json")


async def _open(s, trade, polls=100):
    client = TestClient(TestServer(s._app))
    await client.start_server()
    try:
        resp = await client.post("/api/trade-replay", json={"trade": trade})
        job = await resp.json()
        if resp.status != 200:
            return resp.status, job, None
        for _ in range(polls):
            if job["state"] in ("ready", "mismatch", "error"):
                break
            await asyncio.sleep(0.05)
            job = await (await client.get(f"/api/trade-replay/status?job={job['id']}")).json()
        man = None
        if job.get("result"):
            tid = job["result"]["trace_id"]
            man = await (await client.get(f"/api/trace/manifest?trace={tid}&asset={ASSET}")).json()
            run = job["result"]["frame"]["run"]
            r = await client.get(f"/api/trace/run?trace={tid}&asset={ASSET}&run={run}")
            assert r.status == 200
            man["_run"] = await r.json()
        return 200, job, man
    finally:
        await client.close()


def test_trade_replay_reruns_traces_one_asset_and_verifies(root):
    s = _mk(root)
    st, job, man = _run(_open(s, TRADE))
    assert st == 200 and job["state"] == "ready", job
    res = job["result"]
    assert res["identity"]["ok"] and res["identity"]["asset_trades"]["all_identical"]
    assert res["cached"] is False
    # The exact run: the meta's window, no --warmup-days at 0, and the trace
    # env naming the asset, the close day and a raised budget.
    assert (root / "data" / "_argv.txt").read_text().split() == ["--from", "2026-07-14", "--to", "2026-07-15"]
    env = (root / "data" / "_env.txt").read_text().split("\n")
    assert env[:4] == [ASSET, "2026-07-14", str(tr.TRACE_MAX_MB), "basic"]
    # Stable frame link at the admit verdict of the opportunity.
    f = res["frame"]
    assert f["run"] == "O" + TRADE and f["kind"] == "adm.result"
    assert res["url"] == tr.replay_url(res["trace_id"], ASSET, f["b"], f["run"], f["n"], f["tf"], "O" + TRADE)
    assert res["url"].endswith("&play=O" + TRADE.replace("%3A", ":"))
    # The cached trace is served by id, with its identity check on the manifest.
    assert man["available"] and not man["stale"] and man["per_trade"]
    assert man["checks"][TRADE]["ok"] is True and man["checks"][TRADE]["run"] == f["run"]
    assert man["_run"]["run"] == f["run"]
    # The loaded backtest's own (default) trace is untouched by any of this.
    assert not (root / "data" / "backtest_trades.trace").exists()


def test_second_open_is_a_cache_hit_and_rechecks_identity(root):
    s = _mk(root)
    _run(_open(s, TRADE))
    (root / "data" / "_argv.txt").unlink()
    st, job, _ = _run(_open(s, TRADE))
    assert job["state"] == "ready" and job["result"]["cached"] is True
    assert not (root / "data" / "_argv.txt").exists()   # no re-run
    # The loaded sidecar changes under the same uid: the cache answers, the
    # identity check catches it.
    doc = json.loads((root / "data" / "backtest_trades.json").read_text())
    doc["trades"][0]["stop"] = 6249.0
    (root / "data" / "backtest_trades.json").write_text(json.dumps(doc))
    st, job, _ = _run(_open(s, TRADE))
    assert job["state"] == "mismatch" and job["result"]["identity"]["differs"] == ["stop"]


def test_mismatch_is_reported_not_hidden(root):
    (root / "MISMATCH").write_text("1")
    s = _mk(root)
    st, job, man = _run(_open(s, TRADE))
    assert job["state"] == "mismatch"
    ident = job["result"]["identity"]
    assert not ident["ok"] and ident["differs"] == ["fill"]
    assert man["checks"][TRADE]["ok"] is False


def test_unknown_trade_and_missing_meta(root):
    s = _mk(root)
    st, body, _ = _run(_open(s, "v2_xyz:SP500_999"))
    assert st == 404 and "not in the loaded backtest" in body["error"]
    (root / "data" / "backtest_trades.meta.json").unlink()
    st, body, _ = _run(_open(s, TRADE))
    assert st == 409 and "meta" in body["error"]


def test_unknown_trace_id_is_reported_missing(root):
    s = _mk(root)

    async def go():
        client = TestClient(TestServer(s._app))
        await client.start_server()
        try:
            m = await (await client.get("/api/trace/manifest?trace=abcdef0123")).json()
            r = await client.get(f"/api/trace/run?trace=abcdef0123&asset={ASSET}&run=x")
            return m, r.status
        finally:
            await client.close()
    m, status = _run(go())
    assert m["available"] is False and m["missing"] and "not on this server" in m["reason"]
    assert status == 404


def test_cache_install_merges_a_second_asset(tmp_path):
    cache = tr.TraceCache(tmp_path / "c")
    side = tmp_path / "side.json"
    side.write_text('{"trades":[]}')
    sha = tr.file_sha256(side)

    def mk(asset, name):
        d = tmp_path / f"t-{name}"
        d.mkdir()
        (d / name).write_text('{"k":"x","b":1}\n')
        (d / "manifest.json").write_text(json.dumps({
            "sidecar_sha256": sha, "trace_to": "2026-07-15T23:59:59",
            "assets": {asset: {"file": name, "bytes": 1}}}))
        return d
    a = cache.install(mk("xyz:CL", "xyz_CL.trace.jsonl"), side, {"uid": "u"}, "xyz:CL")
    b = cache.install(mk("xyz:SILVER", "xyz_SILVER.trace.jsonl"), side, {"uid": "u"}, "xyz:SILVER")
    assert a == b == sha[:10]
    m = json.loads((tmp_path / "c" / a / "manifest.json").read_text())
    assert sorted(m["assets"]) == ["xyz:CL", "xyz:SILVER"]
    assert (tmp_path / "c" / a / "xyz_SILVER.trace.jsonl").is_file()
    assert cache.dir_for(a) and cache.dir_for("../etc") is None


def test_meta_naming_the_dataset_preset_by_stem_is_accepted(root):
    # Runs labelled before the label carried source stems name the preset ("live").
    meta = json.loads((root / "data" / "backtest_trades.meta.json").read_text())
    meta["dataset"] = "live"
    (root / "data" / "backtest_trades.meta.json").write_text(json.dumps(meta))
    st, job, _ = _run(_open(_mk(root), TRADE))
    assert st == 200 and job["state"] == "ready", job
