"""TraceStore over the hand-built fixture in tests/fixtures/trace/."""
from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from viz import trace_store as ts

FIXTURE = Path(__file__).parent / "fixtures" / "trace"
ASSET = "xyz:SP500"


def _t(s: str) -> int:
    return int(datetime.fromisoformat(s).replace(tzinfo=UTC).timestamp())


@pytest.fixture
def trace_dir(tmp_path) -> Path:
    """A copy of the fixture: the store writes its .idx.json next to the trace."""
    d = tmp_path / "backtest_trades.trace"
    shutil.copytree(FIXTURE, d)
    return d


@pytest.fixture
def store(trace_dir) -> ts.TraceStore:
    return ts.TraceStore(trace_dir, trace_dir / "backtest_trades.json")


def test_index_marks_snaps_and_runs(store, trace_dir):
    idx = store.index(ASSET)
    lines = (trace_dir / "xyz_SP500.trace.jsonl").read_bytes().splitlines(keepends=True)
    assert idx["records"] == len(lines)
    # Two snapshot groups: the first traced bar and the next UTC midnight.
    assert [b for b, _ in idx["snaps"]] == [_t("2026-07-14T00:00:00"), _t("2026-07-15T00:00:00")]
    # Every offset points at the start of a record whose b matches.
    with (trace_dir / "xyz_SP500.trace.jsonl").open("rb") as f:
        for b, off in idx["snaps"]:
            f.seek(off)
            rec = json.loads(f.readline())
            assert rec["b"] == b and rec["k"] == "snap.levels"
        for mb, off in idx["marks"]:
            f.seek(off)
            rec = json.loads(f.readline())
            assert mb == rec["b"] - rec["b"] % ts.MARK_SECONDS
    assert [m[0] for m in idx["marks"]] == sorted(m[0] for m in idx["marks"])
    run = idx["runs"]["Ov2_xyz:SP500_7"]
    assert run["fb"] == _t("2026-07-14T13:33:00") and run["lb"] == _t("2026-07-14T14:10:00")
    assert "adm.gate" in run["kinds"] and "take" in run["nodes"] and run["p"] == "D7"
    assert idx["dev_sweep"]["D7"] == f"S0.42.1m.{_t('2026-07-14T13:30:00')}"
    # Cached on disk, keyed by size + mtime, and reused.
    cache = trace_dir / "xyz_SP500.trace.jsonl.idx.json"
    assert cache.exists()
    doc = json.loads(cache.read_text())
    assert doc["size"] == (trace_dir / "xyz_SP500.trace.jsonl").stat().st_size
    fresh = ts.TraceStore(trace_dir, trace_dir / "backtest_trades.json")
    assert fresh.index(ASSET)["runs"] == idx["runs"]


def test_index_rebuilds_when_file_changes(store, trace_dir):
    store.index(ASSET)
    p = trace_dir / "xyz_SP500.trace.jsonl"
    extra = {"k": "lv.birth", "n": "swing", "b": _t("2026-07-15T00:09:00"), "t": _t("2026-07-15T00:09:00"),
             "tf": "1m", "ph": "bar", "q": 59, "run": "L0.61", "o": "new", "v": {"lid": 61}}
    with p.open("a") as f:
        f.write(json.dumps(extra) + "\n")
    assert "L0.61" in store.index(ASSET)["runs"]


def test_window_starts_at_latest_snapshot_at_or_before_from(store):
    w = store.window(ASSET, _t("2026-07-14T13:31:00"), _t("2026-07-14T13:34:00"))
    assert w["snapshot"]["b"] == _t("2026-07-14T00:00:00")
    assert len(w["snapshot"]["levels"]) == 3 and w["snapshot"]["dev"] == []
    assert w["snapshot"]["script"]["next_dev_id"] == 7
    ks = [r["k"] for r in w["records"]]
    assert "snap.levels" not in ks
    assert ks[0] == "lv.birth"               # everything after the snapshot, to fold forward
    assert max(r["b"] for r in w["records"]) <= _t("2026-07-14T13:34:00")
    assert "book.entry_filled" in ks         # 13:34 is included
    assert "book.closed" not in ks           # 14:10 is past `to`

    w2 = store.window(ASSET, _t("2026-07-15T00:00:00"), _t("2026-07-15T06:00:00"))
    assert w2["snapshot"]["b"] == _t("2026-07-15T00:00:00")
    assert [r["k"] for r in w2["records"]] == ["lv.birth"]


def test_window_span_cap(store):
    with pytest.raises(ts.TraceError) as e:
        store.window(ASSET, _t("2026-07-14T00:00:00"), _t("2026-07-16T00:00:01"))
    assert e.value.status == 400
    store.window(ASSET, _t("2026-07-14T00:00:00"), _t("2026-07-16T00:00:00"))  # exactly 2 days is fine


def test_stale_sidecar_is_reported(store, trace_dir):
    assert store.status()["available"] is True
    assert store.status()["stale"] is False
    side = trace_dir / "backtest_trades.json"
    side.write_text(side.read_text().replace("-1.19", "-1.2", 1))
    st = store.status()
    assert st["stale"] is True and st["available"] is True
    with pytest.raises(ts.TraceError) as e:
        store.window(ASSET, _t("2026-07-14T13:00:00"), _t("2026-07-14T14:00:00"))
    assert e.value.status == 409


def test_missing_trace_is_unavailable(tmp_path):
    st = ts.TraceStore(tmp_path / "nope", tmp_path / "x.json").status()
    assert st["available"] is False


def test_run_chain_opportunity_to_level(store):
    r = store.run(ASSET, "Ov2_xyz:SP500_7")
    assert all(rec["run"] == "Ov2_xyz:SP500_7" for rec in r["records"])
    gates = [rec["n"] for rec in r["records"] if rec["k"] == "adm.gate"]
    assert gates[0] == "minq" and gates[-1] == "take"
    s1 = _t("2026-07-14T13:30:00")
    assert [c["run"] for c in r["chain"]] == ["D7", f"S0.42.1m.{s1}", "L0.42"]
    assert all(c["present"] for c in r["chain"])
    assert [c["run"] for c in r["children"]] == ["Wv2_xyz:SP500_7"]

    skipped = store.run(ASSET, "Ov2_xyz:SP500_8")
    last = [rec for rec in skipped["records"] if rec["k"] == "adm.gate"][-1]
    assert last["n"] == "g_stop" and last["o"] == "skip" and last["v"]["reason"] == "stop_too_wide"
    assert [c["run"] for c in skipped["chain"]][:2] == ["D8", f"S0.5.1m.{_t('2026-07-14T15:00:00')}"]

    with pytest.raises(ts.TraceError) as e:
        store.run(ASSET, "Onope")
    assert e.value.status == 404


def test_bar_lists_runs(store):
    b = store.bar(ASSET, _t("2026-07-14T13:31:00"))
    runs = {r["run"]: r for r in b["runs"]}
    s1 = f"S0.42.1m.{_t('2026-07-14T13:30:00')}"
    assert set(runs) == {s1, "D7"}
    assert runs[s1]["p"] == "L0.42"
    assert runs["D7"]["p"] == s1 and runs["D7"]["kinds"] == ["dev.new"]
    assert all(r["b"] == _t("2026-07-14T13:31:00") for r in b["records"])


def test_unknown_asset(store):
    with pytest.raises(ts.TraceError) as e:
        store.window("xyz:CL", 0, 60)
    assert e.value.status == 404


def test_parse_time():
    assert ts.parse_time("1783987200", "b") == 1783987200
    assert ts.parse_time("2026-07-14", "from") == _t("2026-07-14T00:00:00")
    assert ts.parse_time("2026-07-14T13:30:00Z", "from") == _t("2026-07-14T13:30:00")
    with pytest.raises(ts.TraceError):
        ts.parse_time("yesterday", "from")


def test_restamp_manifest(trace_dir):
    side = trace_dir / "backtest_trades.json"
    engine_sha = json.loads((trace_dir / "manifest.json").read_text())["sidecar_sha256"]
    side.write_text(side.read_text().replace("}\n", ', "data_freshness": {}}\n', 1)[:-1] + "\n")
    store = ts.TraceStore(trace_dir, side)
    assert store.status()["stale"] is True
    assert ts.restamp_manifest(trace_dir, "not-the-engine-sha", side) is False
    assert ts.restamp_manifest(trace_dir, engine_sha, side) is True
    assert store.status()["stale"] is False
