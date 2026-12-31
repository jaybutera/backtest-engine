"""Tests for the non-blocking backtest run + progress-status flow.

The viz "Run backtest" endpoint launches scripts/backtest.sh in the background
and the UI polls /api/backtest/status for a time-based progress bar. These tests
stub backtest.sh with a tiny script so we exercise the async lifecycle (start →
running/progress → finished/error) without invoking the real Rust engine.

Follows the repo's sync-test convention (see test_web_save.py): drive coroutines
with run_until_complete rather than pytest-asyncio (not installed).
"""
from __future__ import annotations

import asyncio
import json
from datetime import UTC
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from viz import server as srv


def _run(coro):
    return asyncio.run(coro)


def _write_presets(root: Path) -> None:
    """Minimal strategy/fill/dataset presets so the endpoint's validation passes."""
    sdir = root / "config" / "strategy"
    fdir = root / "config" / "fill"
    ddir = root / "config" / "datasets"
    sdir.mkdir(parents=True)
    fdir.mkdir(parents=True)
    ddir.mkdir(parents=True)
    (sdir / "live.toml").write_text(
        "# Strategy: LIVE — the deployed algorithm.\n"
        "# Second comment line that should NOT appear (cap block ends at blank).\n"
        "\n"
        "# trailing note (after blank, must be excluded)\n"
        'engine = "../engine.toml"\n'
        'assets = ["xyz:SP500"]\n'
        "[strategy]\nmin_score = 5.0\n"
    )
    (sdir / "oppose.toml").write_text(
        "# Strategy: oppose-only HTF-bias gate.\n"
        'base = "live.toml"\n'
        "[strategy]\noppose_only = true\n"
    )
    # Two fill lenses so listing/description/validation are exercised.
    (fdir / "market_hybrid.toml").write_text(
        "# Fill lens: HYBRID entry-fill — live-faithful default.\n"
        "[fill]\nallow_signal_bar_fill = false\n"
    )
    (fdir / "market_hybrid_a.toml").write_text(
        "# Fill lens: HYBRID 0.3R chase — the deployed lens.\n"
        "[fill]\nallow_signal_bar_fill = false\nchase_r = 0.3\n"
    )
    (fdir / "legacy_phantom.toml").write_text(
        "# Fill lens: legacy phantom-fill anchor (inflated edge).\n"
        "[fill]\nallow_signal_bar_fill = true\n"
    )
    (ddir / "live.toml").write_text("# Dataset: LIVE — the plain 1m files.\n")


def _stub_backtest(root: Path, *, sleep: float, rc: int, write_json: bool) -> None:
    """Install a fake scripts/backtest.sh that sleeps then exits with `rc`.

    When write_json, it writes the sidecar JSON the server reads on success.
    """
    scripts = root / "scripts"
    scripts.mkdir(parents=True, exist_ok=True)
    sh = scripts / "backtest.sh"
    body = ["#!/usr/bin/env bash", f"sleep {sleep}"]
    # Record the BT_FILL/BT_STRATEGY env the server set, so a test can assert
    # the fill lens was threaded through to the (real) backtest invocation.
    body.append(
        'printf "%s\\n%s\\n%s\\n%s\\n" "${BT_FILL:-}" "${BT_STRATEGY:-}" "${BT_DATA_DIRS-<unset>}" '
        '"${BT_ASSETS-<unset>}" '
        f'> "{root}/data/_last_env.txt"'
    )
    # Record the argv the server invoked us with (one arg per line), so tests
    # can assert pass-through flags (e.g. --warmup-days) reach the command.
    body.append(f'printf "%s\\n" "$@" > "{root}/data/_last_argv.txt"')
    if write_json:
        body.append('printf \'{"trades":[]}\' > "$BT_BACKTEST_JSON"')
    body.append(f"exit {rc}")
    sh.write_text("\n".join(body) + "\n")
    sh.chmod(0o755)


@pytest.fixture
def viz_root(tmp_path, monkeypatch):
    """A temp repo root with presets + a stubbed backtest.sh; cwd switched in.

    Patches module path constants to point under tmp_path and stubs _sync_data
    (no rsync in tests). Returns the root.
    """
    _write_presets(tmp_path)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(srv, "STRATEGY_DIR", tmp_path / "config" / "strategy")
    monkeypatch.setattr(srv, "FILL_DIR", tmp_path / "config" / "fill")
    monkeypatch.setattr(srv, "DATASET_DIR", tmp_path / "config" / "datasets")
    monkeypatch.setattr(srv, "DATA_DIR", tmp_path / "data")
    (tmp_path / "data").mkdir()

    async def _no_sync(self):
        return None
    monkeypatch.setattr(srv.VizServer, "_sync_data", _no_sync)
    return tmp_path


def _mk_server(root: Path) -> srv.VizServer:
    return srv.VizServer(
        backtest_path=root / "data" / "backtest_trades.json",
    )


async def _client(server_obj) -> TestClient:
    client = TestClient(TestServer(server_obj._app))
    await client.start_server()
    return client


def test_run_returns_immediately_and_reports_progress(viz_root):
    _stub_backtest(viz_root, sleep=0.6, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            # The POST must return BEFORE the (0.6s) backtest finishes.
            resp = await client.post("/api/backtest/run", json={
                "from": "2026-06-01", "to": "2026-06-26",
                "strategy": "live.toml", "dataset": "live.toml",
            })
            assert resp.status == 200
            body = await resp.json()
            assert body["started"] is True
            assert body["eta_seconds"] > 0

            # While running, status reports progress in [0,1).
            st = await (await client.get("/api/backtest/status")).json()
            assert st["running"] is True
            assert 0.0 <= st["progress"] < 1.0
            assert "elapsed_seconds" in st

            # A second run is rejected while one is in flight.
            dup = await client.post("/api/backtest/run", json={"strategy": "live.toml"})
            assert dup.status == 409

            # Wait for completion → not-running, progress 1.0, no error.
            for _ in range(40):
                st = await (await client.get("/api/backtest/status")).json()
                if not st["running"]:
                    break
                await asyncio.sleep(0.1)
            assert st["running"] is False
            assert st["progress"] == 1.0
            assert st.get("error") is None
            assert st["exists"] is True
        finally:
            await client.close()

    _run(scenario())


def test_failed_backtest_surfaces_error(viz_root):
    _stub_backtest(viz_root, sleep=0.2, rc=3, write_json=False)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "live.toml", "dataset": "live.toml",
            })
            assert resp.status == 200
            for _ in range(40):
                st = await (await client.get("/api/backtest/status")).json()
                if not st["running"]:
                    break
                await asyncio.sleep(0.1)
            assert st["running"] is False
            assert st["error"] is not None
            assert "rc=3" in st["error"]
        finally:
            await client.close()

    _run(scenario())


def test_estimate_run_candles_counts_source_files(viz_root):
    """Donor-style sources redirect assets to donor stems; rows are summed."""
    import polars as pl

    data = viz_root / "data"
    pl.DataFrame({"ts": [1, 2, 3], "open": [1.0, 1.0, 1.0]}).write_parquet(
        data / "xyz:SP500_1m.parquet"
    )
    pl.DataFrame({"ts": list(range(10))}).write_parquet(data / "E_SandP-500_1m.parquet")
    # Live dataset (no sources) → counts the asset's own file (3 rows).
    assert srv._estimate_run_candles("live.toml", "live.toml") == 3
    # Donor dataset redirecting SP500 to the 10-row donor stem.
    (viz_root / "config" / "datasets" / "donor.toml").write_text(
        '[[source]]\nasset = "xyz:SP500"\nfiles = ["E_SandP-500"]\nscale = 1.0\noffset = 0.0\n'
    )
    assert srv._estimate_run_candles("live.toml", "donor.toml") == 10


def test_sources_lists_fills_with_descriptions(viz_root):
    """/api/sources returns fill lenses (name+desc) alongside strategies+datasets."""
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            r = await (await client.get("/api/sources")).json()
            # Fills present with the two we wrote, each carrying a leading-comment desc.
            fills = {p["name"]: p["desc"] for p in r["fills"]}
            assert "market_hybrid.toml" in fills
            assert "legacy_phantom.toml" in fills
            assert "live-faithful" in fills["market_hybrid.toml"]
            assert r["default_fill"] == "market_hybrid_a.toml"
            # Strategies/datasets are now [{name, desc}] too.
            strat = {p["name"]: p["desc"] for p in r["strategies"]}
            assert "oppose.toml" in strat
            assert strat["live.toml"].startswith("Strategy: LIVE")
            # Leading-comment cap: only the first contiguous # block, blank ends it.
            assert "trailing note" not in strat["live.toml"]
            assert "should NOT appear" in strat["live.toml"]  # same block, no blank yet
            ds = {p["name"]: p["desc"] for p in r["datasets"]}
            assert ds["live.toml"].startswith("Dataset: LIVE")
        finally:
            await client.close()

    _run(scenario())


def test_run_rejects_unknown_fill(viz_root):
    """A fill filename not in config/fill/ (incl. traversal) is rejected 400."""
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            for bad in ["nope.toml", "../live.toml", "../../etc/passwd"]:
                resp = await client.post("/api/backtest/run", json={
                    "strategy": "live.toml", "dataset": "live.toml", "fill": bad,
                })
                assert resp.status == 400, bad
                body = await resp.json()
                assert "fill" in body["error"]
        finally:
            await client.close()

    _run(scenario())


async def _run_and_wait(client, payload):
    """POST a run, poll status to completion, return the terminal status json."""
    resp = await client.post("/api/backtest/run", json=payload)
    assert resp.status == 200, await resp.text()
    st = None
    for _ in range(60):
        st = await (await client.get("/api/backtest/status")).json()
        if not st["running"]:
            break
        await asyncio.sleep(0.1)
    return st


def test_fill_param_passed_through_to_subprocess(viz_root):
    """The chosen fill lens reaches backtest.sh as BT_FILL=config/fill/<name>."""
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "live.toml", "dataset": "live.toml",
                "fill": "legacy_phantom.toml",
            })
            assert st["running"] is False and st.get("error") is None
            env_txt = (viz_root / "data" / "_last_env.txt").read_text().splitlines()
            # BT_FILL points at the chosen lens inside FILL_DIR.
            assert env_txt[0].endswith("config/fill/legacy_phantom.toml"), env_txt
        finally:
            await client.close()

    _run(scenario())


def test_default_fill_when_param_absent(viz_root):
    """Omitting `fill` uses the default lens (market_hybrid_a.toml) as BT_FILL."""
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "live.toml", "dataset": "live.toml",
            })
            assert st["running"] is False and st.get("error") is None
            env_txt = (viz_root / "data" / "_last_env.txt").read_text().splitlines()
            assert env_txt[0].endswith("config/fill/market_hybrid_a.toml"), env_txt
        finally:
            await client.close()

    _run(scenario())


def test_pinned_fill_used_when_param_absent(viz_root):
    """No `fill` in the payload → the strategy's `[viz] fill` pin, not DEFAULT_FILL.

    The legs / rfam presets are graded with open_1m; running them
    under the global default misprices their stops . The preset declares its lens and the run
    records that the pin was the rung taken.
    """
    sdir = viz_root / "config" / "strategy"
    (sdir / "pinned_fill.toml").write_text(
        "# Strategy: preset graded under a specific lens.\n"
        'base = "live.toml"\n'
        '[viz]\nfill = "legacy_phantom.toml"\n'
        "[strategy]\nmin_score = 5.0\n"
    )
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "pinned_fill.toml", "dataset": "live.toml",
            })
            assert st["running"] is False and st.get("error") is None
            env_txt = (viz_root / "data" / "_last_env.txt").read_text().splitlines()
            assert env_txt[0].endswith("config/fill/legacy_phantom.toml"), env_txt
            assert st["fill"] == "legacy_phantom.toml"
            assert st["fill_from"] == "pin"
            assert st["meta"]["fill"] == "legacy_phantom.toml"
            assert st["meta"]["fill_from"] == "pin"
            assert st["meta"]["uid"].startswith("pinned_fill×legacy_phantom×")
        finally:
            await client.close()

    _run(scenario())


def test_explicit_fill_beats_pin(viz_root):
    """A `fill` named in the payload wins over the strategy's pin."""
    sdir = viz_root / "config" / "strategy"
    (sdir / "pinned_fill.toml").write_text(
        "# Strategy: preset graded under a specific lens.\n"
        'base = "live.toml"\n'
        '[viz]\nfill = "legacy_phantom"\n'   # bare stem: normalised like requires_dataset
        "[strategy]\nmin_score = 5.0\n"
    )
    assert srv._strategy_viz_fill("pinned_fill.toml") == "legacy_phantom.toml"
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "pinned_fill.toml", "dataset": "live.toml",
                "fill": "market_hybrid.toml",
            })
            assert st["running"] is False and st.get("error") is None
            env_txt = (viz_root / "data" / "_last_env.txt").read_text().splitlines()
            assert env_txt[0].endswith("config/fill/market_hybrid.toml"), env_txt
            assert st["fill_from"] == "request"
            assert st["meta"]["fill_from"] == "request"
        finally:
            await client.close()

    _run(scenario())


def test_unpinned_strategy_records_default_fill_rung(viz_root):
    """No payload fill and no pin → DEFAULT_FILL, recorded as the "default" rung."""
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)
    assert srv._strategy_viz_fill("live.toml") is None

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "live.toml", "dataset": "live.toml",
            })
            assert st["fill"] == "market_hybrid_a.toml"
            assert st["fill_from"] == "default"
            assert st["meta"]["fill_from"] == "default"
        finally:
            await client.close()

    _run(scenario())


def test_pin_naming_unknown_lens_is_refused(viz_root):
    """A pin that names no fill preset is a preset bug: refuse the run, don't
    silently grade under the global default."""
    sdir = viz_root / "config" / "strategy"
    (sdir / "badpin.toml").write_text(
        'base = "live.toml"\n[viz]\nfill = "no_such_lens.toml"\n'
    )
    _stub_backtest(viz_root, sleep=0.05, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "badpin.toml", "dataset": "live.toml",
            })
            assert resp.status == 400
            body = await resp.json()
            assert "no_such_lens.toml" in body["error"]
            assert "pinned by badpin.toml" in body["error"]
        finally:
            await client.close()

    _run(scenario())


def test_sources_exposes_fill_pin(viz_root):
    """/api/sources carries each strategy's pinned lens (null when unpinned) so
    the picker can select it before the user runs anything."""
    sdir = viz_root / "config" / "strategy"
    (sdir / "pinned_fill.toml").write_text(
        'base = "live.toml"\n[viz]\nfill = "legacy_phantom.toml"\n'
    )
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            r = await (await client.get("/api/sources")).json()
            by = {p["name"]: p for p in r["strategies"]}
            assert by["pinned_fill.toml"]["fill"] == "legacy_phantom.toml"
            assert by["live.toml"]["fill"] is None
            assert r["default_fill"] == "market_hybrid_a.toml"
        finally:
            await client.close()

    _run(scenario())


def test_strategy_viz_warmup_passed_to_subprocess(viz_root):
    """A preset's `[viz] warmup_days` reaches the command as --warmup-days.

    Warmup depth is part of the preset's published setup (warmup-start chaos:
    a few days of shift can flip a year ±73R), so the strategy declares it —
    e.g. the CME presets' 44-day campaign convention — and it must show in
    the recorded run state + meta.
    """
    sdir = viz_root / "config" / "strategy"
    (sdir / "warmed.toml").write_text(
        "# Strategy: CME-style preset with a declared viz warmup.\n"
        'base = "live.toml"\n'
        "[viz]\nwarmup_days = 44\n"
        "[strategy]\nmin_score = 5.0\n"
    )
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "warmed.toml", "dataset": "live.toml",
            })
            assert st["running"] is False and st.get("error") is None
            argv = (viz_root / "data" / "_last_argv.txt").read_text().splitlines()
            assert "--warmup-days" in argv, argv
            assert argv[argv.index("--warmup-days") + 1] == "44", argv
            # Recorded on the run state and the persisted meta sidecar.
            assert st["warmup_days"] == 44
            assert st["meta"]["warmup_days"] == 44
        finally:
            await client.close()

    _run(scenario())


def test_unannotated_strategy_keeps_full_history_warmup(viz_root):
    """No `[viz] warmup_days` → the flag is omitted (binary's full-history
    default, the pre-existing behavior), recorded as 0 — and a payload
    warmup_days is IGNORED: warmup is the strategy's to declare, not the
    caller's to pick."""
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "live.toml", "dataset": "live.toml",
                "warmup_days": 14,  # ignored
            })
            assert st["running"] is False and st.get("error") is None
            argv = (viz_root / "data" / "_last_argv.txt").read_text().splitlines()
            assert "--warmup-days" not in argv, argv
            assert st["warmup_days"] == 0
            assert st["meta"]["warmup_days"] == 0
        finally:
            await client.close()

    _run(scenario())


def test_run_metadata_labels_all_three_axes(viz_root):
    """After a run, the axes (strategy × fill × dataset) are recorded + exposed.

    Both the status endpoint (live run state) and the persisted meta sidecar
    (survives reload) must carry the fill lens, so results stay labeled.
    """
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "oppose.toml", "dataset": "live.toml",
                "fill": "legacy_phantom.toml",
            })
            assert st["strategy"] == "oppose.toml"
            assert st["fill"] == "legacy_phantom.toml"
            assert st["dataset"] == "live.toml"
            # Persisted meta sidecar written alongside the backtest json.
            meta = st["meta"]
            assert meta["strategy"] == "oppose.toml"
            assert meta["fill"] == "legacy_phantom.toml"
            assert meta["dataset"] == "live.toml"
            # The trades payload also surfaces the meta so the UI can label results.
            tr = await (await client.get("/api/trades?source=backtest")).json()
            assert tr["meta"]["fill"] == "legacy_phantom.toml"
        finally:
            await client.close()

    _run(scenario())


def _write_constrained_presets(root: Path) -> None:
    """Add the two constrained-strategy shapes plus a source-carrying dataset.

    * `pinned.toml` declares `[viz] requires_dataset` — an explicit statement
      that its numbers only mean anything on one dataset.
    * `selfcontained.toml` carries its own `[[source]]` tables, which the
      compose step would silently drop in favour of a dataset's.
    """
    sdir = root / "config" / "strategy"
    ddir = root / "config" / "datasets"
    (sdir / "pinned.toml").write_text(
        "# Strategy: pinned to the cme dataset.\n"
        'base = "live.toml"\n'
        '[viz]\nrequires_dataset = ["cme.toml"]\n'
        "[strategy]\nmin_score = 6.0\n"
    )
    (sdir / "selfcontained.toml").write_text(
        "# Strategy: carries its own sources.\n"
        'base = "live.toml"\n'
        "[strategy]\nmin_score = 6.0\n"
        '[[source]]\nasset = "xyz:SP500"\nfiles = ["MES"]\nscale = 1.0\noffset = 0.0\n'
    )
    (ddir / "cme.toml").write_text(
        "# Dataset: CME micros.\n"
        'fee_schedule = "futures"\n'
        '[[source]]\nasset = "xyz:SP500"\nfiles = ["MES"]\nscale = 1.0\noffset = 0.0\n'
    )
    # The run preflight requires every referenced stem to exist on disk.
    from datetime import datetime, timedelta

    import polars as pl

    ts = [datetime(2026, 8, 18, 12, 0) + timedelta(minutes=i) for i in range(5)]
    pl.DataFrame({"timestamp": ts}).write_parquet(root / "data" / "MES_1m.parquet")


def test_run_rejects_strategy_dataset_conflict(viz_root):
    """A strategy pinned by `[viz] requires_dataset` can't run on another dataset.

    The UI pins the picker, but that's cosmetic — a stale tab or direct POST
    must still be refused, since the result would silently be measured on data
    the preset's published number never came from.
    """
    _write_constrained_presets(viz_root)
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "pinned.toml", "dataset": "live.toml",
            })
            assert resp.status == 400
            body = await resp.json()
            assert body["conflict"] is True
            assert body["overridable"] is True
            assert "cme.toml" in body["error"]
            # The allowed pairing is accepted.
            ok = await client.post("/api/backtest/run", json={
                "strategy": "pinned.toml", "dataset": "cme.toml",
            })
            assert ok.status == 200, await ok.text()
        finally:
            await client.close()

    _run(scenario())


def test_run_rejects_dropping_strategy_own_sources(viz_root):
    """Strategy-owned [[source]] + a source-carrying dataset is refused.

    _write_ui_strategy copies only engine/assets/[strategy] when composing, so
    this pairing would DISCARD the strategy's own data mapping without a word.
    Pairing it with a source-free dataset is fine: nothing is dropped.
    """
    _write_constrained_presets(viz_root)
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "selfcontained.toml", "dataset": "cme.toml",
            })
            assert resp.status == 400
            body = await resp.json()
            assert body["conflict"] is True
            assert "SILENTLY" in body["error"]
            # Source-free dataset → runs as written.
            ok = await client.post("/api/backtest/run", json={
                "strategy": "selfcontained.toml", "dataset": "live.toml",
            })
            assert ok.status == 200, await ok.text()
        finally:
            await client.close()

    _run(scenario())


def test_run_preflight_requires_source_parquets(viz_root):
    """A run whose backing stems are absent on this host is refused up front.

    The engine replays an empty tape when a [[source]] parquet is missing and
    exits 0 — a zero-trade sidecar posing as a result. Refuse before launching.
    """
    _write_constrained_presets(viz_root)
    (viz_root / "data" / "MES_1m.parquet").unlink()
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "selfcontained.toml", "dataset": "live.toml",
            })
            assert resp.status == 400
            body = await resp.json()
            assert "MES_1m.parquet" in body["error"]
        finally:
            await client.close()

    _run(scenario())


def test_run_standalone_labels_dataset_with_own_source_stems(viz_root):
    """A source-carrying strategy's run is labeled by its stems, not "live".

    Dataset "live" means the the spot venue feed; a standalone run of a preset
    that maps its assets onto e.g. Vendor CME parquets never touches that
    feed, so the recorded axis (status, meta, uid chip) carries the actual
    stems instead.
    """
    _write_constrained_presets(viz_root)
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "selfcontained.toml", "dataset": "live.toml",
            })
            assert st["dataset"] == "MES"
            assert st["meta"]["dataset"] == "MES"
            assert "×MES@" in st["meta"]["uid"]
        finally:
            await client.close()

    _run(scenario())


def test_run_standalone_uses_registry_dataset_label(viz_root):
    """A _labels.toml entry matching the strategy's stems names the axis.

    The registry gives a stable short dataset identity ("full_contracts")
    instead of the raw stem join, so UIDs stop reading like a new dataset
    every time the same files are run on a different window.
    """
    _write_constrained_presets(viz_root)
    (viz_root / "config" / "datasets" / "_labels.toml").write_text(
        '[micros]\nstems = ["MES"]\n'
    )
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "selfcontained.toml", "dataset": "live.toml",
            })
            assert st["dataset"] == "micros"
            assert st["meta"]["dataset"] == "micros"
            assert "×micros@" in st["meta"]["uid"]
            # The registry name never appears in the pickable dataset list.
            src = await (await client.get("/api/sources")).json()
            assert "_labels.toml" not in [d["name"] for d in src["datasets"]]
        finally:
            await client.close()

    _run(scenario())


def test_sources_reports_registry_label_for_own_stems(viz_root):
    """/api/sources?strategy= carries the matched short name (or null)."""
    _write_constrained_presets(viz_root)
    (viz_root / "config" / "datasets" / "_labels.toml").write_text(
        '[micros]\nstems = ["MES"]\n'
    )
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            info = await (await client.get(
                "/api/sources?strategy=selfcontained.toml")).json()
            assert info["own_source_stems"] == ["MES"]
            assert info["own_dataset_label"] == "micros"
            # A feed-native strategy has no stems, so no label either.
            info = await (await client.get("/api/sources?strategy=live.toml")).json()
            assert info["own_source_stems"] == []
            assert info["own_dataset_label"] is None
        finally:
            await client.close()

    _run(scenario())


def test_range_reflects_strategy_own_sources(viz_root):
    """?strategy= ranges an own-sources preset over ITS files, not the live feed.

    With a sourceless dataset selected, the old behavior fell back to the live
    parquets — a window the standalone run never loads. The strategy hint must
    surface the strategy's own [[source]] span (here MES's five 2026-08-18
    minutes, with no live parquets on disk at all).
    """
    _write_constrained_presets(viz_root)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            r = await (await client.get(
                "/api/backtest/range?dataset=live.toml&strategy=selfcontained.toml")).json()
            assert r["earliest"] == "2026-08-18"
            assert r["latest"] == "2026-08-18"
            assert r["earliest_full"] == "2026-08-18"
            # Without the hint there is nothing to range (no live parquets).
            r = await (await client.get("/api/backtest/range?dataset=live.toml")).json()
            assert r["earliest"] is None
        finally:
            await client.close()

    _run(scenario())


def test_dataset_override_allows_mix_and_records_it(viz_root):
    """`allow_dataset_override` runs the mix anyway and badges the result.

    Mixing stays possible — it just has to be explicit, and the reason is
    persisted into the meta sidecar so a deliberate mix can never later be
    mistaken for the preset's published pairing.
    """
    _write_constrained_presets(viz_root)
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "pinned.toml", "dataset": "live.toml",
                "allow_dataset_override": True,
            })
            assert st.get("error") is None
            assert st["meta"]["dataset_override"], "override reason not persisted"
            assert "cme.toml" in st["meta"]["dataset_override"]
            # And it reaches the trades payload the UI badges from.
            tr = await (await client.get("/api/trades?source=backtest")).json()
            assert tr["meta"]["dataset_override"]
        finally:
            await client.close()

    _run(scenario())


def test_sources_exposes_strategy_constraints(viz_root):
    """/api/sources carries per-strategy constraints so the UI can pin the picker."""
    _write_constrained_presets(viz_root)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            r = await (await client.get("/api/sources")).json()
            by = {p["name"]: p for p in r["strategies"]}
            assert by["pinned.toml"]["requires_dataset"] == ["cme.toml"]
            assert by["pinned.toml"]["own_sources"] is False
            assert by["selfcontained.toml"]["own_sources"] is True
            assert by["live.toml"]["requires_dataset"] == []
            assert by["live.toml"]["own_sources"] is False
            # Source-free datasets are the valid partners for own_sources presets.
            assert "live.toml" in r["sourceless_datasets"]
            assert "cme.toml" not in r["sourceless_datasets"]
            # The ?strategy= view exposes the preset's own source stems so the
            # UI can relabel the pinned dataset option with what a standalone
            # run actually loads (not "live" = the the spot venue feed).
            ri = await (await client.get(
                "/api/sources?strategy=selfcontained.toml")).json()
            assert ri["own_source_stems"] == ["MES"]
            rl = await (await client.get("/api/sources?strategy=live.toml")).json()
            assert rl["own_source_stems"] == []
        finally:
            await client.close()

    _run(scenario())


def test_requires_dataset_accepts_bare_stem(viz_root):
    """`requires_dataset = ["cme"]` (no .toml) normalises to the filename."""
    _write_constrained_presets(viz_root)
    (viz_root / "config" / "strategy" / "bare.toml").write_text(
        "# Strategy: pinned via bare stem.\n"
        'base = "live.toml"\n'
        '[viz]\nrequires_dataset = ["cme"]\n'
    )
    assert srv._strategy_constraints("bare.toml")["requires_dataset"] == ["cme.toml"]
    assert srv._dataset_conflict("bare.toml", "cme.toml") is None
    assert srv._dataset_conflict("bare.toml", "live.toml") is not None


def test_inherited_own_sources_block_dataset_pairing(viz_root):
    """A preset inheriting its [[source]] through `base` counts as own-sources.

    A child preset may declare no [[source]] of its own while four
    mappings come from `base = "cfam.toml"` — so reading only
    the child file reported own_sources=False and the guard stayed silent. The
    picker then let it pair with vendor_full, whose bare ES/NQ/SI/GC stems
    back none of the strategy's xyz: assets, so every asset fell through to the
    default parquets, a feed it was never graded on.
    """
    _write_constrained_presets(viz_root)
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    sdir = viz_root / "config" / "strategy"
    # Child of a source-carrying parent, carrying only its own [script] knobs.
    (sdir / "combo.toml").write_text(
        "# Strategy: inherits its sources through base.\n"
        'base = "selfcontained.toml"\n'
        '[script]\nveto_equal_pool_assets = ["xyz:SP500"]\n'
    )
    assert srv._strategy_constraints("combo.toml")["own_sources"] is True
    assert srv._dataset_conflict("combo.toml", "cme.toml") is not None
    assert srv._dataset_conflict("combo.toml", "live.toml") is None

    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "combo.toml", "dataset": "cme.toml",
            })
            assert resp.status == 400
            assert (await resp.json())["conflict"] is True
            ok = await client.post("/api/backtest/run", json={
                "strategy": "combo.toml", "dataset": "live.toml",
            })
            assert ok.status == 200, await ok.text()
        finally:
            await client.close()

    _run(scenario())


def test_compose_preserves_child_script_table(viz_root):
    """Composition keeps a child preset's [script] overrides.

    The composer re-inlines the child's engine/assets/[strategy] over its
    grandparent but used to drop [script] — and for cfam_combo the
    [script] table IS the candidate (two per-asset knobs over cfam), so a
    composed run silently became its own baseline. Nested
    [script.per_asset.<ASSET>] tables must survive too (the legs legs).
    """
    import tomllib

    _write_constrained_presets(viz_root)
    sdir = viz_root / "config" / "strategy"
    (sdir / "combo.toml").write_text(
        "# Strategy: child with its own script knobs.\n"
        'base = "selfcontained.toml"\n'
        '[strategy]\nmin_score = 7.0\n'
        "[script]\ntf_secs = 900\n"
        '[script.per_asset.GC]\ntf_secs = 1800\nentry_level = 35.0\n'
    )
    path = srv.VizServer._write_ui_strategy(
        "combo.toml",
        {"xyz:SP500": {"files": ["MES"], "scale": 1.0, "offset": 0.0}},
        None, [],
    )
    doc = tomllib.loads(Path(path).read_text())
    assert doc["script"]["tf_secs"] == 900
    assert doc["script"]["per_asset"]["GC"] == {"tf_secs": 1800, "entry_level": 35.0}
    assert doc["strategy"]["min_score"] == 7.0


def test_composed_child_keeps_roll_adjust(viz_root):
    """A child preset's own `roll_adjust` reaches the composed preset.

    plan_cme.toml sets it over plan.toml; flattening onto the base dropped it, so
    the engine ran on raw prices while the chart drew adjusted candles.
    """
    import tomllib

    _write_constrained_presets(viz_root)
    sdir = viz_root / "config" / "strategy"
    (sdir / "rolled.toml").write_text(
        'base = "selfcontained.toml"\nroll_adjust = true\n'
    )
    (sdir / "plain.toml").write_text('base = "selfcontained.toml"\n')
    src = {"xyz:SP500": {"files": ["MES"], "scale": 1.0, "offset": 0.0}}
    doc = tomllib.loads(Path(srv.VizServer._write_ui_strategy("rolled.toml", src, None, [])).read_text())
    assert doc["roll_adjust"] is True
    doc = tomllib.loads(Path(srv.VizServer._write_ui_strategy("plain.toml", src, None, [])).read_text())
    assert "roll_adjust" not in doc


def test_composed_futures_preset_keeps_account_tick_and_micro(viz_root):
    """A composed futures run reaches the engine with an account and whole
    contract specs.

    The strategy's `[account]` wins over the dataset's; a preset without one
    takes the dataset's. The contract merge is key by key, so the strategy's
    `tick_size` and `micro` survive a dataset table that names neither.
    """
    import tomllib

    _write_constrained_presets(viz_root)
    sdir = viz_root / "config" / "strategy"
    contract = (
        '[[contract]]\nasset = "ES"\npoint_value = 50.0\nround_turn = 4.0\n'
        'schedule = "futures_full"\ntick_size = 0.25\n'
        'micro = { point_value = 5.0, round_turn = 1.9 }\n'
    )
    (sdir / "fut.toml").write_text(
        'base = "selfcontained.toml"\n[account]\nsize = 25000\nrisk_usd = 100\n' + contract
    )
    (sdir / "fut_noacct.toml").write_text('base = "selfcontained.toml"\n' + contract)
    src = {"ES": {"files": ["ES"], "scale": 1.0, "offset": 0.0}}
    ds_contracts = [{"asset": "ES", "point_value": 50.0, "round_turn": 5.76, "schedule": "futures_full"}]
    ds_account = {"size": 50000, "risk_usd": 250, "products": "full_first"}

    doc = tomllib.loads(Path(srv.VizServer._write_ui_strategy(
        "fut.toml", src, None, ds_contracts, None, ds_account)).read_text())
    assert doc["account"] == {"size": 25000, "risk_usd": 100}
    (c,) = doc["contract"]
    assert c["round_turn"] == 5.76          # the dataset's fee wins
    assert c["tick_size"] == 0.25           # the strategy's tick survives
    assert c["micro"] == {"point_value": 5.0, "round_turn": 1.9}

    doc = tomllib.loads(Path(srv.VizServer._write_ui_strategy(
        "fut_noacct.toml", src, None, ds_contracts, None, ds_account)).read_text())
    assert doc["account"] == ds_account


def _write_asset_dataset(root: Path) -> None:
    """A dataset that brings its own instruments (the other_zec shape)."""
    from datetime import datetime, timedelta

    import polars as pl

    (root / "config" / "datasets" / "perps.toml").write_text(
        "# Dataset: perps with their own instruments.\n"
        'assets = ["ZEC", "UNI"]\n'
        '[[source]]\nasset = "ZEC"\nfiles = ["ZECUSDT"]\n'
        '[[source]]\nasset = "UNI"\nfiles = ["UNIUSDT"]\n'
    )
    ts = [datetime(2026, 8, 18, 12, 0) + timedelta(minutes=i) for i in range(5)]
    for stem in ("ZECUSDT", "UNIUSDT"):
        pl.DataFrame({"timestamp": ts}).write_parquet(root / "data" / f"{stem}_1m.parquet")


def test_asset_dataset_replaces_strategy_assets(viz_root):
    """A dataset declaring `assets` runs the strategy's rules on ITS coins.

    The composed preset swaps the asset list, keeps the strategy's [script]
    knobs, and an own-sources strategy may pair with it: its [[source]] backs
    xyz:SP500, which is not in the run, so nothing is discarded.
    """
    import tomllib

    _write_constrained_presets(viz_root)
    _write_asset_dataset(viz_root)
    assert srv._read_dataset_assets("perps.toml") == ["ZEC", "UNI"]
    assert srv._read_dataset_assets("cme.toml") is None
    assert srv._dataset_conflict("selfcontained.toml", "perps.toml") is None
    assert srv._dataset_conflict("selfcontained.toml", "cme.toml") is not None

    path = srv.VizServer._write_ui_strategy(
        "selfcontained.toml", srv._read_dataset_sources("perps.toml"),
        None, [], srv._read_dataset_assets("perps.toml"),
    )
    doc = tomllib.loads(Path(path).read_text())
    assert doc["assets"] == ["ZEC", "UNI"]
    assert {s["asset"]: s["files"] for s in doc["source"]} == {
        "ZEC": ["ZECUSDT"], "UNI": ["UNIUSDT"],
    }

    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            src = await (await client.get("/api/sources")).json()
            assert src["asset_datasets"] == ["perps.toml"]
            assert src["dataset_assets"] == {"perps.toml": ["ZEC", "UNI"]}
            info = await (await client.get("/api/sources?strategy=selfcontained.toml")).json()
            assert info["dataset_assets"] == {"perps.toml": ["ZEC", "UNI"]}
            ok = await client.post("/api/backtest/run", json={
                "strategy": "selfcontained.toml", "dataset": "perps.toml",
            })
            assert ok.status == 200, await ok.text()
        finally:
            await client.close()

    _run(scenario())


def test_asset_dataset_overlapping_own_sources_still_conflicts(viz_root):
    """An asset dataset that re-backs an asset the strategy sources itself
    would discard that mapping, so the own-sources guard still refuses it."""
    _write_constrained_presets(viz_root)
    (viz_root / "config" / "datasets" / "overlap.toml").write_text(
        'assets = ["xyz:SP500", "ZEC"]\n'
        '[[source]]\nasset = "xyz:SP500"\nfiles = ["SPXUSDT"]\n'
        '[[source]]\nasset = "ZEC"\nfiles = ["ZECUSDT"]\n'
    )
    assert srv._dataset_conflict("selfcontained.toml", "overlap.toml") is not None


def _write_freshness_data(root: Path, lasts: dict, updated: str) -> None:
    """Write per-asset 1m parquets (last candle = lasts[asset]) + collector state.

    `lasts` maps asset -> last-candle datetime; `updated` is the collector's
    `_updated` wall-clock. Mirrors the real data/ layout the freshness helper reads.
    """
    import json as _json
    from datetime import timedelta

    import polars as pl

    data = root / "data"
    for asset, last in lasts.items():
        ts = [last - timedelta(minutes=i) for i in range(4, -1, -1)]
        pl.DataFrame({"timestamp": ts}).write_parquet(data / f"{asset}_1m.parquet")
    (data / srv.COLLECTOR_STATE_NAME).write_text(_json.dumps({"_updated": updated}))


def test_freshness_fresh_when_all_assets_current(viz_root):
    """All trader assets within tolerance of the collector clock → not stale."""
    from datetime import datetime

    monkeyassets = ["xyz:SP500", "xyz:XYZ100", "xyz:CL", "xyz:SILVER"]
    base = datetime(2026, 7, 2, 22, 15)
    _write_freshness_data(
        viz_root, {a: base for a in monkeyassets}, "2026-07-02T22:17:00+00:00"
    )
    import viz.server as s
    orig = s.TRADER_ASSETS
    s.TRADER_ASSETS = monkeyassets
    try:
        f = s._data_freshness()
    finally:
        s.TRADER_ASSETS = orig
    assert f["stale"] is False, f["reason"]


def test_freshness_stale_when_one_asset_lags(viz_root):
    """One asset hours behind the collector clock → stale, and it's named.

    This is the 2026-07-02 SILVER divergence: SILVER's candles hadn't been
    backfilled to the present at sync time, so a run silently dropped its
    just-formed trades. The freshness flag must catch exactly this.
    """
    from datetime import datetime

    monkeyassets = ["xyz:SP500", "xyz:XYZ100", "xyz:CL", "xyz:SILVER"]
    current = datetime(2026, 7, 2, 22, 15)
    lasts = {a: current for a in monkeyassets}
    lasts["xyz:SILVER"] = datetime(2026, 7, 2, 8, 0)  # ~14h behind
    _write_freshness_data(viz_root, lasts, "2026-07-02T22:17:00+00:00")
    import viz.server as s
    orig = s.TRADER_ASSETS
    s.TRADER_ASSETS = monkeyassets
    try:
        f = s._data_freshness()
    finally:
        s.TRADER_ASSETS = orig
    assert f["stale"] is True
    assert "xyz:SILVER" in f["reason"]
    assert f["worst_last"].startswith("2026-07-02T08:00")


# ── Stitched re-warmed long runs (_rewarm_segments + sidecar merge) ──────────


def test_rewarm_segments_split_and_boundaries():
    """Long window on a warmup preset → contiguous yearly re-warmed segments.

    Boundaries fall on anniversaries of `from`; --to is inclusive in the
    replay binary, so each segment must end the day before the next starts.
    Short windows and unannotated (warmup 0) presets never split.
    """
    assert srv._rewarm_segments("2026-06-01", "2026-06-26", 44) == [
        ("2026-06-01", "2026-06-26")
    ]
    assert srv._rewarm_segments("2021-08-01", "2026-08-13", 0) == [
        ("2021-08-01", "2026-08-13")
    ]
    segs = srv._rewarm_segments("2021-08-01", "2026-08-13", 44)
    assert segs == [
        ("2021-08-01", "2022-07-31"),
        ("2022-08-01", "2023-07-31"),
        ("2023-08-01", "2024-07-31"),
        ("2024-08-01", "2025-07-31"),
        ("2025-08-01", "2026-07-31"),
        ("2026-08-01", "2026-08-13"),
    ]
    from datetime import date as _date
    from datetime import timedelta as _td

    for (_, t1), (f2, _) in zip(segs, segs[1:]):
        assert _date.fromisoformat(f2) == _date.fromisoformat(t1) + _td(days=1)
    # Garbage dates degrade to a single un-split run (binary reports the error).
    assert srv._rewarm_segments("nope", "2026-08-13", 44) == [("nope", "2026-08-13")]


def test_merge_backtest_sidecars_sums_and_recomputes():
    a = {
        "trades": [{"opened_at": "2021-09-01T00:00:00"}],
        "resting_intervals": [["a1", "a2"]],
        "total_r_pnl": 1.0, "gross_r_pnl": 1.5, "total_fees": 0.5,
        "wins": 1, "losses": 0, "inconclusive": 0,
        "opportunities_seen": 10, "opportunities_taken": 1, "trades_decided": 1,
        "expectancy": 1.0, "win_rate": 100.0,
        "by_asset": {"X": {"win": 1, "loss": 0, "inconclusive": 0}},
        "by_signal_type": {"s": {"wins": 1, "losses": 0, "inconclusive": 0}},
        "hybrid_fill_paths": {"p": 2},
        "rr_target": 2.75, "label": "first", "sources": {"X": {}},
    }
    b = {
        # Earlier trade than a's — merged list must be re-sorted.
        "trades": [{"opened_at": "2020-09-01T00:00:00"}],
        "resting_intervals": [["b1", "b2"]],
        "total_r_pnl": -2.0, "gross_r_pnl": -1.5, "total_fees": 0.5,
        "wins": 0, "losses": 3, "inconclusive": 1,
        "opportunities_seen": 20, "opportunities_taken": 3, "trades_decided": 3,
        "expectancy": -0.5, "win_rate": 0.0,
        "by_asset": {
            "X": {"win": 0, "loss": 2, "inconclusive": 1},
            "Y": {"win": 0, "loss": 1, "inconclusive": 0},
        },
        "by_signal_type": {"s": {"wins": 0, "losses": 3, "inconclusive": 1}},
        "hybrid_fill_paths": {"p": 1, "q": 4},
        "rr_target": 2.75, "label": "second", "sources": {"X": {}},
    }
    m = srv._merge_backtest_sidecars([a, b])
    assert [t["opened_at"][:4] for t in m["trades"]] == ["2020", "2021"]
    assert m["resting_intervals"] == [["a1", "a2"], ["b1", "b2"]]
    assert m["total_r_pnl"] == -1.0 and m["total_fees"] == 1.0
    assert m["wins"] == 1 and m["losses"] == 3 and m["inconclusive"] == 1
    assert m["opportunities_seen"] == 30 and m["trades_decided"] == 4
    assert m["by_asset"] == {
        "X": {"win": 1, "loss": 2, "inconclusive": 1},
        "Y": {"win": 0, "loss": 1, "inconclusive": 0},
    }
    assert m["hybrid_fill_paths"] == {"p": 3, "q": 4}
    assert m["win_rate"] == pytest.approx(25.0)
    # Weighted by trades_decided: (1.0*1 + -0.5*3) / 4.
    assert m["expectancy"] == pytest.approx(-0.125)
    # Static fields come from the first segment.
    assert m["label"] == "first" and m["rr_target"] == 2.75
    # Single-doc passthrough.
    assert srv._merge_backtest_sidecars([a]) is a


def _stub_segmented_backtest(root: Path) -> None:
    """A backtest.sh stub that records every call and emits a per-segment
    sidecar whose one trade is dated by the segment's --from ($2)."""
    scripts = root / "scripts"
    scripts.mkdir(parents=True, exist_ok=True)
    sh = scripts / "backtest.sh"
    sh.write_text(
        "#!/usr/bin/env bash\n"
        f'printf "%s\\n" "$@" >> "{root}/data/_argv_calls.txt"\n'
        f'printf -- "--call-end--\\n" >> "{root}/data/_argv_calls.txt"\n'
        'printf \'{"trades":[{"opened_at":"%sT01:00:00","gross_r_pnl":1.0,"fee_r":0.0}],'
        '"total_r_pnl":1.0,"gross_r_pnl":1.0,"total_fees":0.0,"wins":1,"losses":0,'
        '"inconclusive":0,"opportunities_seen":5,"opportunities_taken":1,'
        '"trades_decided":1,"expectancy":1.0,"win_rate":100.0,'
        '"by_asset":{"X":{"win":1,"loss":0,"inconclusive":0}},'
        '"resting_intervals":[]}\' "$2" > "$BT_BACKTEST_JSON"\n'
        "exit 0\n"
    )
    sh.chmod(0o755)


def test_long_window_runs_stitched_rewarmed_segments(viz_root):
    """A >1y window on a warmup-annotated preset runs as sequential re-warmed
    year segments merged into one sidecar — never one continuous multi-year
    engine state (which nothing deployed can be in: live re-warms every
    restart, and the walk-forward daily-levels training set would otherwise
    grow for years beyond anything the band-validation numbers describe)."""
    sdir = viz_root / "config" / "strategy"
    (sdir / "warmed.toml").write_text(
        "# Strategy: CME-style preset with a declared viz warmup.\n"
        'base = "live.toml"\n'
        "[viz]\nwarmup_days = 44\n"
        "[strategy]\nmin_score = 5.0\n"
    )
    _stub_segmented_backtest(viz_root)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "warmed.toml", "dataset": "live.toml",
                "from": "2024-06-01", "to": "2026-06-05",
            })
            assert st["running"] is False and st.get("error") is None, st
            calls = (viz_root / "data" / "_argv_calls.txt").read_text()
            call_argvs = [
                c.strip().splitlines()
                for c in calls.split("--call-end--") if c.strip()
            ]
            froms = [a[a.index("--from") + 1] for a in call_argvs]
            tos = [a[a.index("--to") + 1] for a in call_argvs]
            assert froms == ["2024-06-01", "2025-06-01", "2026-06-01"]
            assert tos == ["2025-05-31", "2026-05-31", "2026-06-05"]
            # Every segment re-warms the preset's declared depth.
            for a in call_argvs:
                assert a[a.index("--warmup-days") + 1] == "44"
            # Merged sidecar: one trade per segment, counters summed.
            doc = json.loads(
                (viz_root / "data" / "backtest_trades.json").read_text()
            )
            assert [t["opened_at"][:10] for t in doc["trades"]] == froms
            assert doc["wins"] == 3 and doc["total_r_pnl"] == 3.0
            assert doc["by_asset"]["X"]["win"] == 3
            # Meta records the stitching; temp segment sidecars are cleaned up.
            assert st["meta"]["rewarm_segments"] == 3
            assert not list((viz_root / "data").glob("*.seg*.json"))
        finally:
            await client.close()

    _run(scenario())


def test_short_window_records_no_rewarm_segments(viz_root):
    """A sub-year window on a warmed preset stays one run; meta says so."""
    sdir = viz_root / "config" / "strategy"
    (sdir / "warmed.toml").write_text(
        "# Strategy: CME-style preset with a declared viz warmup.\n"
        'base = "live.toml"\n'
        "[viz]\nwarmup_days = 44\n"
        "[strategy]\nmin_score = 5.0\n"
    )
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "warmed.toml", "dataset": "live.toml",
                "from": "2026-06-01", "to": "2026-06-26",
            })
            assert st["running"] is False and st.get("error") is None
            assert st["meta"]["rewarm_segments"] is None
        finally:
            await client.close()

    _run(scenario())


def test_list_strategies_one_dir_per_strategy(tmp_path, monkeypatch):
    """Presets are listed as "<dir>/<file>.toml" under the strategies root;
    fill/, datasets/, tools/ and underscore-prefixed files are not presets.
    Flat top-level presets are still accepted."""
    root = tmp_path / "strategies"
    for d in ("trend", "cfam", "fill", "datasets", "tools", ".git"):
        (root / d).mkdir(parents=True)
    (root / "trend" / "trend_scan.toml").write_text("factory = 'rhai'\n")
    (root / "trend" / "_viz_session.toml").write_text("base = 'trend_scan.toml'\n")
    (root / "cfam" / "cfam.toml").write_text("factory = 'rhai'\n")
    (root / "fill" / "hybrid.toml").write_text("[fill]\n")
    (root / "datasets" / "live.toml").write_text("")
    (root / "tools" / "x.toml").write_text("")
    (root / "flat.toml").write_text("")
    monkeypatch.setattr(srv, "STRATEGY_DIR", root)
    assert srv._list_strategies() == [
        "cfam/cfam.toml", "flat.toml", "trend/trend_scan.toml",
    ]


def _picker_root(tmp_path: Path) -> Path:
    root = tmp_path / "strategies"
    for d in ("trend", "cfam", "legs", "fill"):
        (root / d).mkdir(parents=True)
    for name in (
        "trend/trend_scan.toml", "trend/trend.toml",
        "cfam/cfam.toml", "cfam/cfam_rr35.toml",
        "legs/leg_gc.toml", "legs/leg_gc_long.toml",
    ):
        (root / name).write_text("factory = 'rhai'\n")
    return root


def test_list_strategies_picker_allowlist(tmp_path, monkeypatch, caplog):
    """With <root>/_picker.toml the picker lists ONLY the allowlisted presets,
    in allowlist order; all_presets=True still returns everything (hidden
    presets stay runnable by name). Allowlist names with no file are dropped."""
    root = _picker_root(tmp_path)
    (root / "_picker.toml").write_text(
        'presets = ["legs/leg_gc.toml", "trend/trend_scan.toml",\n'
        '           "cfam/cfam.toml", "gone/missing.toml",\n'
        '           "trend/trend_scan.toml"]\n'
    )
    monkeypatch.setattr(srv, "STRATEGY_DIR", root)
    assert srv._list_strategies() == [
        "legs/leg_gc.toml", "trend/trend_scan.toml", "cfam/cfam.toml",
    ]
    assert "gone/missing.toml" in caplog.text
    assert srv._list_strategies(True) == [
        "cfam/cfam.toml", "cfam/cfam_rr35.toml",
        "legs/leg_gc.toml", "legs/leg_gc_long.toml",
        "trend/trend.toml", "trend/trend_scan.toml",
    ]
    # The allowlist file itself is never a preset.
    assert "_picker.toml" not in srv._list_strategies(True)


def test_list_strategies_allowlist_absent_or_broken_lists_all(tmp_path, monkeypatch):
    root = _picker_root(tmp_path)
    monkeypatch.setattr(srv, "STRATEGY_DIR", root)
    everything = srv._list_strategies(True)
    assert srv._list_strategies() == everything          # no file
    (root / "_picker.toml").write_text("presets = 'not a list'\n")
    assert srv._list_strategies() == everything          # wrong shape
    (root / "_picker.toml").write_text("presets = [\n")
    assert srv._list_strategies() == everything          # unparseable


def test_api_sources_lists_allowlist_unless_all(tmp_path, monkeypatch):
    """GET /api/sources returns the picker list; ?all=1 returns every preset;
    ?strategy=<hidden> still resolves (permalinks to hidden presets work)."""
    root = _picker_root(tmp_path)
    (root / "_picker.toml").write_text('presets = ["trend/trend_scan.toml"]\n')
    (root / "fill" / "market_hybrid_a.toml").write_text("[fill]\n")
    ddir = root / "datasets"
    ddir.mkdir()
    (ddir / "live.toml").write_text("")
    monkeypatch.setattr(srv, "STRATEGY_DIR", root)
    monkeypatch.setattr(srv, "FILL_DIR", root / "fill")
    monkeypatch.setattr(srv, "DATASET_DIR", ddir)
    monkeypatch.setattr(srv, "DATA_DIR", tmp_path / "data")

    async def scenario():
        server = srv.VizServer(tmp_path / "data" / "live_trades.parquet")
        client = TestClient(TestServer(server._app))
        await client.start_server()
        try:
            r = await (await client.get("/api/sources")).json()
            assert [p["name"] for p in r["strategies"]] == ["trend/trend_scan.toml"]
            r = await (await client.get("/api/sources?all=1")).json()
            assert "trend/trend.toml" in [p["name"] for p in r["strategies"]]
            resp = await client.get("/api/sources?strategy=trend/trend.toml")
            assert resp.status == 200
        finally:
            await client.close()

    _run(scenario())


def test_eta_prefers_observed_timing(tmp_path, monkeypatch):
    """An observed wall-time for the preset (on this host) beats the fitted
    model, scaled by day span (warmup presets) or candle count; a tick fill
    lens has its own key. Absent observation → the model path as before."""
    monkeypatch.setattr(srv, "DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(srv, "_estimate_run_candles", lambda s, d: 1_000_000)
    monkeypatch.setattr(srv, "_fill_is_tick", lambda f: f == "tick.toml")
    monkeypatch.setattr(srv, "_load_timing_model", lambda: None)
    # No observation: the coarse linear fallback (n/30000 + 3).
    assert srv._estimate_backtest_seconds("x.toml", "live.toml") == pytest.approx(1_000_000 / 30000 + 3)

    srv._record_observed_timing("x.toml", None, 40.0, 500_000, None)
    assert srv._estimate_backtest_seconds("x.toml", "live.toml") == pytest.approx(80.0)
    srv._record_observed_timing("x.toml", None, 30.0, 500_000, 400)
    assert srv._estimate_backtest_seconds("x.toml", "live.toml", None, 800) == pytest.approx(60.0)
    # Tick lens: separate key, so it falls back to the model path (×4 multiplier).
    est_tick = srv._estimate_backtest_seconds("x.toml", "live.toml", "tick.toml")
    assert est_tick == pytest.approx((1_000_000 / 30000 + 3) * srv._TICK_LENS_ETA_MULT)
    srv._record_observed_timing("x.toml", "tick.toml", 900.0, 1_000_000, None)
    assert srv._estimate_backtest_seconds("x.toml", "live.toml", "tick.toml") == pytest.approx(900.0)
    doc = json.loads((tmp_path / "data" / srv.OBSERVED_TIMING_NAME).read_text())
    assert set(doc) == {"x.toml", "x.toml|tick"}


def test_run_span_days():
    assert srv._run_span_days("2025-08-01", "2026-08-01", 0) is None
    assert srv._run_span_days("2025-08-01", "2025-08-10", 44) == 10 + 44
    assert srv._run_span_days("2025-08-01", "2025-08-10", 44, 3) == 10 + 44 * 3
    assert srv._run_span_days("bad", "2025-08-10", 44) is None


def test_range_subdir_presets(viz_root):
    """Presets live as "<dir>/<file>.toml" since 2026-08-23; the range hint
    must accept them. A fully sourced subdir preset ranges over its files; a
    sourceless single-asset preset (legs/leg_es, rfam/osc_es)
    ranges over ITS asset's parquet, not the HL fleet's window."""
    from datetime import datetime as _dt

    import polars as pl

    _write_constrained_presets(viz_root)          # data/MES_1m.parquet, 2026-08-18
    sdir = viz_root / "config" / "strategy"
    (sdir / "sub").mkdir()
    (sdir / "sub" / "selfcontained.toml").write_text(
        (sdir / "selfcontained.toml").read_text()
    )
    (sdir / "sub" / "leg_es.toml").write_text('factory = "rhai"\nassets = ["ES"]\n')
    ts = [_dt(2021, 8, 1, 22, m) for m in range(5)] + [_dt(2021, 8, 3, 0, 0)]
    pl.DataFrame({"timestamp": ts}).write_parquet(viz_root / "data" / "ES_1m.parquet")
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            r = await (await client.get(
                "/api/backtest/range?dataset=live.toml&strategy=sub/selfcontained.toml")).json()
            assert (r["earliest"], r["latest"]) == ("2026-08-18", "2026-08-18")
            r = await (await client.get(
                "/api/backtest/range?dataset=live.toml&strategy=sub/leg_es.toml")).json()
            assert (r["earliest"], r["latest"]) == ("2021-08-01", "2021-08-03")
            assert r["assets"] == ["ES"]
            # Unknown / traversing names fall back to the fleet default.
            r = await (await client.get(
                "/api/backtest/range?dataset=live.toml&strategy=../etc/passwd")).json()
            assert r["assets"] == srv.TRADER_ASSETS
        finally:
            await client.close()

    _run(scenario())


# ---- datasets pinning their candle dirs (`data_dirs`) -----------------------
#
# The engine globs a stem across every --data-dir (main file + dated shards),
# so a stem alone cannot name ONE archive file when the same stem also has a
# live parquet in data/. A dataset may pin the dirs (vendor_full.toml →
# ["data/historical"]); the viz ranges, preflights and launches over exactly
# those files.

def _write_archive_dataset(root: Path) -> None:
    from datetime import datetime, timedelta

    import polars as pl

    sdir = root / "config" / "strategy"
    ddir = root / "config" / "datasets"
    (sdir / "leg_nq.toml").write_text(
        "# Strategy: NQ leg, feed-native (no [[source]]).\n"
        'assets = ["NQ"]\n'
        "[strategy]\nmin_score = 0.0\n"
    )
    (ddir / "archive.toml").write_text(
        "# Dataset: ARCHIVE — the 2019-2021 shard under data/historical.\n"
        'data_dirs = ["data/historical"]\n'
        '[[source]]\nasset = "NQ"\nfiles = ["NQ"]\n'
    )
    # Live parquet (2026) in data/ and the archive shard (2020) in
    # data/historical/, same stem: the engine's default dirs splice both.
    live = [datetime(2026, 8, 18, 12, 0) + timedelta(minutes=i) for i in range(5)]
    pl.DataFrame({
        "timestamp": live, "open": [1.0] * 5, "high": [1.0] * 5,
        "low": [1.0] * 5, "close": [1.0] * 5, "volume": [1.0] * 5,
    }).write_parquet(root / "data" / "NQ_1m.parquet")
    (root / "data" / "historical").mkdir()
    arch = [datetime(2020, 3, 2, 12, 0) + timedelta(minutes=i) for i in range(7)]
    pl.DataFrame({
        "timestamp": arch, "open": [2.0] * 7, "high": [2.0] * 7,
        "low": [2.0] * 7, "close": [2.0] * 7, "volume": [1.0] * 7,
    }).write_parquet(root / "data" / "historical" / "NQ_1m_20190801_20210804.parquet")


def test_stem_files_mirrors_engine_glob(viz_root):
    """<dir>/<stem>_1m.parquet plus <dir>/<stem>_1m_*.parquet, dirs in order."""
    _write_archive_dataset(viz_root)
    data = viz_root / "data"
    assert srv._stem_files("NQ", [data / "historical"]) == [
        data / "historical" / "NQ_1m_20190801_20210804.parquet",
    ]
    assert srv._stem_files("NQ", [data, data / "historical"]) == [
        data / "NQ_1m.parquet",
        data / "historical" / "NQ_1m_20190801_20210804.parquet",
    ]
    assert srv._stem_files("NQ", [data / "missing"]) == []
    assert srv._stem_files("ES", [data, data / "historical"]) == []


def test_dataset_data_dirs_reader(viz_root):
    _write_archive_dataset(viz_root)
    assert srv._dataset_data_dirs("archive.toml") == [Path("data/historical")]
    assert srv._dataset_data_dirs("archive") == [Path("data/historical")]
    assert srv._dataset_data_dirs("live.toml") is None
    assert srv._dataset_data_dirs("nope.toml") is None


def test_range_and_candles_follow_pinned_dirs(viz_root):
    """The pinned dataset ranges over the archive shard, not the live parquet
    of the same stem; the candle estimate counts the shard's rows."""
    _write_archive_dataset(viz_root)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            r = await (await client.get(
                "/api/backtest/range?dataset=archive.toml&strategy=leg_nq.toml")).json()
            assert r["earliest"] == "2020-03-02" and r["latest"] == "2020-03-02"
            assert r["earliest_full"] == "2020-03-02"
            # Unpinned ("live"): the viz's default ranging view is data/<stem>.
            r = await (await client.get(
                "/api/backtest/range?dataset=live.toml&strategy=leg_nq.toml")).json()
            assert r["earliest"] == "2026-08-18"
        finally:
            await client.close()

    _run(scenario())
    assert srv._estimate_run_candles("leg_nq.toml", "archive.toml") == 7
    assert srv._estimate_run_candles("leg_nq.toml", "live.toml") == 5


def test_run_threads_pinned_dirs_and_labels_dataset(viz_root):
    """BT_DATA_DIRS reaches backtest.sh; the uid's dataset token is the preset."""
    _write_archive_dataset(viz_root)
    _stub_backtest(viz_root, sleep=0.15, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "leg_nq.toml", "dataset": "archive.toml",
                "fill": "market_hybrid.toml",
                "from": "2020-03-02", "to": "2020-03-02",
            })
            assert st["running"] is False and st.get("error") is None, st
            env_txt = (viz_root / "data" / "_last_env.txt").read_text().splitlines()
            assert env_txt[2] == "data/historical", env_txt
            assert st["meta"]["uid"] == "leg_nq×market_hybrid×archive@2020-03-02..2020-03-02"
            # An unpinned dataset leaves the engine on its default dirs.
            st = await _run_and_wait(client, {
                "strategy": "leg_nq.toml", "dataset": "live.toml",
                "fill": "market_hybrid.toml",
            })
            env_txt = (viz_root / "data" / "_last_env.txt").read_text().splitlines()
            assert env_txt[2] == "<unset>", env_txt
        finally:
            await client.close()

    _run(scenario())


def test_run_preflight_globs_pinned_dirs(viz_root):
    """A dated shard satisfies the preflight; an empty pinned dir refuses the
    run and names the stem and dir."""
    _write_archive_dataset(viz_root)
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)
    (viz_root / "data" / "historical" / "NQ_1m_20190801_20210804.parquet").unlink()

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "leg_nq.toml", "dataset": "archive.toml",
            })
            assert resp.status == 400
            body = await resp.json()
            assert "NQ_1m*.parquet under data/historical" in body["error"], body
        finally:
            await client.close()

    _run(scenario())


def test_chart_candles_come_from_archive_shards(viz_root):
    """A backtest trade taken on an archive shard renders on that shard's
    candles (the live parquet of the same stem has none for 2020)."""
    from datetime import datetime

    _write_archive_dataset(viz_root)
    override = {"files": ["NQ"], "scale": 1.0, "offset": 0.0}
    rows = srv._load_candles_from_parquet(
        "NQ", datetime(2020, 3, 2, tzinfo=UTC),
        datetime(2020, 3, 3, tzinfo=UTC), override,
    )
    assert len(rows) == 7 and rows[0]["open"] == 2.0
    rows = srv._load_candles_from_parquet(
        "NQ", datetime(2026, 8, 18, tzinfo=UTC),
        datetime(2026, 8, 19, tzinfo=UTC), None,
    )
    assert len(rows) == 5 and rows[0]["open"] == 1.0


def test_rewarm_false_keeps_long_window_continuous(viz_root):
    """`[viz] rewarm = false`: a warmup-annotated preset over a multi-year
    window runs as ONE segment with its warmup (the legs README recipe);
    without the knob the same window splits into re-warmed years."""
    sdir = viz_root / "config" / "strategy"
    (sdir / "continuous.toml").write_text(
        "# Strategy: continuous reference run.\n"
        'base = "live.toml"\n'
        "[viz]\nwarmup_days = 60\nrewarm = false\n"
    )
    (sdir / "banded.toml").write_text(
        "# Strategy: band-scoped.\n"
        'base = "live.toml"\n'
        "[viz]\nwarmup_days = 60\n"
    )
    assert srv._strategy_viz_rewarm("continuous.toml") is False
    assert srv._strategy_viz_rewarm("banded.toml") is True
    assert srv._strategy_viz_rewarm("live.toml") is True
    _stub_backtest(viz_root, sleep=0.05, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {
                "strategy": "continuous.toml", "from": "2019-09-01", "to": "2021-08-01",
            })
            assert st.get("error") is None, st
            assert st["meta"]["rewarm_segments"] is None
            argv = (viz_root / "data" / "_last_argv.txt").read_text().split()
            assert argv[argv.index("--warmup-days") + 1] == "60", argv
            assert argv[argv.index("--from") + 1] == "2019-09-01"
            assert argv[argv.index("--to") + 1] == "2021-08-01"
            st = await _run_and_wait(client, {
                "strategy": "banded.toml", "from": "2019-09-01", "to": "2021-08-01",
            })
            assert st.get("error") is None, st
            assert st["meta"]["rewarm_segments"] == 2
        finally:
            await client.close()

    _run(scenario())


def test_strategy_viz_window_defaults_the_run_dates(viz_root):
    """`[viz] from/to`: a run that names no dates takes the strategy's
    window; caller dates still win; garbage reads as unannotated."""
    sdir = viz_root / "config" / "strategy"
    (sdir / "windowed.toml").write_text(
        "# Strategy: windowed reference.\n"
        'base = "live.toml"\n'
        '[viz]\nfrom = "2026-06-03"\nto = "2026-06-20"\n'
    )
    (sdir / "halfwin.toml").write_text(
        "# Strategy: only a floor.\n"
        'base = "live.toml"\n'
        "[viz]\nfrom = 2026-06-03\nto = \"soon\"\n"
    )
    assert srv._strategy_viz_window("windowed.toml") == {"from": "2026-06-03", "to": "2026-06-20"}
    assert srv._strategy_viz_window("halfwin.toml") == {"from": "2026-06-03"}
    assert srv._strategy_viz_window("live.toml") is None
    _stub_backtest(viz_root, sleep=0.05, rc=0, write_json=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            resp = await client.post("/api/backtest/run", json={
                "strategy": "windowed.toml", "dataset": "live.toml",
            })
            assert resp.status == 200, await resp.text()
            data = await resp.json()
            assert (data["from"], data["to"]) == ("2026-06-03", "2026-06-20")
            while (await (await client.get("/api/backtest/status")).json()).get("running"):
                await asyncio.sleep(0.05)
            resp = await client.post("/api/backtest/run", json={
                "strategy": "windowed.toml", "dataset": "live.toml",
                "from": "2026-06-10", "to": "2026-06-12",
            })
            assert resp.status == 200, await resp.text()
            data = await resp.json()
            assert (data["from"], data["to"]) == ("2026-06-10", "2026-06-12")
            sources = await (await client.get("/api/sources")).json()
            by_name = {p["name"]: p for p in sources["strategies"]}
            assert by_name["windowed.toml"]["window"] == {"from": "2026-06-03", "to": "2026-06-20"}
            assert by_name["live.toml"]["window"] is None
        finally:
            await client.close()

    _run(scenario())


def test_feed_extension_source_does_not_pin_dataset(viz_root):
    """A [[source]] that only splices donor history behind the asset's own feed
    (trend: xyz:SP500 = ["xyz:SP500", "cash:USA500"]) is not a re-mapping, so
    a dataset re-backing that asset may pair with the preset. A re-mapping onto
    another instrument (selfcontained: xyz:SP500 = ["MES"]) still pins it."""
    _write_constrained_presets(viz_root)
    (viz_root / "config" / "strategy" / "spliced.toml").write_text(
        "# Strategy: live feed with donor history spliced behind it.\n"
        'base = "live.toml"\n'
        '[[source]]\nasset = "xyz:SP500"\nfiles = ["xyz:SP500", "cash:USA500"]\n'
    )
    assert srv._strategy_constraints("spliced.toml")["own_sources"] is False
    assert srv._dataset_conflict("spliced.toml", "cme.toml") is None
    assert srv._strategy_constraints("selfcontained.toml")["own_sources"] is True
    assert srv._dataset_conflict("selfcontained.toml", "cme.toml") is not None


def test_compose_merges_strategy_and_dataset_contracts(viz_root):
    """Dataset [[contract]] specs are merged per asset with the strategy's own,
    because the rust loader replaces a base's contract list wholesale: legs's
    ES spec must survive a dataset that adds xyz:SP500, and the dataset's spec
    wins where both name the same asset."""
    import tomllib

    _write_constrained_presets(viz_root)
    (viz_root / "config" / "strategy" / "withspec.toml").write_text(
        "# Strategy: carries its own contract specs.\n"
        'assets = ["ES", "NQ"]\n'
        '[[contract]]\nasset = "ES"\npoint_value = 50.0\nround_turn = 4.3\nschedule = "futures_full"\n'
        '[[contract]]\nasset = "NQ"\npoint_value = 20.0\nround_turn = 4.3\nschedule = "futures_full"\n'
    )
    path = srv.VizServer._write_ui_strategy(
        "withspec.toml",
        {"ES": {"files": ["ES"]}, "xyz:SP500": {"files": ["ES"]}},
        None,
        [
            {"asset": "xyz:SP500", "point_value": 50.0, "round_turn": 4.3, "schedule": "futures_full"},
            {"asset": "NQ", "point_value": 20.0, "round_turn": 9.9, "schedule": "futures_full"},
        ],
    )
    doc = tomllib.loads(Path(path).read_text())
    by = {c["asset"]: c for c in doc["contract"]}
    assert set(by) == {"ES", "NQ", "xyz:SP500"}
    assert by["ES"]["round_turn"] == 4.3
    assert by["NQ"]["round_turn"] == 9.9
    assert all(c["schedule"] == "futures_full" for c in by.values())


def test_dataset_backing_none_of_the_strategy_brings_its_instruments(viz_root):
    """A source-only dataset that backs none of the strategy's assets runs the
    strategy's rules on the instruments it maps (trend-v2 xyz: assets on
    vendor_full -> ES/NQ/...). One that backs any of them keeps the
    strategy's list (legs leg_nq on vendor_full stays NQ-only)."""
    import tomllib

    _write_constrained_presets(viz_root)
    (viz_root / "config" / "datasets" / "full.toml").write_text(
        "# Dataset: full-size, bare stems.\n"
        '[[source]]\nasset = "ES"\nfiles = ["ES"]\n'
        '[[source]]\nasset = "NQ"\nfiles = ["NQ"]\n'
    )
    sdir = viz_root / "config" / "strategy"
    (sdir / "hl.toml").write_text(
        "# Strategy: venue-prefixed names.\n"
        'assets = ["xyz:SP500", "xyz:XYZ100"]\n'
    )
    (sdir / "nq.toml").write_text(
        "# Strategy: one bare asset.\n"
        'assets = ["NQ"]\n'
    )
    assert srv._instrument_assets("hl.toml", "full.toml") == ["ES", "NQ"]
    assert srv._instrument_assets("nq.toml", "full.toml") is None
    assert srv._instrument_assets("hl.toml", "live.toml") is None
    path = srv.VizServer._write_ui_strategy(
        "hl.toml", srv._read_dataset_sources("full.toml"), None, [],
        srv._instrument_assets("hl.toml", "full.toml"),
    )
    assert tomllib.loads(Path(path).read_text())["assets"] == ["ES", "NQ"]


def test_run_with_assets_switched_off(viz_root):
    """A run request's `assets` reaches backtest.sh as BT_ASSETS and is named
    in the uid; naming every asset, or none, is the plain run."""
    (viz_root / "config" / "strategy" / "trio.toml").write_text(
        'engine = "../engine.toml"\nassets = ["AAA", "BBB", "CCC"]\n'
    )
    _stub_backtest(viz_root, sleep=0.1, rc=0, write_json=True)
    s = _mk_server(viz_root)
    base = {"strategy": "trio.toml", "dataset": "live.toml", "fill": "market_hybrid.toml",
            "from": "2020-03-02", "to": "2020-03-03"}

    def env_assets():
        return (viz_root / "data" / "_last_env.txt").read_text().splitlines()[3]

    async def scenario():
        client = await _client(s)
        try:
            # Order follows the strategy's list, not the request's.
            st = await _run_and_wait(client, {**base, "assets": ["CCC", "AAA"]})
            assert st["running"] is False and st.get("error") is None, st
            assert env_assets() == "AAA CCC"
            assert st["meta"]["assets"] == ["AAA", "CCC"]
            assert st["meta"]["uid"] == "trio×market_hybrid×live[AAA,CCC]@2020-03-02..2020-03-03"
            for full in (["AAA", "BBB", "CCC"], None):
                st = await _run_and_wait(client, {**base, "assets": full})
                assert env_assets() == "<unset>"
                assert st["meta"]["assets"] is None
                assert st["meta"]["uid"] == "trio×market_hybrid×live@2020-03-02..2020-03-03"
            for bad in (["AAA", "ZZZ"], [], "AAA"):
                resp = await client.post("/api/backtest/run", json={**base, "assets": bad})
                assert resp.status == 400, bad
            body = await (await client.post(
                "/api/backtest/run", json={**base, "assets": ["ZZZ"]})).json()
            assert "ZZZ" in body["error"] and "AAA, BBB, CCC" in body["error"]
        finally:
            await client.close()

    _run(scenario())


def test_sizing_endpoint_serves_account_runs_only(viz_root):
    """/api/backtest/sizing hands the equity page the account, the contract
    specs (the strategy's own tables) and each trade's stop distance and
    gross R; a run with no account is reported unavailable."""
    (viz_root / "config" / "strategy" / "fut.toml").write_text(
        'engine = "../engine.toml"\nassets = ["NQ"]\n'
        "[account]\nsize = 50000\nrisk_usd = 250\nproducts = \"full_first\"\n"
        "[[contract]]\nasset = \"NQ\"\npoint_value = 20.0\nround_turn = 5.76\n"
        "micro = { point_value = 2.0, round_turn = 1.9 }\n"
    )
    s = _mk_server(viz_root)
    trade = {"asset": "NQ", "opportunity_id": "a1", "direction": "bear", "result": "loss",
             "entry": 11314.5, "stop": 11337.25, "gross_r_pnl": -1.01, "r_pnl": -1.05,
             "opened_at": "2019-10-21T13:45:00", "filled_at": "2019-10-21T13:52:00",
             "closed_at": "2019-10-21T15:13:00", "contracts": 5, "micro": True,
             "pnl_dollars": -239.5}
    sidecar = viz_root / "data" / "backtest_trades.json"
    meta = viz_root / "data" / "backtest_trades.meta.json"

    async def scenario():
        client = await _client(s)
        try:
            got = await (await client.get("/api/backtest/sizing")).json()
            assert got["available"] is False
            sidecar.write_text(json.dumps({"trades": [trade]}))
            got = await (await client.get("/api/backtest/sizing")).json()
            assert got["available"] is False and "[account]" in got["reason"]
            account = {"size": 50000.0, "risk_usd": 250.0, "products": "full_first"}
            sidecar.write_text(json.dumps({"trades": [trade], "account": account}))
            meta.write_text(json.dumps({"strategy": "fut.toml", "dataset": "live"}))
            got = await (await client.get("/api/backtest/sizing")).json()
            assert got["available"] is True and got["account"] == account
            assert got["specs"] == {"NQ": {"point_value": 20.0, "round_turn": 5.76,
                                           "micro": {"point_value": 2.0, "round_turn": 1.9}}}
            (row,) = got["trades"]
            assert row["risk"] == pytest.approx(22.75) and row["gross_r"] == -1.01
            assert (row["contracts"], row["micro"], row["result"]) == (5, True, "loss")
            assert row["close"] - row["open"] == 81 * 60
            # A trade on an asset with no spec cannot be re-sized.
            meta.write_text(json.dumps({"strategy": "live.toml", "dataset": "live"}))
            got = await (await client.get("/api/backtest/sizing")).json()
            assert got["available"] is False and "NQ" in got["reason"]
        finally:
            await client.close()

    _run(scenario())


# ── kept results: the engine returns a kept report for the same inputs ──────

def _stub_engine_with_cache(root: Path, *, reused: bool) -> None:
    """A fake backtest.sh that records the cache dir and argv it was given and,
    when `reused`, says on stderr what the engine says when it returns a kept
    report instead of replaying."""
    scripts = root / "scripts"
    scripts.mkdir(parents=True, exist_ok=True)
    sh = scripts / "backtest.sh"
    body = [
        "#!/usr/bin/env bash",
        f'printf "%s" "${{BACKTEST_CACHE_DIR-<unset>}}" > "{root}/data/_cache_dir.txt"',
        f'printf "%s\\n" "$@" > "{root}/data/_last_argv.txt"',
        'printf \'{"trades":[]}\' > "$BT_BACKTEST_JSON"',
    ]
    if reused:
        body.append('echo "Reused kept result: /somewhere/x.report.json (same inputs; --recompute replays)" >&2')
    sh.write_text("\n".join(body) + "\n")
    sh.chmod(0o755)


_KEPT_RUN = {"strategy": "live.toml", "dataset": "live.toml", "fill": "market_hybrid.toml",
             "from": "2026-01-01", "to": "2026-02-01"}


def test_run_gives_the_engine_a_cache_dir(viz_root, monkeypatch):
    monkeypatch.delenv("BACKTEST_CACHE_DIR", raising=False)
    _stub_engine_with_cache(viz_root, reused=False)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, _KEPT_RUN)
            assert st.get("error") is None and st["cached"] is False
            got = Path((viz_root / "data" / "_cache_dir.txt").read_text())
            assert got.is_absolute() and got == (viz_root / "data" / srv.BT_CACHE_DIRNAME).resolve()
            assert "--recompute" not in (viz_root / "data" / "_last_argv.txt").read_text().split()
        finally:
            await client.close()

    _run(scenario())


def test_cache_dir_from_the_environment_wins(viz_root, monkeypatch):
    monkeypatch.setenv("BACKTEST_CACHE_DIR", "/shared/kept")
    _stub_engine_with_cache(viz_root, reused=False)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            await _run_and_wait(client, _KEPT_RUN)
            assert (viz_root / "data" / "_cache_dir.txt").read_text() == "/shared/kept"
        finally:
            await client.close()

    _run(scenario())


def test_reused_result_is_reported_and_not_timed(viz_root):
    _stub_engine_with_cache(viz_root, reused=True)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, _KEPT_RUN)
            assert st.get("error") is None and st["cached"] is True
            # A reused result took no engine time: it must not become the
            # preset's observed run time, or the next ETA would be zero.
            assert not (viz_root / "data" / srv.OBSERVED_TIMING_NAME).exists()
        finally:
            await client.close()

    _run(scenario())


def test_force_asks_the_engine_to_recompute(viz_root):
    _stub_engine_with_cache(viz_root, reused=False)
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            st = await _run_and_wait(client, {**_KEPT_RUN, "force": True})
            assert st.get("error") is None and st["cached"] is False
            assert "--recompute" in (viz_root / "data" / "_last_argv.txt").read_text().split()
        finally:
            await client.close()

    _run(scenario())


def test_sources_reports_the_assets_each_dataset_run_trades(viz_root):
    """`/api/sources?strategy=` names the run's assets per dataset.

    The Assets chips read this. A source-only dataset keeps the strategy's
    assets it backs and drops the rest; one that backs none brings its own;
    a sourceless dataset leaves the strategy's list as written.
    """
    sdir = viz_root / "config" / "strategy"
    ddir = viz_root / "config" / "datasets"
    (sdir / "hl.toml").write_text(
        '# Strategy: two HL assets.\nassets = ["xyz:SP500", "xyz:CL"]\n'
        "[strategy]\nmin_score = 6.0\n"
    )
    (ddir / "partial.toml").write_text(
        '# Dataset: backs one of them.\n'
        '[[source]]\nasset = "xyz:SP500"\nfiles = ["MES"]\n'
    )
    (ddir / "futures.toml").write_text(
        '# Dataset: CME contracts, none of the strategy\'s assets.\n'
        '[[source]]\nasset = "ES"\nfiles = ["ES"]\n'
        '[[source]]\nasset = "GC"\nfiles = ["GC"]\n'
    )
    s = _mk_server(viz_root)

    async def scenario():
        client = await _client(s)
        try:
            info = await (await client.get("/api/sources?strategy=hl.toml")).json()
            run = info["run_assets"]
            assert run["live.toml"] == ["xyz:SP500", "xyz:CL"]
            assert run["partial.toml"] == ["xyz:SP500"]
            assert run["futures.toml"] == ["ES", "GC"]
            assert info["assets"] == ["xyz:SP500", "xyz:CL"]
        finally:
            await client.close()

    _run(scenario())


def test_no_expected_assets_is_not_stale_data(tmp_path, monkeypatch):
    """Without a configured asset list there is nothing to be behind on, so a
    result carries no incomplete-data warning."""
    monkeypatch.setattr(srv, "DATA_DIR", tmp_path)
    monkeypatch.setattr(srv, "TRADER_ASSETS", [])
    assert srv._data_freshness()["stale"] is False
    monkeypatch.setattr(srv, "TRADER_ASSETS", ["ES"])
    assert srv._data_freshness()["stale"] is True
