import pytest

from viz.settings import configure

# The presets the tests write into their temporary strategies trees. Set before
# anything imports viz.server, which reads the settings once.
configure(default_strategy="trend/trend_scan.toml", default_fill="market_hybrid_a.toml", default_dataset="live.toml",
          tick_dataset="ticks.toml", default_diagram="trend-v2",
          default_assets=["xyz:SP500", "xyz:XYZ100", "xyz:CL", "xyz:SILVER"], donors={"xyz:SP500": "cash:USA500"})


@pytest.fixture(autouse=True)
def _runs_dir_is_not_the_real_one(tmp_path, monkeypatch):
    # Runs that leave the design range are written to the looks ledger in the
    # run store; a test must never reach the user's.
    monkeypatch.setenv("BT_RUNS_DIR", str(tmp_path / "bt-runs"))
