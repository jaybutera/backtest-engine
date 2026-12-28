"""Trade steps: the sidecar's `steps` reach the browser, and steps.js turns them into shapes.

A strategy script names the steps of a setup with the engine's
step(id, name, values); the engine writes them on the trade in the backtest
sidecar. ingest keeps them as JSON text in the trade frame, /api/trades hands
them back as a list, and steps.js (pure functions, run under node) decides
what is drawn. No strategy name appears in any of it.
"""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from viz.ingest import load_backtest_trades
from viz.server import _trades_to_json

ROOT = Path(__file__).resolve().parents[1]
STEPS_JS = ROOT / "steps.js"

T0 = 1792421100

STEPS = [
    {"name": "sweep", "label": "pdl swept", "level": 99.0, "from": T0 - 900, "to": T0 + 600, "mark": 98.0, "t": T0},
    {"name": "mss", "label": "structure break", "level": 100.5, "from": T0 - 1800, "to": T0 + 600, "t": T0 + 600},
    {"name": "gap", "label": "entry gap", "zone": [100.6, 100.0], "from": T0 + 300, "t": T0 + 900},
]


def _trade(**extra) -> dict:
    return {
        "opportunity_id": "T1", "signal_type": "x", "asset": "A", "timeframe": "5m",
        "direction": "bull", "entry": 100.0, "fill": 100.0, "stop": 98.0, "tp": 104.0, "score": 3.0,
        "opened_at": "2026-10-14T12:50:00", "filled_at": "2026-10-14T12:52:00",
        "closed_at": "2026-10-14T12:59:00", "result": "loss", "r_pnl": -1.1, "fee_r": 0.1,
        "gross_r_pnl": -1.0, **extra,
    }


def test_steps_survive_ingest_and_the_trades_api(tmp_path):
    side = tmp_path / "bt.json"
    side.write_text(json.dumps({"trades": [_trade(steps=STEPS), _trade(opportunity_id="T2")]}))
    out = {t["opportunity_id"]: t for t in _trades_to_json(load_backtest_trades(side))}
    assert out["T1"]["steps"] == STEPS
    assert out["T2"]["steps"] is None, "a trade without steps has none"


pytestmark_node = pytest.mark.skipif(shutil.which("node") is None, reason="node not on PATH")


def run_js(body: str):
    pre = f"const S = require({json.dumps(str(STEPS_JS))});\nconst steps = {json.dumps(STEPS)};\n"
    out = subprocess.run(["node", "-e", pre + body], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


@pytestmark_node
def test_shapes_are_numbered_in_time_order_with_defaults():
    r = run_js(f"""
      const extra = [{{ name: "bias", label: "daily bias bear" }}, "junk", {{ name: "draw", level: 130, t: {T0 + 950} }}];
      console.log(JSON.stringify(S.stepShapes(steps.concat(extra), {{ t0: {T0 + 1000}, t1: {T0 + 2000} }})));
    """)
    assert [s["name"] for s in r] == ["sweep", "mss", "gap", "draw", "bias"], "by t; a step without one goes last"
    assert [s["n"] for s in r] == [1, 2, 3, 4, 5]
    sweep, mss, gap, draw, bias = r
    assert sweep["level"] == {"price": 99.0, "from": T0 - 900, "to": T0 + 600}
    assert sweep["mark"] == {"price": 98.0, "t": T0}
    assert gap["zone"] == {"lo": 100.0, "hi": 100.6, "from": T0 + 300, "to": T0 + 2000}, "no `to`: the trade's exit"
    assert draw["level"] == {"price": 130, "from": T0 + 950, "to": T0 + 2000}, "no `from`: the step's own time"
    assert draw["label"] == "draw", "no label: the name"
    assert not any(k in bias for k in ("level", "zone", "line", "mark")), "a label-only step draws nothing"
    assert len({s["color"] for s in r}) == 5


@pytestmark_node
def test_trade_levels_name_an_exit_on_the_stop_once():
    r = run_js("""
      console.log(JSON.stringify({
        stopped: S.tradeLevels({ entry: 100, stop: 98, tp: 104, exit: 97.99 }),
        managed: S.tradeLevels({ entry: 100, stop: 98, tp: 104, exit: 101 }),
        open: S.tradeLevels({ entry: 100, stop: 98, tp: 104, exit: null }),
      }));
    """)
    assert [(l["key"], l["text"]) for l in r["stopped"]] == [
        ("entry", "entry"), ("stop", "stop · exit"), ("tp", "target · 2.0R")]
    assert [l["key"] for l in r["managed"]] == ["entry", "stop", "tp", "exit"]
    assert [l["key"] for l in r["open"]] == ["entry", "stop", "tp"]


@pytestmark_node
def test_price_range_keeps_near_steps_and_drops_a_far_draw():
    r = run_js(f"""
      const tr = {{ entry: 100, stop: 98, tp: 104, exit: 98, t0: {T0 + 1000}, t1: {T0 + 2000} }};
      const sh = S.stepShapes(steps.concat([{{ name: "draw", level: 130, t: {T0} }}, {{ name: "low", level: 97, t: {T0} }}]), tr);
      console.log(JSON.stringify({{ range: S.stepsPriceRange(sh, tr), start: S.stepsStart(sh, tr.t0),
        capped: S.stepsStart(sh, tr.t0, 600), none: S.stepsStart([], tr.t0) }}));
    """)
    assert r["range"] == {"lo": 97, "hi": 104}, "130 is more than 3 spans from the entry"
    assert r["start"] == T0 - 1800, "the earliest `from`"
    assert r["capped"] == T0 + 400, "no earlier than the cap before the entry"
    assert r["none"] is None


@pytestmark_node
def test_labels_that_overlap_move_apart():
    r = run_js("""
      const l = [{ x0: 0, x1: 50, y: 100 }, { x0: 10, x1: 60, y: 104 }, { x0: 200, x1: 250, y: 102 }, { x0: 20, x1: 70, y: 110 }];
      console.log(JSON.stringify(S.spreadLabels(l).map((x) => x.y)));
    """)
    assert r == [100, 115, 102, 130], "sharing x: 15px apart; not sharing x: left alone"


@pytestmark_node
def test_replay_state_keeps_step_records_by_opportunity():
    """A traced run's `step` records fold into ReplayState.steps for any strategy."""
    replay_js = STEPS_JS.parent / "replay.js"
    out = subprocess.run(["node", "-e", f"""
      const R = require({json.dumps(str(replay_js))});
      const st = new R.ReplayState({{}}).reset(null);
      st.apply({{ k: "step", n: "sweep", b: 600, t: 300, tf: "5m", run: "Oabc", v: {{ level: 99, t: 120 }} }});
      st.apply({{ k: "step", n: "gap", b: 660, t: 600, tf: "5m", run: "Oabc", v: {{ zone: [1, 2] }} }});
      st.apply({{ k: "step", n: "sweep", b: 660, t: 600, tf: "5m", run: "Oxyz", v: {{}} }});
      console.log(JSON.stringify(Object.fromEntries(st.steps)));
    """], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    r = json.loads(out.stdout.strip().splitlines()[-1])
    assert r["Oabc"] == [
        {"level": 99, "t": 120, "name": "sweep", "b": 600},
        {"zone": [1, 2], "name": "gap", "t": 600, "b": 660},
    ], "the script's t is kept; without one, the record's bar time"
    assert [s["name"] for s in r["Oxyz"]] == ["sweep"]
