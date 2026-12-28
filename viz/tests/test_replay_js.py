"""ReplayState (replay.js) and the diagram path (diagram.js), run under node.

The /replay page rebuilds what the strategy held at a bar by folding trace
records forward from a snapshot; seeking backward refolds from the snapshot,
stepping forward folds one bar more. Both must land on the same state, or the
chart shows one thing after a click and another after playing to the same bar.
The fold runs on the hand-built client fixture (tests/fixtures/trace_client/,
one SP500 morning). Skipped without node.
"""
from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TV = ROOT
FIX = ROOT / "tests" / "fixtures" / "trace_client"

pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="node not on PATH")

B0 = 1784032200  # 2026-07-14 12:30 UTC, bar 0 of the fixture


def bt(i: int) -> int:
    return B0 + 60 * i


PRELUDE = f"""
const fs = require("fs");
const R = require({json.dumps(str(TV / "replay.js"))});
const G = require({json.dumps(str(TV / "diagram.js"))});
const recs = fs.readFileSync({json.dumps(str(FIX / "xyz_SP500.trace.jsonl"))}, "utf8").trim().split("\\n").map(JSON.parse);
const man = JSON.parse(fs.readFileSync({json.dumps(str(FIX / "manifest.json"))}, "utf8"));
// The /api/trace/window snapshot: the snapshot records' bodies at their bar.
const snapshot = {{ b: recs[0].b, levels: recs[0].v, dev: recs[1].v, script: recs[2].v }};
const opts = {{ levelFields: man.snap_level_fields, devFields: man.snap_dev_fields }};
const at = (b) => R.foldTo(snapshot, recs, b, opts).state;
const mapObj = (m) => Object.fromEntries(m);
"""


def run_js(body: str):
    out = subprocess.run(["node", "-e", PRELUDE + body], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


def test_state_at_bar_35_crossing_open():
    s = run_js(f"""
      const st = at({bt(35)});
      console.log(JSON.stringify({{ pdh: st.levels.get("L0.12"), cross: mapObj(st.crossings),
        swing: st.levels.get("L0.40"), merged: st.levels.get("L0.27"), sweeps: st.sweeps.size, n: st.activeLevels().length }}));
    """)
    assert s["pdh"]["status"] == "active" and s["pdh"]["sig"] == 4
    S = f"S0.12.1m.{bt(34)}"
    assert list(s["cross"]) == [S]
    assert s["cross"][S]["count"] == 2 and s["cross"][S]["extreme"] == 5934.6
    # the 5m swing high appears at its detection bar, drawn from its pivot
    assert s["swing"]["born_b"] == bt(3) and s["swing"]["lts"] == bt(-25)
    assert s["merged"]["touch"] == 3 and s["merged"]["touches"] == [bt(5)]
    assert s["sweeps"] == 0
    assert s["n"] == 6


def test_state_at_bar_54_skip_and_cooldown():
    s = run_js(f"""
      const st = at({bt(54)});
      console.log(JSON.stringify({{ pdh: st.levels.get("L0.12"), sl: st.levels.get("L0.31"),
        sweeps: mapObj(st.sweeps), o1: st.opps.get("Ov2_xyz:SP500_1"), d1: st.devs.get("D1"),
        cd: st.cooldownLeft("1m"), crossings: st.crossings.size, chain: st.chain("Ov2_xyz:SP500_1") }}));
    """)
    S1, S2 = f"S0.12.1m.{bt(34)}", f"S0.31.1m.{bt(52)}"
    assert s["pdh"]["status"] == "swept" and s["pdh"]["end_b"] == bt(34) and s["pdh"]["sweep"] == S1
    assert s["sweeps"][S1]["script"] == "tracked" and s["sweeps"][S1]["dev"] == "D1"
    assert s["sweeps"][S1]["dir"] == "bear" and s["sweeps"][S1]["how"] == "back_in"
    assert s["sweeps"][S2]["script"] == "ignored" and s["sweeps"][S2]["reason"] == "cooldown"
    assert s["sweeps"][S2]["cooldown_left"] == 13 and s["cd"] == 13
    assert s["sl"]["status"] == "swept"
    o = s["o1"]
    assert o["verdict"] == "skip" and o["reason"] == "stop_too_wide" and o["end_node"] == "g_stop"
    assert o["total"] == 10.94 and [g["n"] for g in o["gates"]] == ["minq", "g_stop"]
    assert s["d1"]["end_reason"] == "triggered" and s["d1"]["trigger"]["b"] == bt(42)
    assert s["d1"]["tracks"]["m1"]["state"] == "ready"
    assert s["crossings"] == 0
    assert s["chain"] == ["D1", S1, "L0.12"]


def test_state_at_bar_150_take_and_exit():
    s = run_js(f"""
      const st = at({bt(150)});
      console.log(JSON.stringify({{ o2: st.opps.get("Ov2_xyz:SP500_2"), t2: st.trades.get("Ov2_xyz:SP500_2"),
        sh: st.levels.get("L0.40"), open: st.levels.get("L0.42"), dropped: st.dropped, d2: st.devs.get("D2") }}));
    """)
    assert s["o2"]["verdict"] == "take" and s["o2"]["tp"] == 5921.0
    assert [g["n"] for g in s["o2"]["gates"]] == ["minq", "g_stop", "take"]
    t = s["t2"]
    assert t["placed_b"] == bt(122) and t["filled_b"] == bt(123) and t["closed_b"] == bt(150)
    assert t["result"] == "win" and t["reason"] == "target" and t["r_pnl"] == 3.34
    assert s["sh"]["status"] == "expired" and s["sh"]["end_b"] == bt(130)
    assert s["open"]["status"] == "active" and s["open"]["sig"] == 3.5
    assert [(d["b"], d["reason"], d["node"]) for d in s["dropped"]] == [(bt(115), "risk", "riskq")]
    assert s["d2"]["target"]["level_id"] == 20 and s["d2"]["end_reason"] == "triggered"
    # the first m1 box died at the dropped proposal; the second one is the trade's
    assert s["d2"]["tracks"]["m1"]["fvg"]["id"] == 618 and s["d2"]["tracks"]["m1"]["state"] == "ready"


def test_seek_equals_fold_from_start():
    """Seek (reset from snapshot, fold to b) == playing forward from the start
    == seeking somewhere earlier and then playing on."""
    res = run_js("""
      const bars = []; for (let i = 0; i < 180; i += 1) bars.push(snapshot.b + 60 * i);
      const play = new R.ReplayState(opts).reset(snapshot);
      let i = 0; const bad = [];
      for (const b of bars) {
        while (i < recs.length && recs[i].b <= b) play.apply(recs[i++]);
        play.b = b;
        if (play.digest() !== at(b).digest()) bad.push(["play", b]);
      }
      // seek-then-fold: land on b1 by seek, then step to b2 record by record
      for (const [b1, b2] of [[bars[10], bars[60]], [bars[42], bars[123]], [bars[100], bars[179]]]) {
        const r = R.foldTo(snapshot, recs, b1, opts);
        let j = r.index; const st = r.state;
        while (j < recs.length && recs[j].b <= b2) st.apply(recs[j++]);
        st.b = b2;
        if (st.digest() !== at(b2).digest()) bad.push(["seek", b1, b2]);
      }
      console.log(JSON.stringify(bad));
    """)
    assert res == []


def test_runs_at_bar_in_execution_order():
    runs = run_js(f"""
      console.log(JSON.stringify(R.runsAtBar(recs, {bt(42)}).map((e) => [e.run, e.outcome])));
    """)
    assert [r for r, _ in runs] == ["D1", "Ov2_xyz:SP500_1", "CX.bias"]
    assert runs[1][1] == "skip"


SERVER_FIX = ROOT / "tests" / "fixtures" / "trace" / "xyz_SP500.trace.jsonl"


@pytest.mark.skipif(not SERVER_FIX.exists(), reason="server trace fixture not present")
def test_fold_of_the_server_fixture():
    """The server-side fixture (written against the same schema by the trace
    store's author) folds without error, seeks consistently, and a score
    written on the dev run lands on the dev's opportunity."""
    res = run_js(f"""
      const all = fs.readFileSync({json.dumps(str(SERVER_FIX))}, "utf8").trim().split("\\n").map(JSON.parse);
      const b0 = all[0].b;
      const head = all.filter((r) => r.b === b0 && r.k.startsWith("snap."));
      const body = all.filter((r) => !(r.b === b0 && r.k.startsWith("snap.")));
      const get = (k) => (head.find((r) => r.k === k) || {{ v: {{}} }}).v;
      const snap = {{ b: b0, epoch: get("snap.levels").epoch, levels: get("snap.levels").levels, dev: get("snap.dev").dev, script: get("snap.script") }};
      const bars = [...new Set(body.map((r) => r.b))];
      const play = new R.ReplayState(opts).reset(snap); let i = 0; const bad = [];
      for (const b of bars) {{
        while (i < body.length && body[i].b <= b) play.apply(body[i++]);
        play.b = b;
        if (play.digest() !== R.foldTo(snap, body, b, opts).state.digest()) bad.push(b);
      }}
      const ids = [...play.opps.keys()];
      const scored = [...play.opps.values()].filter((o) => o.terms).map((o) => o.id);
      console.log(JSON.stringify({{ bad, ids, scored, verdicts: [...play.opps.values()].map((o) => o.verdict) }}));
    """)
    assert res["bad"] == []
    assert all(i.startswith("O") for i in res["ids"]), res["ids"]
    assert res["scored"], "no opportunity received its score terms"
    assert set(res["verdicts"]) <= {"take", "skip", None}


def test_frame_link_round_trips():
    """A frame link names trace, asset, bar, run, cursor and timeframe; parsing it
    back gives the same frame, and the 1m default and empty fields are left out."""
    out = run_js("""
const q = R.frameQuery({ trace: "abc123def0", asset: "xyz:SP500", b: 1784276880, run: "Ov2_xyz:SP500_1174", n: 3, tf: 300, mock: false });
const back = R.parseFrame(new URLSearchParams(q));
const bare = R.frameQuery({ trace: null, asset: "xyz:GOLD", b: 1784276880, run: null, n: null, tf: 60, mock: false });
console.log(JSON.stringify({ q, back, bare }));
""")
    assert out["q"] == "trace=abc123def0&asset=xyz:SP500&b=1784276880&run=Ov2_xyz:SP500_1174&n=3&tf=300"
    assert out["back"] == {"trace": "abc123def0", "asset": "xyz:SP500", "b": 1784276880,
                           "run": "Ov2_xyz:SP500_1174", "n": 3, "tf": 300, "levels": None, "ms": None, "mk": None,
                           "play": [], "focus": None}
    assert out["bare"] == "asset=xyz:GOLD&b=1784276880"


def test_parse_frame_reads_the_users_link_shape():
    """The links already in use (asset, b, run, no trace/n/tf) still parse."""
    out = run_js("""
console.log(JSON.stringify(R.parseFrame(new URLSearchParams("asset=xyz:SP500&b=1784276880&run=Ov2_xyz:SP500_1174"))));
""")
    assert out == {"trace": None, "asset": "xyz:SP500", "b": 1784276880,
                   "run": "Ov2_xyz:SP500_1174", "n": None, "tf": None, "levels": None, "ms": None, "mk": None,
                           "play": [], "focus": None}


def test_1h_and_4h_candles_bucket_like_the_engine():
    """1h and 4h display candles start on UTC hour / 4h boundaries (the engine's
    TimeframeBuilder groups from UTC midnight), with open of the first 1m bar,
    close of the last, and the extremes in between."""
    # 2026-07-14 03:58 .. 08:01 UTC, one bar a minute, price rising 1 per bar
    t0 = 1784001480
    out = run_js(f"""
const bars = [];
for (let i = 0; i < 244; i++) {{
  const t = {t0} + 60 * i;
  bars.push({{ time: t, open: i, high: i + 0.5, low: i - 0.5, close: i + 0.25 }});
}}
console.log(JSON.stringify({{ h1: R.aggregate(bars, 3600), h4: R.aggregate(bars, 14400) }}));
""")
    h1, h4 = out["h1"], out["h4"]
    assert [c["time"] % 3600 for c in h1] == [0] * len(h1)
    assert [c["time"] for c in h1] == [1784001600 - 3600 + 3600 * k for k in range(6)]
    # 03:00 bucket holds 03:58 and 03:59 only; 04:00 holds bars 2..61
    assert h1[0] == {"time": 1784001600 - 3600, "open": 0, "high": 1.5, "low": -0.5, "close": 1.25}
    assert h1[1] == {"time": 1784001600, "open": 2, "high": 61.5, "low": 1.5, "close": 61.25}
    # 4h: 00:00 bucket (2 bars), 04:00 bucket (240 bars), 08:00 bucket (2 bars)
    assert [c["time"] % 14400 for c in h4] == [0, 0, 0]
    assert h4[1] == {"time": 1784001600, "open": 2, "high": 241.5, "low": 1.5, "close": 241.25}


def test_link_tf_is_accepted_when_the_chart_offers_it():
    """tf=3600 / tf=14400 in a link survive parsing and are among the chart's
    timeframe options, so the link opens on the 1h / 4h view; a tf the chart
    does not offer is dropped."""
    import re
    offered = [int(v) for v in re.findall(
        r'<option value="(\d+)">', (TV / "replay.html").read_text().split('id="tf"')[1].split("</select>")[0])]
    assert offered == [60, 300, 900, 3600, 14400]
    out = run_js(f"""
const offered = {json.dumps(offered)};
const pick = (q) => R.chartTf(R.parseFrame(new URLSearchParams(q)).tf, offered);
const q = R.frameQuery({{ trace: null, asset: "xyz:SP500", b: 1784276880, run: null, n: null, tf: 3600, mock: false }});
console.log(JSON.stringify({{ q, h1: pick(q), h4: pick("asset=xyz:SP500&tf=14400"),
  odd: pick("asset=xyz:SP500&tf=1800"), none: pick("asset=xyz:SP500") }}));
""")
    assert out["q"] == "asset=xyz:SP500&b=1784276880&tf=3600"
    assert out["h1"] == 3600 and out["h4"] == 14400
    assert out["odd"] is None and out["none"] is None


# The D4 case from trace fd12080e9b: a 1h bull dev born 22:00 ET, an m1 FVG
# 7482.6-7492.0 with stop 7471.2, grown from a sweep of a 7471.5 swing low.
# Clock 05:00 ET 07-03.
FRAME_STATE = """
const CLOCK = 1783069200;
const st = { epoch: 0,
  levels: new Map([["L0.7", { id: "L0.7", price: 7471.2, lts: 1783036800, born_b: 1783040000, status: "active" }],
                   ["L0.9", { id: "L0.9", price: 7509.3, lts: 1783000000, born_b: 1783000000, status: "swept", end_b: 1783050000 }]]),
  devs: new Map([["D4", { id: "D4", born_b: 1783044000, end_b: null,
    sweep: { start_ts: 1783036800, level_price: 7471.5, extreme_price: 7471.2 },
    ready: { entry: 7492, stop: 7471.2 },
    tracks: { m2: { fvg: null, state: "watching" },
              m1: { fvg: { ts: 1783044000, near: 7492.0, far: 7482.6 }, state: "ready", entry: 7492, stop: 7471.2 } } }]]),
  crossings: new Map([["S0.1.1h.1783036800", { id: "S0.1.1h.1783036800", start: 1783036800, extreme_ts: 1783040400, price: 7480.6, extreme: 7482.6 }]]),
  sweeps: new Map(), opps: new Map(), trades: new Map() };
const bars1m = []; for (let t = 1783036800; t <= CLOCK; t += 60) bars1m.push({ time: t });
"""


def test_object_bounds_cover_box_stop_sweep_and_span():
    """Framing a dev takes in its sweep start through the clock and every
    price it draws (box, entry, stop, swept level, extreme); a level runs
    pivot to clock (or its end if swept); a crossing covers level and extreme."""
    out = run_js(FRAME_STATE + """
console.log(JSON.stringify({ d4: R.objectBounds(st, "D4", CLOCK), lv: R.objectBounds(st, "L0.7", CLOCK),
  swept: R.objectBounds(st, "L0.9", CLOCK), cx: R.objectBounds(st, "S0.1.1h.1783036800", CLOCK),
  none: R.objectBounds(st, "D99", CLOCK) }));
""")
    assert out["d4"] == {"t0": 1783036800, "t1": 1783069200, "lo": 7471.2, "hi": 7492.0}
    assert out["lv"] == {"t0": 1783036800, "t1": 1783069200, "lo": 7471.2, "hi": 7471.2}
    assert out["swept"] == {"t0": 1783000000, "t1": 1783050000, "lo": 7509.3, "hi": 7509.3}
    assert out["cx"] == {"t0": 1783036800, "t1": 1783069200, "lo": 7480.6, "hi": 7482.6}
    assert out["none"] is None


def test_frame_range_pans_or_zooms_out_to_fit():
    """D4 spans 541 1m bars. From a 120-bar view at the clock the frame zooms
    out to show all of it with a margin; from a 1000-bar view it already fits
    and the view stays put; a short span off-screen left is panned to while
    the width is kept. The price range widens to take in the stop below the
    candles and keeps a margin."""
    out = run_js(FRAME_STATE + """
const b = R.objectBounds(st, "D4", CLOCK);
const n = bars1m.length;
const zoom = R.frameRange(b, bars1m, 60, { from: n - 110, to: n + 10 });
const keep = R.frameRange(b, bars1m, 60, { from: n - 990, to: n + 10 });
const pan = R.frameRange({ t0: bars1m[10].time, t1: bars1m[40].time }, bars1m, 60, { from: n - 110, to: n + 10 });
const price = R.widenPriceRange({ priceRange: { minValue: 7480, maxValue: 7512 } }, b.lo, b.hi);
const empty = R.frameRange({ t0: null, t1: null, lo: 1, hi: 2 }, bars1m, 60, null);
console.log(JSON.stringify({ n, zoom, keep, pan, price, empty }));
""")
    n = out["n"]
    assert n == 541
    z = out["zoom"]
    assert z["from"] < 0 and z["to"] > n and z["to"] - z["from"] < n * 1.2
    assert out["keep"] == {"from": n - 990, "to": n + 10}
    p = out["pan"]
    assert abs((p["to"] - p["from"]) - 120) < 1e-9 and p["from"] <= 10 and p["to"] >= 41
    pr = out["price"]["priceRange"]
    assert pr["minValue"] < 7471.2 and pr["maxValue"] > 7512
    assert out["empty"] is None


def test_tf_switch_keeps_the_time_span_and_the_clock_position():
    """1m -> 1h: a 600-bar (10h) view becomes 10 1h bars, raised to the 40-bar
    floor, with the clock at the same fraction across; when that holds more
    than every bar the view shows them all; 4h -> 1m keeps the span in 1m bars."""
    out = run_js("""
const a = R.tfSwitchRange({ from: 0, to: 600 }, 60, 3600, 540, 300, 400);
const all = R.tfSwitchRange({ from: 0, to: 600 }, 60, 3600, 540, 9, 10);
const back = R.tfSwitchRange({ from: 0, to: 50 }, 14400, 60, 45, 20000, 30000);
console.log(JSON.stringify({ a, all, back }));
""")
    a = out["a"]
    assert abs((a["to"] - a["from"]) - 40) < 1e-9 and abs(a["from"] + 0.9 * 40 - 300) < 1e-9
    assert out["all"] == {"from": -2, "to": 20}
    back = out["back"]
    assert abs((back["to"] - back["from"]) - 50 * 240) < 1e-9 and abs(back["from"] + 0.9 * 12000 - 20000) < 1e-9


def test_find_box_shorthand_resolves_to_run_ids():
    """101, #101 and L101 are level 101 of the epoch; S101 asks for a sweep of
    that level; D32 is a dev; a full run id passes through; junk is null. Of
    a level's children the sweep at or before the clock wins, else the first."""
    out = run_js("""
const qs = ["101", "#101", "L101", "l101", "S101", "s#101", "D32", "d32", "S0.101.1m.1783069260", "L2.7", "Ov2_xyz:SP500_1", "foo", ""];
const kids = [{ run: "S0.101.1m.100", fb: 100 }, { run: "D9", fb: 150 }, { run: "S0.101.5m.300", fb: 300 }];
console.log(JSON.stringify({ refs: qs.map((q) => R.parseRef(q, 0)), e3: R.parseRef("101", 3),
  past: R.pickSweep(kids, 200), first: R.pickSweep(kids, 50), none: R.pickSweep([{ run: "D9", fb: 1 }], 5) }));
""")
    assert out["refs"] == [
        {"id": "L0.101"}, {"id": "L0.101"}, {"id": "L0.101"}, {"id": "L0.101"},
        {"sweepOf": "L0.101"}, {"sweepOf": "L0.101"}, {"id": "D32"}, {"id": "D32"},
        {"id": "S0.101.1m.1783069260"}, {"id": "L2.7"}, {"id": "Ov2_xyz:SP500_1"}, None, None]
    assert out["e3"] == {"id": "L3.101"}
    assert out["past"] == "S0.101.1m.100" and out["first"] == "S0.101.1m.100" and out["none"] is None


# Sweep S0.101.1m.1783069260 from trace fd12080e9b, as /api/trace/run returns
# it (trimmed): crossed 05:01 ET, held 3 bars, final at 05:03, 2.5 ATR.
S101 = "S0.101.1m.1783069260"
S101_RECS = [
    {"k": "sw.cross", "b": 1783069260, "t": 1783069260, "run": S101, "p": "L0.101",
     "v": {"extreme": 7489.6, "level": 7490.6, "lid": 101, "side": "SSL"}},
    {"k": "sw.dev", "b": 1783069260, "run": S101, "v": {"count": 1, "extreme": 7489.6, "extreme_ts": 1783069260}},
    {"k": "sw.dev", "b": 1783069320, "run": S101, "v": {"count": 2, "extreme": 7489.6, "extreme_ts": 1783069260}},
    {"k": "sw.dev", "b": 1783069380, "run": S101, "v": {"count": 3, "extreme": 7489.6, "extreme_ts": 1783069260}},
    {"k": "sw.final", "b": 1783069380, "run": S101, "p": "L0.101", "o": "held",
     "v": {"level_id": 101, "level_price": 7490.6, "level_source": "swing_low", "extreme_price": 7489.6,
           "extreme_ts": 1783069260, "start_ts": 1783069260, "magnitude_atr": 2.5, "tf": "1m"}},
]
L101_RECS = [{"k": "lv.birth", "b": 1783069020, "run": "L0.101",
              "v": {"lid": 101, "lts": 1783068720, "price": 7490.6, "sig": 1.0, "source": "swing_low"}}]


def test_sweep_and_level_geometry_from_records_when_the_fold_lost_them():
    """A finished sweep and its level that the folded state does not hold are
    rebuilt from their own records: level, extreme, how, ATR, the counted
    bars; cut at the clock (mid-sweep it is still developing). Their bounds
    frame the crossing to the final bar and the level from its pivot."""
    out = run_js(f"""
const empty = {{ epoch: 0, levels: new Map(), devs: new Map(), crossings: new Map(), sweeps: new Map(), opps: new Map(), trades: new Map() }};
const sr = {json.dumps(S101_RECS)}, lr = {json.dumps(L101_RECS)};
console.log(JSON.stringify({{
  g: R.sweepGeom(empty, "{S101}", sr, 1783069380), mid: R.sweepGeom(empty, "{S101}", sr, 1783069320),
  before: R.sweepGeom(empty, "{S101}", sr, 1783069200), lv: R.levelGeom(empty, "L0.101", lr, 1783069380),
  sb: R.objectBounds(empty, "{S101}", 1783069380, sr), lb: R.objectBounds(empty, "L0.101", 1783069380, lr) }}));
""")
    g = out["g"]
    assert (g["lid"], g["tf"], g["level"], g["price"], g["extreme"]) == (101, "1m", "L0.101", 7490.6, 7489.6)
    assert (g["start"], g["final_b"], g["how"], g["magnitude_atr"], g["source"]) == (1783069260, 1783069380, "held", 2.5, "swing_low")
    assert g["bars"] == [1783069260, 1783069320, 1783069380]
    assert out["mid"]["how"] == "developing" and out["mid"]["final_b"] is None and out["mid"]["bars"] == [1783069260, 1783069320]
    assert out["before"] is None
    lv = out["lv"]
    assert (lv["price"], lv["source"], lv["lts"], lv["end_b"]) == (7490.6, "swing_low", 1783068720, None)
    assert out["sb"] == {"t0": 1783069260, "t1": 1783069380, "lo": 7489.6, "hi": 7490.6}
    assert out["lb"] == {"t0": 1783068720, "t1": 1783069380, "lo": 7490.6, "hi": 7490.6}


def test_folded_state_ends_levels_with_a_reason_and_lists_recent_ends():
    """On the client fixture: by bar 54 the PDH (L0.12) is swept by its
    sweep, with that sweep named on the level; levelGeom reports it; the
    recent list carries the sweep and the swept level, newest first."""
    out = run_js(f"""
const st = at({bt(54)});
const g = R.levelGeom(st, "L0.12", [], {bt(54)});
const rec = R.recentEnded(st, {bt(54)}, 30 * 60).map((e) => [e.kind, e.id]);
console.log(JSON.stringify({{ g, rec }}));
""")
    g = out["g"]
    assert g["end_reason"] == "swept" and g["sweep"] == f"S0.12.1m.{bt(34)}" and g["end_b"] == bt(34)
    assert out["rec"] == [["S", f"S0.31.1m.{bt(52)}"], ["L", "L0.31"], ["S", f"S0.12.1m.{bt(34)}"], ["L", "L0.12"]]


def test_identity_note_for_the_linked_run():
    out = run_js("""
const checks = {
  "v2_xyz:CL_9_rc": { ok: true, run: "Wv2_xyz:CL_9" },
  "v2_xyz:CL_12": { ok: false, run: "Ov2_xyz:CL_12", differs: ["fill", "r_pnl"] },
  "v2_xyz:CL_13": { ok: false, run: "Ov2_xyz:CL_13", missing: true },
};
console.log(JSON.stringify({
  ok: R.identityNote(checks, "Wv2_xyz:CL_9"),
  bad: R.identityNote(checks, "Ov2_xyz:CL_12"),
  gone: R.identityNote(checks, "Ov2_xyz:CL_13"),
  other: R.identityNote(checks, "D5"),
  none: R.identityNote(null, "Wv2_xyz:CL_9"),
}));
""")
    assert out["ok"]["ok"] is True and "v2_xyz:CL_9_rc" in out["ok"]["text"]
    assert out["bad"]["ok"] is False and "MISMATCH" in out["bad"]["text"] and "fill, r_pnl" in out["bad"]["text"]
    assert "no such trade" in out["gone"]["text"]
    assert out["other"] is None and out["none"] is None


def test_trace_param_from_the_link_reaches_every_api_call():
    # api() adds the link's ?trace= to every /api/trace/* and /api/chart read.
    src = (TV / "replay.js").read_text()
    assert 'const TRACE_PARAM = PARAMS.get("trace") || null;' in src
    assert "TRACE_PARAM && params.trace == null ? { ...params, trace: TRACE_PARAM } : params" in src


def test_step_refs_name_what_the_current_box_points_at():
    """stepRefs on the client fixture: each diagram step lists the chart
    objects its record refers to. The final sweep names itself and the PDH it
    swept; a new dev names the swept level and its sweep; the retrace step
    names the m1 FVG box (from the dev's track) and its entry/stop/TP line;
    the target step names the chosen level; the zone gate names its range."""
    out = run_js(f"""
const pick = (k, n, b) => recs.find((r) => r.k === k && (n == null || r.n === n) && (b == null || r.b === b));
const refs = (r) => {{ const x = R.stepRefs(r, at(r.b)); return {{ node: x.node,
  levels: x.levels.map((l) => [l.id, l.role]), sweeps: x.sweeps.map((s) => [s.id, s.role]),
  boxes: x.boxes.map((b) => [b.role, b.fvg.id]), prices: x.prices.map((p) => [p.key, p.price]), bands: x.bands }}; }};
console.log(JSON.stringify({{
  fin: refs(pick("sw.final")), dev: refs(pick("dev.new")), ret: refs(pick("trk.retrace")),
  tgt: refs(pick("trg.target")), zone: refs({{ k: "adm.gate", n: "zone", b: {bt(122)}, run: "O1", v: {{ range_low: 5901.2, range_high: 5918 }} }}), merge: refs(pick("lv.merge")),
  bias: refs(pick("cx.v4")), none: R.stepRefs(null, null).levels }}));
""")
    S = f"S0.12.1m.{bt(34)}"
    assert out["fin"]["sweeps"] == [[S, "sweep"]] and out["fin"]["levels"] == [["L0.12", "swept"]]
    assert out["dev"]["levels"] == [["L0.12", "swept"]] and out["dev"]["sweeps"] == [[S, "swept"]]
    assert out["ret"]["boxes"] == [["m1 fvg", 501]]
    assert out["ret"]["prices"] == [["entry", 5927.5], ["stop", 5931.0], ["tp_line", 5920.5]]
    assert out["tgt"]["levels"] == [["L0.31", "target"]]
    assert ["entry", 5927.5] in out["tgt"]["prices"]
    assert out["zone"]["bands"] == [{"role": "range", "lo": 5901.2, "hi": 5918.0}]
    assert out["merge"]["levels"] == [["L0.27", "level"]] and ["in_price", 5918.8] in out["merge"]["prices"]
    assert out["bias"]["levels"] == [["L0.31", "draw"], ["L0.12", "opposite draw"]]
    assert out["none"] == []


def test_level_families_split_the_registry_three_ways():
    """Every level source lands in marks (period extremes), swings or equal
    (the 4-hour cluster scan); the families of the fixture's active levels add
    up to the whole book, so a toggle hides exactly its share."""
    out = run_js(f"""
      const fams = Object.fromEntries(["pdh","pdl","pwh","pwl","pmh","pml","session_high","session_low","open_930",
        "swing_high","swing_low","equal_highs","equal_lows","fvg_ce"].map((s) => [s, R.levelFamily(s)]));
      const st = at({bt(35)});
      const act = st.activeLevels();
      console.log(JSON.stringify({{ fams, counts: R.familyCounts(act), n: act.length, order: R.LEVEL_FAMILIES }}));
    """)
    f = out["fams"]
    assert {f[s] for s in ("pdh", "pdl", "pwh", "pwl", "pmh", "pml", "session_high", "session_low", "open_930")} == {"marks"}
    assert f["swing_high"] == f["swing_low"] == "swings"
    assert f["equal_highs"] == f["equal_lows"] == "equal"
    assert f["fvg_ce"] == "other"
    c = out["counts"]
    assert sum(c.values()) == out["n"] and c["marks"] > 0 and c["swings"] > 0 and c["equal"] > 0
    assert out["order"] == ["marks", "swings", "equal"]


def test_frame_link_carries_the_hidden_level_families():
    """All three families on is the default and leaves the link alone; hiding
    one puts the families still shown in `levels`, and parsing that back gives
    the same toggles."""
    out = run_js("""
const all = R.parseFamilies(null);
const q0 = R.frameQuery({ asset: "xyz:CL", b: 1793365740, levels: R.familiesParam(all) });
const two = { marks: false, swings: true, equal: true };
const q1 = R.frameQuery({ asset: "xyz:CL", b: 1793365740, levels: R.familiesParam(two) });
const back = R.parseFamilies(R.parseFrame(new URLSearchParams(q1)).levels);
const none = R.parseFamilies(R.familiesParam({ marks: false, swings: false, equal: false }));
console.log(JSON.stringify({ all, q0, q1, back, none, noneParam: R.familiesParam({ marks: false, swings: false, equal: false }) }));
""")
    assert out["all"] == {"marks": True, "swings": True, "equal": True}
    assert out["q0"] == "asset=xyz:CL&b=1793365740"
    assert out["q1"] == "asset=xyz:CL&b=1793365740&levels=swings,equal"
    assert out["back"] == {"marks": False, "swings": True, "equal": True}
    assert out["noneParam"] == "" or out["none"] == {"marks": False, "swings": False, "equal": False}


def test_replay_tabs_are_independent():
    """Two replay tabs are unrelated debugging sessions. Nothing in the client
    opens a BroadcastChannel, posts on one or listens to one, so a tab never
    seeks or selects because another tab did."""
    src = (TV / "replay.js").read_text()
    assert "BroadcastChannel" not in src and "postMessage" not in src and "onmessage" not in src


def test_trigger_sweep_is_found_from_the_dev_the_opportunity_and_the_sweep():
    """Whatever the selection is on an entry trigger's path (the dev, its
    opportunity, which is also the trade's run, or the sweep itself), the
    chart is given the same sweep to draw, with the swept level's price. A
    level on its own has no trigger sweep."""
    out = run_js(f"""
const st = at({bt(125)});
const S = R.triggerSweep(st, "D2");
const g = R.sweepGeom(st, S, recs, {bt(125)});
console.log(JSON.stringify({{ dev: S, opp: R.triggerSweep(st, "Ov2_xyz:SP500_2"), self: R.triggerSweep(st, S),
  level: R.triggerSweep(st, "L0.41"), none: R.triggerSweep(st, null),
  d: R.triggerDev(st, "Ov2_xyz:SP500_2").id, price: g.price, extreme: g.extreme, lvl: g.level }}));
""")
    S = "S0.41.5m.1784037900"
    assert out["dev"] == S and out["opp"] == S and out["self"] == S
    assert out["level"] is None and out["none"] is None
    assert out["d"] == "D2" and out["price"] == 5906.5 and out["extreme"] == 5901.2 and out["lvl"] == "L0.41"


def test_prices_are_written_to_the_tick_not_to_one_decimal():
    """Silver trades in 0.005: the swept level 25.335 and the sweep low 25.31
    must not both read 25.3. The tick comes from the candles when the manifest
    names none; a quarter-point tick writes two decimals."""
    out = subprocess.run(["node", "-e", f"""
const R = require({json.dumps(str(TV / "replay.js"))});
const O = require({json.dumps(str(TV / "overlay.js"))});
const si = [{{ open: 25.33, high: 25.335, low: 25.31, close: 25.33 }}, {{ open: 25.3, high: 25.4, low: 25.3, close: 25.4 }}];
const es = [{{ open: 5927.5, high: 5931.25, low: 5920, close: 5921.75 }}];
const t = R.inferTick(si);
console.log(JSON.stringify({{ si: [O.fmtPx(25.335, t), O.fmtPx(25.31, t)], es: O.fmtPx(5931.25, R.inferTick(es)),
  q: O.fmtPx(5931.25, 0.25), d: [O.tickDecimals(0.25), O.tickDecimals(0.005), O.tickDecimals(1), O.tickDecimals(0.1)],
  empty: R.inferTick([]) }}));
"""], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    r = json.loads(out.stdout.strip().splitlines()[-1])
    assert r["si"] == ["25.335", "25.310"]
    assert r["es"] == "5931.25" and r["q"] == "5931.25"
    assert r["d"] == [2, 3, 0, 1] and r["empty"] == 1


def test_structure_points_fold_from_records_and_snapshots():
    """ms.tier / ms.taken / snap.ms upsert one point per id (timeframe, side,
    extreme bar): a promotion raises the tier, a taking stamps taken_ts, and a
    snapshot seeds points the window opened after."""
    out = run_js("""
const st = new R.ReplayState();
st.reset({ b: 100, levels: { epoch: 0, levels: [] }, dev: [], script: null,
           ms: [{ id: "M:1m:H:40", tf: "1m", side: "high", price: 10, ts: 40, tier: 2, label: "LTH", kind: "htf", taken_ts: null }] });
const rec = (k, b, v, o) => ({ k, b, t: b, tf: "1m", q: 0, run: v.id, o, v });
st.apply(rec("ms.tier", 160, { id: "M:1m:H:100", tf: "1m", side: "high", price: 12, ts: 100, tier: 0, label: "STH", kind: "swing", taken_ts: null }, "st"));
st.apply(rec("ms.tier", 280, { id: "M:1m:H:100", tf: "1m", side: "high", price: 12, ts: 100, tier: 1, label: "ITH", kind: "swing", taken_ts: null }, "promote"));
st.apply(rec("ms.tier", 300, { id: "M:5m:L:0", tf: "5m", side: "low", price: 8, ts: 0, tier: 1, label: "ITL", kind: "rebalanced", taken_ts: null }, "promote"));
st.apply(rec("ms.taken", 340, { id: "M:1m:H:40", tf: "1m", side: "high", price: 10, ts: 40, tier: 2, label: "LTH", kind: "htf", taken_ts: 340 }, "taken"));
const pts = [...st.ms.values()];
console.log(JSON.stringify({
  n: st.ms.size,
  ith: st.ms.get("M:1m:H:100").label,
  lthTaken: st.ms.get("M:1m:H:40").taken_ts,
  vis1m_it: R.msVisible(pts, 60, R.MS_MIN_TIER.it).map((p) => p.id),
  vis1m_lt: R.msVisible(pts, 60, R.MS_MIN_TIER.lt).map((p) => p.id),
  vis5m: R.msVisible(pts, 300, 0).map((p) => p.id),
  quiet: R.QUIET_KINDS.has("ms.tier") && R.QUIET_KINDS.has("ms.taken") && R.QUIET_KINDS.has("snap.ms"),
}));
""")
    assert out == {"n": 3, "ith": "ITH", "lthTaken": 340,
                   "vis1m_it": ["M:1m:H:40", "M:1m:H:100"], "vis1m_lt": ["M:1m:H:40"],
                   "vis5m": ["M:5m:L:0"], "quiet": True}


def test_structure_toggle_cycles_and_rides_the_frame_link():
    out = run_js("""
const seq = [null]; let m = null; for (let i = 0; i < 4; i++) { m = R.nextMs(m); seq.push(m); }
const q = R.frameQuery({ asset: "xyz:CL", b: 1784276880, tf: 60, ms: "lt" });
console.log(JSON.stringify({ seq, q, back: R.parseFrame(new URLSearchParams(q)).ms, bad: R.parseMs("zz") }));
""")
    assert out == {"seq": [None, "it", "st", "lt", None], "q": "asset=xyz:CL&b=1784276880&ms=lt",
                   "back": "lt", "bad": None}


def test_markers_toggle_keeps_only_trade_markers_and_rides_the_frame_link():
    """mk=off drops sweep arrows, trigger and re-entry dots from the series
    markers; trade fill / exit markers stay."""
    out = run_js("""
const O = require(require("path").join(require("path").dirname(require.resolve(""" + json.dumps(str(TV / "replay.js")) + """)), "overlay.js"));
const st = { sweeps: new Map([["S1", { id: "S1", dir: "bull", b: 10, extreme_ts: 10, script: "tracked", magnitude_atr: 1 }]]),
             devs: new Map([["D1", { id: "D1", dir: "bull", trigger: { b: 12, model: "m1" } }]]),
             trades: new Map([["T1", { id: "T1", direction: "bull", filled_b: 13, closed_b: 20, reason: "tp", result: "win", r_pnl: 2.75 }]]),
             watches: new Map([["W1", { id: "W1", fire: { b: 15 } }]]) };
const all = O.buildReplayMarkers(st, 100, (b) => b).map((m) => m.text);
const plain = O.buildReplayMarkers(st, 100, (b) => b, new Set(), { tradesOnly: true }).map((m) => m.text);
const q = R.frameQuery({ asset: "xyz:CL", b: 1784276880, mk: "off" });
console.log(JSON.stringify({ all: all.length, plain, q, back: R.parseFrame(new URLSearchParams(q)).mk,
                             dflt: R.parseFrame(new URLSearchParams("asset=xyz:CL")).mk }));
""")
    assert out == {"all": 5, "plain": ["fill", "tp +2.8R"], "q": "asset=xyz:CL&b=1784276880&mk=off",
                   "back": "off", "dflt": None}


# A scripted setup, sweep to placed plan: a bear
# sweep of swing high 4506.75 to 4507.75, the 1m swing low 4506.00 that
# launched the run broken by the next close at 4504.00.
SETUP_RECS = [
    {"k": "plan.sweep", "n": "sweep", "b": 1625594460, "t": 1625594460, "tf": "1m", "run": "D5", "o": "watching",
     "v": {"dir": "bear", "extreme_price": 4507.75, "extreme_ts": 1625594400, "level_id": 310, "level_price": 4506.75,
           "level_sig": 3.0, "level_source": "swing_high", "mss_level": 4506.0, "mss_ts": 1625594280,
           "start_ts": 1625594400, "tf": "1m"}},
    {"k": "plan.break", "n": "break", "b": 1625594460, "t": 1625594460, "tf": "1m", "run": "D5", "o": "accepted",
     "v": {"break_level": 4506.0, "break_ts": 1625594460, "close": 4504.0, "swept_level": 4506.75, "swing_ts": 1625594280}},
    {"k": "plan.gap", "n": "gap", "b": 1625594520, "t": 1625594520, "tf": "1m", "run": "D5", "o": "plan_placed",
     "v": {"entry": 4506.0, "far": 4505.5, "gap_id": 77, "min_rr": 2.0, "near": 4506.0, "opp_id": "plan_ES_5",
           "stop": 4507.75, "target": 4500.5}},
    {"k": "plan.sweep", "n": "sweep", "b": 1625594700, "t": 1625594700, "tf": "1m", "run": "D6", "o": "watching",
     "v": {"dir": "bull", "extreme_price": 4499.0, "extreme_ts": 1625594640, "level_id": 316, "level_price": 4500.0,
           "level_sig": 3.0, "level_source": "session_low", "mss_level": 4502.5, "mss_ts": 1625594580,
           "start_ts": 1625594640, "tf": "1m"}},
]


# A setup whose launch swing breaks bars after the sweep (D5's sweep and
# break share a bar): swing low 4510.00 at 1625594880, named by the plan.sweep
# at 1625595000, broken by the 1625595180 close at 4508.50.
SPLIT = [
    {"k": "plan.sweep", "n": "sweep", "b": 1625595000, "t": 1625595000, "tf": "1m", "run": "D15", "o": "watching",
     "v": {"dir": "bear", "extreme_price": 4513.0, "extreme_ts": 1625594940, "level_id": 320, "level_price": 4512.0,
           "level_sig": 3.0, "level_source": "swing_high", "mss_level": 4510.0, "mss_ts": 1625594880,
           "start_ts": 1625594940, "tf": "1m"}},
    {"k": "plan.break", "n": "break", "b": 1625595180, "t": 1625595180, "tf": "1m", "run": "D15", "o": "accepted",
     "v": {"break_level": 4510.0, "break_ts": 1625595180, "close": 4508.5, "swept_level": 4512.0, "swing_ts": 1625594880}},
]


def test_plan_mss_dev_is_found_from_the_sweep_the_dev_and_the_trade():
    """The MSS layer follows whatever is selected on a scripted setup's path: the
    sweep (matched through the plan.sweep record, once the clock has reached
    it), the dev, or the opportunity that is the trade's run."""
    out = run_js(f"""
const own = {json.dumps(SETUP_RECS)};
const st = (b) => R.foldTo(null, own, b, {{}}).state;
const S = "S0.310.1m.1625594400";
console.log(JSON.stringify({{ sweepEarly: R.setupDevOf(st(1625594400), S, own, 1625594400),
  sweep: R.setupDevOf(st(1625594460), S, own, 1625594460), opp: R.setupDevOf(st(1625594520), "Oplan_ES_5", own, 1625594520),
  oppEarly: R.setupDevOf(st(1625594460), "Oplan_ES_5", own, 1625594460), dev: R.setupDevOf(st(1625594460), "D5", own, 1625594460),
  level: R.setupDevOf(st(1625594520), "L0.310", own, 1625594520), other: R.setupDevOf(st(1625594520), "S0.1.1m.1625594400", own, 1625594520),
  none: R.setupDevOf(st(1625594520), null, own, 1625594520) }}));
""")
    assert out["sweepEarly"] is None
    assert out["sweep"] == "D5" and out["opp"] == "D5" and out["dev"] == "D5"
    assert out["oppEarly"] is None and out["level"] is None and out["other"] is None and out["none"] is None


def test_plan_mss_exists_only_from_the_bar_that_names_it():
    """No lookahead: before the record that first names the level the dev has
    no MSS (the clock on the launch swing's own bar, or on the sweep bar);
    from there to the break bar it is unbroken; from the break bar on it
    carries the break bar and the close."""
    out = run_js(f"""
const a = {json.dumps(SETUP_RECS)}, b = {json.dumps(SPLIT)};
console.log(JSON.stringify({{
  a1: R.setupMss(a, "D5", 1625594220), a2: R.setupMss(a, "D5", 1625594400),
  a3: R.setupMss(a, "D5", 1625594460), a4: R.setupMss(a, "D5", 1625594520),
  b1: R.setupMss(b, "D15", 1625594940), b2: R.setupMss(b, "D15", 1625595000), b3: R.setupMss(b, "D15", 1625595120),
  b4: R.setupMss(b, "D15", 1625595180), open: R.setupMss(a, "D6", 1625594700), absent: R.setupMss(a, "D9", 1625594700) }}));
""")
    broken = {"dev": "D5", "dir": "bear", "tf": "1m", "price": 4506.0, "swing_ts": 1625594280,
              "break_ts": 1625594460, "close": 4504.0}
    assert out["a1"] is None and out["a2"] is None
    assert out["a3"] == broken and out["a4"] == broken
    assert out["b1"] is None
    for k in ("b2", "b3"):
        assert out[k]["price"] == 4510.0 and out[k]["swing_ts"] == 1625594880
        assert out[k]["break_ts"] is None and out[k]["close"] is None
    assert out["b4"]["break_ts"] == 1625595180 and out["b4"]["close"] == 4508.5
    assert out["open"]["break_ts"] is None and out["open"]["dir"] == "bull" and out["absent"] is None


def _mss_draw(recs: list, dev: str, clock: int, hover: bool = False) -> dict:
    """Run ReplayOverlay._mssDraw on a recording canvas (10 px per minute,
    the clock bar at x = (clock - 1625593800) / 6) and report what it drew."""
    js = f"""
const R = require({json.dumps(str(TV / "replay.js"))});
const O = require({json.dumps(str(TV / "overlay.js"))});
const recs = {json.dumps(recs)}, clock = {clock};
const ov = new O.ReplayOverlay();
const X = (t) => (t - 1625593800) / 6;
ov._x = (t) => t == null ? null : X(t); ov._y = (p) => p == null ? null : 5000 - 10 * p; ov._half = () => 4;
ov.clock = clock; ov.tick = 0.25; ov.mss = R.setupMss(recs, {json.dumps(dev)}, clock);
if ({json.dumps(hover)} && ov.mss) ov.hoverId = O.MSS_HIT + ov.mss.dev;
const xs = [], texts = [], dashes = [];
let arcs = 0, fills = 0;
const ctx = {{ save() {{}}, restore() {{}}, beginPath() {{}}, closePath() {{}}, stroke() {{}},
  fill() {{ fills++; }}, setLineDash(d) {{ if (d && d.length) dashes.push(d); }},
  moveTo(x) {{ xs.push(x); }}, lineTo(x) {{ xs.push(x); }}, arc(x) {{ xs.push(x); arcs++; }},
  fillRect(x, y, w) {{ xs.push(x, x + w); }}, fillText(t, x) {{ texts.push(t); }},
  measureText(t) {{ return {{ width: 6 * t.length }}; }} }};
ov._mssDraw(ctx, {{ width: 4000, height: 800 }}, ov.mss);
console.log(JSON.stringify({{ drawn: xs.length > 0, maxX: xs.length ? Math.max(...xs) : null, clockX: X(clock) + 4,
  breakX: ov.mss && ov.mss.break_ts != null ? X(ov.mss.break_ts) : null, arcs, texts, dashed: dashes.length > 0, hits: ov.hits.length }}));
"""
    out = subprocess.run(["node", "-e", js], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


def test_plan_mss_draws_nothing_right_of_the_clock_at_every_clock_position():
    """Before the level is named nothing is drawn; while unbroken a dashed
    line runs from the swing to the clock bar, with no break mark; once
    broken a solid line ends at the break bar with its tick. Nothing lands
    right of the clock bar, and no text is drawn unless hovered."""
    for clock in (1625594220, 1625594400):
        r = _mss_draw(SETUP_RECS, "D5", clock)
        assert not r["drawn"] and r["hits"] == 0, clock
    r = _mss_draw(SPLIT, "D15", 1625595120)   # named, not broken
    assert r["drawn"] and r["dashed"] and r["maxX"] <= r["clockX"] + 0.5 and r["texts"] == []
    assert r["breakX"] is None and r["arcs"] == 1
    for clock in (1625594460, 1625594520):          # broken on 1625594460
        r = _mss_draw(SETUP_RECS, "D5", clock)
        assert r["drawn"] and not r["dashed"] and r["texts"] == [], clock
        assert r["maxX"] <= min(r["clockX"], r["breakX"] + 4) + 0.5, clock
    r = _mss_draw(SPLIT, "D15", 1625595180)
    assert r["drawn"] and not r["dashed"] and r["maxX"] <= r["clockX"] + 0.5


def test_plan_mss_tag_shows_only_on_hover_and_is_short():
    r = _mss_draw(SETUP_RECS, "D5", 1625594520, hover=True)
    assert r["texts"] == ["MSS 4506.00 broken"]
    r = _mss_draw(SPLIT, "D15", 1625595120, hover=True)
    assert r["texts"] == ["MSS 4510.00"]


def test_plan_mss_layer_is_not_behind_a_level_family_toggle():
    """The overlay draws the MSS layer on every frame, next to the trigger
    sweep, not inside a layer or family switch."""
    src = (TV / "overlay.js").read_text()
    draw = src[src.index("  _draw(ctx, size) {"):src.index("  _seg(ctx")]
    line = next(l for l in draw.splitlines() if "_mssDraw" in l)
    assert line.strip() == "for (const m of this.mssList || []) this._mssDraw(ctx, size, m);"
    app = (TV / "replay.js").read_text()
    assert "this.overlay.mssList = [this._mssGeom()].filter(Boolean);" in app
    assert "this.overlay.mssList = this.plays.map((k) => this._mssGeomOf(k)).filter(Boolean);" in app


def test_trigger_sweep_of_a_plan_trade_whose_records_carry_no_parent():
    """A script may write its own setup records (plan.sweep / plan.break / plan.gap) and no
    `p`: the trade's run and its dev link to nothing. The plan.sweep still names
    its sweep (level_id, tf, start_ts) and the plan.gap its opportunity
    (opp_id), so selecting the trade draws the sweep and its swept level."""
    out = subprocess.run(["node", "-e", f"""
const R = require({json.dumps(str(TV / "replay.js"))});
const recs = [
  {{ k: "lv.birth", b: 1792862700, t: 1792862700, tf: "5m", run: "L0.210",
     v: {{ lid: 210, price: 6499.4, side: "BSL", source: "swing_high", list: "5m", ltf: "5m", lts: 1792860900, sig: 1.0 }} }},
  {{ k: "sw.final", b: 1792909200, t: 1792908900, tf: "5m", run: "S0.210.5m.1792908300", p: "L0.210", o: "held",
     v: {{ dir: "bear", extreme_price: 6508.4, extreme_ts: 1792908600, level_id: 210, level_price: 6499.4,
          level_source: "swing_high", start_ts: 1792908300, tf: "5m", magnitude_atr: 2.13 }} }},
  {{ k: "plan.sweep", b: 1792909200, t: 1792908900, tf: "5m", run: "D7", o: "watching",
     v: {{ dir: "bear", tf: "5m", level_id: 210, level_price: 6499.4, level_source: "swing_high", level_sig: 3.0,
          extreme_price: 6508.4, extreme_ts: 1792908600, start_ts: 1792908300, mss_level: 6498.1, mss_ts: 1792908000 }} }},
  {{ k: "plan.break", b: 1792911000, t: 1792910700, tf: "5m", run: "D7", o: "accepted",
     v: {{ break_level: 6498.1, break_ts: 1792910700, close: 6497.9, swept_level: 6499.4, swing_ts: 1792908000 }} }},
  {{ k: "plan.gap", b: 1792911000, t: 1792910700, tf: "5m", run: "D7", o: "plan_placed",
     v: {{ entry: 6504.3, far: 6503.2, near: 6504.3, stop: 6508.4, target: 6495.2, opp_id: "plan_xyz:SP500_7" }} }},
  {{ k: "adm.result", b: 1792911000, t: 1792910700, tf: "5m", run: "Oplan_xyz:SP500_7", o: "take",
     v: {{ decision: "take", entry: 6504.3, stop: 6508.4, tp: 6495.2 }} }},
];
const st = R.foldTo({{ b: 1792862700, levels: [] }}, recs, 1792911000, {{}}).state;
const O = "Oplan_xyz:SP500_7", S = R.triggerSweep(st, O);
const g = R.sweepGeom(st, S, recs, 1792911000);
console.log(JSON.stringify({{ opp: S, dev: R.triggerSweep(st, "D7"), chain: st.chain(O), price: g.price, level: g.level }}));
"""], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    o = json.loads(out.stdout.strip().splitlines()[-1])
    S = "S0.210.5m.1792908300"
    assert o["opp"] == S and o["dev"] == S
    assert o["chain"] == ["D7", S, "L0.210"]
    assert o["price"] == 6499.4 and o["level"] == "L0.210"


def test_a_setup_has_one_colour_from_its_trade_and_its_dev():
    """Every piece of one setup (its sweep, FVG, entry line, entry/stop/target
    chips) wears one colour: the trade's run and its dev resolve to the same
    setup, the next setup drawn gets another colour even when its number is a
    palette length away (D15505 and D7 were both cyan), a bare level
    belongs to none."""
    out = subprocess.run(["node", "-e", f"""
const R = require({json.dumps(str(TV / "replay.js"))});
const O = require({json.dumps(str(TV / "overlay.js"))});
const recs = [
  {{ k: "plan.gap", b: 100, t: 100, tf: "5m", run: "D7", o: "plan_placed", v: {{ opp_id: "plan_xyz:SP500_7" }} }},
  {{ k: "adm.result", b: 100, t: 100, tf: "5m", run: "Oplan_xyz:SP500_7", o: "take", v: {{ decision: "take" }} }},
];
const st = R.foldTo({{ b: 100, levels: [] }}, recs, 100, {{}}).state;
const pal = O.setupPalette();
const c = (id) => pal(O.setupKeyOf(st, id));
console.log(JSON.stringify({{ trade: c("Oplan_xyz:SP500_7"), dev: c("D7"), next: c("D12"),
  level: O.setupKeyOf(st, "L0.210"), red: O.SETUP_COLORS.includes(O.OV.loss) || O.SETUP_COLORS.includes(O.OV.win) }}));
"""], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    o = json.loads(out.stdout.strip().splitlines()[-1])
    assert o["trade"] == o["dev"] and o["trade"] is not None
    assert o["next"] != o["dev"]
    assert o["level"] is None and o["red"] is False


# One scripted play from sweep to a stopped trade, beside a second
# play D8 that swept another level and never got a gap.
PLAY_RECS = """[
  {"k":"plan.sweep","n":"sweep","b":1792909200,"t":1792908900,"tf":"5m","run":"D7","o":"watching","v":{"dir":"bear","extreme_price":6508.4,"extreme_ts":1792908600,"level_id":210,"level_price":6499.4,"level_sig":3.0,"level_source":"swing_high","mss_level":6498.1,"mss_ts":1792908000,"start_ts":1792908300,"tf":"5m"}},
  {"k":"plan.sweep","n":"sweep","b":1792909800,"t":1792909740,"tf":"1m","run":"D8","o":"watching","v":{"dir":"bear","extreme_price":6504.6,"extreme_ts":1792909740,"level_id":215,"level_price":6501.8,"level_source":"swing_high","start_ts":1792909740,"tf":"1m"}},
  {"k":"plan.break","n":"break","b":1792911000,"t":1792910700,"tf":"5m","run":"D7","o":"accepted","v":{"break_level":6498.1,"break_ts":1792910700,"close":6497.9,"swept_level":6499.4,"swing_ts":1792908000}},
  {"k":"plan.gap","n":"gap","b":1792911000,"t":1792910700,"tf":"5m","run":"D7","o":"plan_placed","v":{"entry":6504.3,"far":6503.2,"near":6504.3,"opp_id":"plan_xyz:SP500_7","stop":6508.4,"target":6495.2}},
  {"k":"adm.result","n":"take","b":1792911000,"t":1792910700,"tf":"5m","run":"Oplan_xyz:SP500_7","o":"take","v":{"decision":"take","entry":6504.3,"stop":6508.4,"tp":6495.2}},
  {"k":"book.entry_placed","n":"take","b":1792911000,"tf":"1m","run":"Oplan_xyz:SP500_7","v":{"direction":"bear","entry":6504.3,"stop":6508.4,"tp":6495.2}},
  {"k":"book.entry_filled","n":"x_book","b":1792911300,"tf":"1m","run":"Oplan_xyz:SP500_7","v":{"direction":"bear","entry":6504.3,"price":6504.3,"stop":6508.4,"tp":6495.2}},
  {"k":"book.closed","n":"exit","b":1792916040,"tf":"1m","run":"Oplan_xyz:SP500_7","v":{"r_pnl":-1.2,"reason":"stop","result":"loss"}}
]"""


def _play_js(body: str):
    out = subprocess.run(["node", "-e", f"""
const R = require({json.dumps(str(TV / "replay.js"))});
const recs = {PLAY_RECS};
const at = (b) => R.foldTo({{ b: 1792900800, levels: [] }}, recs, b, {{}}).state;
{body}
"""], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


def test_a_trade_link_names_its_play_by_the_dev_once_folded():
    """A decision link carries play=O<trade>; the fold links the trade to its
    dev through the gap's opp_id, so the play is keyed by D7 from then on.
    Before the gap bar the trade has no dev and keys itself."""
    o = _play_js("""
const st = at(1792911000), early = at(1792909800);
console.log(JSON.stringify({ key: R.playKey(st, "Oplan_xyz:SP500_7"), dev: R.playKey(st, "D7"),
  early: R.playKey(early, "Oplan_xyz:SP500_7"), level: R.playKey(st, "L0.210") }));
""")
    assert o == {"key": "D7", "dev": "D7", "early": "Oplan_xyz:SP500_7", "level": None}


def test_play_members_are_its_sweep_level_and_trade_and_nothing_else():
    """Focus draws a play's members: the dev, the sweep it grew from (run id
    from level, tf and start), the swept level and the trade. The other play's
    dev and sweep are not members. A dev the fold does not hold (another day's
    window) gets the same members from its own records."""
    o = _play_js("""
const st = at(1792911600);
const devRecs = recs.filter((r) => r.run === "D7");
const empty = R.foldTo({ b: 1792920800, levels: [] }, [], 1792920800, {}).state;
console.log(JSON.stringify({ m: [...R.playMembers(st, "D7")].sort(),
  cold: [...R.playMembers(empty, "D7", devRecs)].sort() }));
""")
    want = sorted(["D7", "Oplan_xyz:SP500_7", "S0.210.5m.1792908300", "L0.210"])
    assert o["m"] == want
    assert o["cold"] == want


def test_plays_list_ranks_open_trades_first_and_drops_finished_ones():
    """The plays list at the fill bar: the filled trade ranks above the play
    still watching. After the stop, the play stays listed as finished for the
    span, then leaves the list unless it is focused."""
    o = _play_js("""
const row = (p) => [p.key, p.stage.label, p.stage.rank, p.recent];
const fill = R.playsAt(at(1792911300), 1792911300, 9000).map(row);
const after = R.playsAt(at(1792916100), 1792916100, 9000).map(row);
const gone = R.playsAt(at(1792930800), 1792930800, 9000).map((p) => p.key);
const kept = R.playsAt(at(1792930800), 1792930800, 9000, ["D7"]).map((p) => p.key);
console.log(JSON.stringify({ fill, after, gone, kept }));
""")
    assert o["fill"] == [["D7", "filled", 0, False], ["D8", "watching", 3, False]]
    assert o["after"][-1] == ["D7", "stop -1.20R", 4, True]
    assert o["gone"] == ["D8"]
    assert o["kept"] == ["D8", "D7"]


def test_frame_link_carries_the_focused_plays():
    o = _play_js("""
const q = R.frameQuery({ trace: "56794e476b", asset: "xyz:SP500", b: 1792911000, run: null, n: null, tf: 300,
  play: "D7,D15505", focus: null, mock: false });
const off = R.frameQuery({ asset: "xyz:SP500", b: 1, tf: 60, play: "D7", focus: "off" });
const back = R.parseFrame(new URLSearchParams(q)), none = R.parseFrame(new URLSearchParams("b=1"));
console.log(JSON.stringify({ q, off, play: back.play, focus: back.focus, none: none.play,
  offBack: R.parseFrame(new URLSearchParams(off)).focus }));
""")
    assert o["q"] == "trace=56794e476b&asset=xyz:SP500&b=1792911000&tf=300&play=D7,D15505"
    assert o["off"].endswith("&play=D7&focus=off")
    assert o["play"] == ["D7", "D15505"] and o["focus"] is None
    assert o["none"] == [] and o["offBack"] == "off"


def test_a_crafted_play_key_in_the_link_is_dropped():
    """?play= keys are rendered into the focus panel's attributes; a link can only carry
    run ids (Dv2_xyz:SP500_12, L101, CX7), never markup (2026-11-30 security review)."""
    out = run_js("""
const evil = "D1'><img src=x onerror=alert(1)>";
const back = R.parseFrame(new URLSearchParams("play=Dv2_xyz:SP500_12,L101," + encodeURIComponent(evil) + ",CX7"));
console.log(JSON.stringify({ play: back.play }));
""")
    assert out["play"] == ["Dv2_xyz:SP500_12", "L101", "CX7"]
