"""Tests for dashboard.html's ?bt= deep-link parser and the fill-lens fallback
order, run under node.

The dashboard has no JS test harness; these tests lift `parseBtSpec` and
`resolveFill` verbatim out of dashboard.html and execute them with node so the
grammar the page accepts, and the order it picks a fill lens in, are pinned.
Skipped when node is not on PATH.

Strictness: a shared ?bt= link must pin the run. parseBtSpec
requires all three axes (strategy×fill×dataset, none `?`) and returns
{error} otherwise — the page shows that error and seeds nothing from the
link. Filling a missing axis from the browser's own
state would run a setup the link never named. Dates stay optional in the grammar (the uid's own
`?..to` forms); an open bound is taken from the local data range and said so.
resolveFill is unchanged: in-UI pin resolution (explicit > link > pin >
default) is for interactive use; strictness applies to the ?bt= parse.
"""
from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard.html"

pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="node not on PATH")


def _parse_bt_spec_source() -> str:
    src = DASHBOARD.read_text()
    m = re.search(r"function parseBtSpec\(raw\) \{.*?\n\}\n", src, re.S)
    assert m, "parseBtSpec not found in dashboard.html"
    return m.group(0)


def _parse(raw: str | None):
    js = _parse_bt_spec_source() + f"\nconsole.log(JSON.stringify(parseBtSpec({json.dumps(raw)})));\n"
    out = subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True)
    return json.loads(out.stdout.strip())


def _resolve_fill_source() -> str:
    src = DASHBOARD.read_text()
    m = re.search(r"function resolveFill\(urlFill, stored, pin, def\) \{.*?\n\}\n", src, re.S)
    assert m, "resolveFill not found in dashboard.html"
    return m.group(0)


def _resolve(url_fill, stored, pin, default="market_hybrid_a.toml"):
    args = ", ".join(json.dumps(a) for a in (url_fill, stored, pin, default))
    js = _resolve_fill_source() + f"\nconsole.log(JSON.stringify(resolveFill({args})));\n"
    out = subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True)
    return json.loads(out.stdout.strip())


def test_three_axes_with_dates():
    assert _parse("trend/trend_scan×exec_lens×live@2026-03-15..2026-08-25") == {
        "strategy": "trend/trend_scan.toml",
        "fill": "exec_lens.toml",
        "dataset": "live.toml",
        "from": "2026-03-15",
        "to": "2026-08-25",
    }


def test_archive_link_round_trips_the_server_uid():
    """The uid the server stamps on the legs archive run parses back whole."""
    assert _parse("legs/leg_nq×open_1m×vendor_full@2019-09-01..2021-08-01") == {
        "strategy": "legs/leg_nq.toml",
        "fill": "open_1m.toml",
        "dataset": "vendor_full.toml",
        "from": "2019-09-01",
        "to": "2021-08-01",
    }


def test_two_axes_is_an_error_not_a_partial_seed():
    """The hand-trimmed link that used to seed strategy+fill and take the
    dataset from the browser: rejected, with the count in the message."""
    assert _parse("rfam/osc_es×open_1m@2025-08-13..2026-08-13") == {
        "error": "2 of 3 axes given (want strategy×fill×dataset)",
    }
    assert _parse("trend-v2/trend_v2") == {
        "error": "1 of 3 axes given (want strategy×fill×dataset)",
    }
    assert _parse("a×b×c×d") == {"error": "4 of 3 axes given (want strategy×fill×dataset)"}


def test_question_mark_axis_is_an_error():
    assert _parse("?×exec_lens×?@?..2026-01-01") == {"error": "unspecified strategy, dataset axis"}
    assert _parse("trend/trend_scan×?×live") == {"error": "unspecified fill axis"}
    assert _parse("a××c") == {"error": "unspecified fill axis"}
    assert _parse("?×?×?") == {"error": "unspecified strategy, fill, dataset axis"}


def test_dates_stay_optional():
    """Axes-only and half-open windows parse; the page notes the open bound."""
    assert _parse("trend/trend_scan×exec_lens×live") == {
        "strategy": "trend/trend_scan.toml", "fill": "exec_lens.toml",
        "dataset": "live.toml", "from": None, "to": None,
    }
    assert _parse("trend/trend_scan×exec_lens×live@?..2026-01-01") == {
        "strategy": "trend/trend_scan.toml", "fill": "exec_lens.toml",
        "dataset": "live.toml", "from": None, "to": "2026-01-01",
    }
    assert _parse("trend/trend_scan×exec_lens×live@2026-01-01..") == {
        "strategy": "trend/trend_scan.toml", "fill": "exec_lens.toml",
        "dataset": "live.toml", "from": "2026-01-01", "to": None,
    }


def test_bad_date_clause_is_an_error():
    assert _parse("a×b×c@2026-01-01") == {"error": 'bad date clause "@2026-01-01" (want @from..to)'}
    assert _parse("a×b×c@yesterday..today") == {
        "error": 'bad date clause "@yesterday..today" (want @from..to)',
    }


def test_no_value_is_null():
    assert _parse(None) is None
    assert _parse("") is None


# ---- resolveFill: explicit > deep link > preset pin > global default ---------
#
# "Explicit" on the page is the user's own dropdown pick, remembered together
# with the pin it was made under (`stored`); a ?bt= link's lens is passed as
# `urlFill` and outranks everything at load. A legs preset pins open_1m, the
# trend presets pin market_hybrid_a, a hidden reference port may pin nothing.

def test_link_fill_beats_everything():
    r = _resolve("exec_lens.toml", {"fill": "tick.toml", "pin": "open_1m.toml"}, "open_1m.toml")
    assert r == {"fill": "exec_lens.toml", "mode": "link"}


def test_user_pick_under_same_pin_beats_pin():
    """trend_scan → trend_v2 (both pin market_hybrid_a): the user's
    exec_lens pick carries across the pair."""
    stored = {"fill": "exec_lens.toml", "pin": "market_hybrid_a.toml"}
    assert _resolve(None, stored, "market_hybrid_a.toml") == {"fill": "exec_lens.toml", "mode": "user"}


def test_pin_beats_user_pick_made_under_another_pin():
    """trend (pick exec_lens) → legs: the legs pin wins — the mismatch
    the pins exist to prevent."""
    stored = {"fill": "exec_lens.toml", "pin": "market_hybrid_a.toml"}
    assert _resolve(None, stored, "open_1m.toml") == {"fill": "open_1m.toml", "mode": "pin"}


def test_legacy_stored_fill_yields_to_pin_but_holds_on_unpinned():
    """Browsers from before the pins stored a fill on every load, with no pin
    recorded. That reads as a pick made under no pin: any pinned preset
    overrides it, an unpinned preset keeps it."""
    legacy = {"fill": "exec_lens.toml", "pin": None}
    assert _resolve(None, legacy, "open_1m.toml") == {"fill": "open_1m.toml", "mode": "pin"}
    assert _resolve(None, legacy, None) == {"fill": "exec_lens.toml", "mode": "user"}


def test_pin_beats_global_default_and_default_is_last():
    assert _resolve(None, None, "open_1m.toml") == {"fill": "open_1m.toml", "mode": "pin"}
    assert _resolve(None, None, None) == {"fill": "market_hybrid_a.toml", "mode": "default"}
    assert _resolve("", {"fill": "", "pin": None}, None) == {"fill": "market_hybrid_a.toml", "mode": "default"}


# ── Round-trip: leaving for /equity and coming back ─────────────


def _fill_axis_select_source() -> str:
    src = DASHBOARD.read_text()
    m = re.search(r"function fillAxisSelect\(sel, presets, chosen, def\) \{.*?\n\}\n", src, re.S)
    assert m, "fillAxisSelect not found in dashboard.html"
    # The real one touches the DOM to build <option>s; only its RETURN value
    # (which name wins) is under test, so stub the element it writes into.
    return m.group(0).replace(
        "function fillAxisSelect(sel, presets, chosen, def) {",
        "function fillAxisSelect(sel, presets, chosen, def) {\n"
        "  sel = sel || {set innerHTML(v) {}, appendChild() {}};",
    ).replace("document.createElement(\"option\")", "({})")


def _select(names, chosen, default):
    """What the strategy picker resolves to, given the option list it was built with."""
    presets = ", ".join(json.dumps({"name": n}) for n in names)
    js = (_fill_axis_select_source()
          + f"\nconsole.log(JSON.stringify(fillAxisSelect(null, [{presets}],"
            f" {json.dumps(chosen)}, {json.dumps(default)})));\n")
    out = subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True)
    return json.loads(out.stdout.strip())


DEFAULT_STRATEGY = "trend/trend_scan.toml"
PICKER = [DEFAULT_STRATEGY, "legs/osc.toml"]


def test_off_allowlist_strategy_is_coerced_when_absent_from_the_list():
    """The coercion itself: a name the option list lacks falls to the default.

    This is correct in isolation and is why initSources must APPEND a wanted
    off-allowlist preset before calling it, and must not persist a coerced
    value — see the two tests below.
    """
    assert _select(PICKER, "cfam/cfam.toml", DEFAULT_STRATEGY) == DEFAULT_STRATEGY
    assert _select(PICKER, "legs/osc.toml", DEFAULT_STRATEGY) == "legs/osc.toml"


def test_hidden_preset_survives_when_appended_to_the_list():
    """initSources appends the wanted preset (URL's OR the stored one) first.

    Run a hidden preset from a ?bt= link, go to the equity
    page, come back — the picker showed trend instead. The return trip is a
    full page load with no ?bt= (the Equity link carried only ?trader=), so the
    wanted name came from localStorage; the append was gated on the URL spec
    alone, so the stored name was coerced to the default.
    """
    wanted = "cfam/cfam.toml"
    assert _select(PICKER, wanted, DEFAULT_STRATEGY) == DEFAULT_STRATEGY
    assert _select(PICKER + [wanted], wanted, DEFAULT_STRATEGY) == wanted


def test_initsources_rescues_and_guards_the_stored_strategy():
    """The two guards are in the page: append-what-is-wanted, persist-if-honoured.

    Pinned as source text because the failure was silent in both directions —
    the wrong preset was selected AND the stored preference was overwritten
    with it, so even reloading could not get back.
    """
    src = DASHBOARD.read_text()
    assert 'const want = (urlSpec && urlSpec.strategy) || localStorage.getItem("viz.strategy");' in src
    assert "if (selectedStrategy === askedStrategy) {" in src
    assert 'localStorage.setItem("viz.strategy", selectedStrategy);' in src


def test_equity_round_trip_carries_the_setup_in_the_url():
    """Both hops carry ?bt=, so the return does not depend on localStorage."""
    src = DASHBOARD.read_text()
    assert 'document.getElementById("equity-link").addEventListener("click"' in src
    assert 'parts.push("bt=" + encodeURIComponent(currentSpecUid()));' in src
    equity = DASHBOARD.parent / "equity.html"
    esrc = equity.read_text()
    assert 'const BT = new URLSearchParams(location.search).get("bt") || "";' in esrc
    assert "?bt=${encodeURIComponent(BT)}" in esrc


def test_deep_link_dates_survive_the_pending_range_fetch():
    """?bt= dates must not vanish from the URL/inputs while the range loads.

    Opening a deep link, the dates dropped out of the
    address bar and the From/To inputs for a couple of seconds. currentSpecUid
    reads the inputs, which applyDateRange fills only after the async
    /api/backtest/range fetch — and initSources syncs the URL before that.
    """
    src = DASHBOARD.read_text()
    assert 'document.getElementById("bt-from").value || (urlDates && urlDates.from)' in src
    assert 'document.getElementById("bt-to").value || (urlDates && urlDates.to)' in src
    # And the inputs are painted from the link before the fetch is awaited.
    m = re.search(r"applyMaxHist\(\);  // reflect the restored checkbox.*?const r = await refreshBacktestTo\(\);", src, re.S)
    assert m and "urlDates" in m.group(0)


def test_instance_selection_links_and_legacy_keys():
    src = DASHBOARD.read_text()
    key_fn = re.search(r"function keyOf\(t\) \{[^\n]+", src).group(0)
    sync_fn = re.search(r"function syncUrl\(\) \{.*?\n\}", src, re.S).group(0)
    spec = re.search(r"const _TOKEN = .*?\nconst _SPEC = .*?;", src, re.S).group(0)
    js = '''const assert=require('assert');
const TRADERS=[{key:'trend',default:true},{key:'plain',aliases:['old']},{key:'peer-demo'}];
let location={pathname:'/',search:'?trader=old'}; const _SEG='';
''' + spec + '''
assert.equal(_SPEC.key,'plain');
const TRADER='peer-demo', IS_CHARTLESS=true, HAS_BACKTEST=false, source='live';
const selectedTradeParam='copier-peer-demo:77', urlTradeConsumed=true;
const URL_QS=new URLSearchParams('?trader=peer-demo');
let rewritten; const history={replaceState:(a,b,url)=>rewritten=url};
''' + sync_fn + key_fn + '''
syncUrl();
assert.equal(rewritten,'/?trader=peer-demo&trade=copier-peer-demo:77');
assert.equal(keyOf({record_id:'peer:77',entry_epoch:1,asset:'MNQ'}),'peer:77');
assert.notEqual(keyOf({record_id:'original:77'}),keyOf({record_id:'peer:77'}));
'''
    subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True)
    assert 'allTrades.find(x => `${x.entry_epoch}-${x.asset}` === want)' in src


def test_asset_subset_rides_on_the_dataset_token():
    """`dataset[A,B]` names the assets a run kept; the dataset axis itself is
    the token without the suffix. An empty list is refused."""
    got = _parse("legs/osc×open_1m×live[ES,xyz:CL]@2026-06-01..2026-07-31")
    assert got == {
        "strategy": "legs/osc.toml", "fill": "open_1m.toml", "dataset": "live.toml",
        "assets": ["ES", "xyz:CL"], "from": "2026-06-01", "to": "2026-07-31",
    }
    assert "assets" not in _parse("legs/osc×open_1m×live")
    assert "error" in _parse("legs/osc×open_1m×live[]")


EQUITY = DASHBOARD.parent / "equity.html"


def _sizing(expr: str):
    """Evaluate `expr` with equity.html's sizeOrder and simulateAccount in scope."""
    src = EQUITY.read_text()
    fns = []
    for name in ("sizeOrder", "simulateAccount"):
        m = re.search(rf"function {name}\(.*?\n\}}\n", src, re.S)
        assert m, f"{name} not found in equity.html"
        fns.append(m.group(0))
    js = "\n".join(fns) + f"\nconsole.log(JSON.stringify({expr}));\n"
    out = subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True)
    return json.loads(out.stdout.strip())


_SPEC = "{point_value: 20, round_turn: 5.76, micro: {point_value: 2, round_turn: 1.9}}"


def test_size_order_follows_the_engine_rule():
    """The cases of backtest-engine account.rs: whole contracts rounded down,
    too wide = no order, full_first falls back to the micro only when one
    full contract is over the budget."""
    assert _sizing(f'sizeOrder({_SPEC}, 5, 250, "full")') == {"n": 2, "micro": False}
    assert _sizing(f'sizeOrder({_SPEC}, 12.5, 250, "full")') == {"n": 1, "micro": False}
    assert _sizing(f'sizeOrder({_SPEC}, 13, 250, "full")') is None
    assert _sizing(f'sizeOrder({_SPEC}, 5, 250, "full_first")') == {"n": 2, "micro": False}
    assert _sizing(f'sizeOrder({_SPEC}, 30, 250, "full_first")') == {"n": 4, "micro": True}
    assert _sizing(f'sizeOrder({_SPEC}, 200, 250, "full_first")') is None
    assert _sizing(f'sizeOrder({_SPEC}, 5, 250, "micro")') == {"n": 25, "micro": True}
    assert _sizing('sizeOrder({point_value: 20, round_turn: 5.76, micro: null}, 5, 250, "micro")') is None


def test_simulate_account_dollars_and_compounding():
    """Dollars are gross R at the contract count less the round turn per
    contract. In pct mode the budget follows the balance realized at the open:
    a trade opened while another is still open does not see its result."""
    trades = ("[{asset: 'X', open: 10, close: 20, risk: 5, gross_r: 1},"
              " {asset: 'X', open: 15, close: 30, risk: 5, gross_r: 1},"
              " {asset: 'X', open: 40, close: 50, risk: 5, gross_r: -1}]")
    fixed = _sizing(f"simulateAccount({trades}, {{X: {_SPEC}}}, "
                    "{size: 10000, mode: 'fixed', risk: 250, products: 'full'})")
    # 2 contracts each: +200 - 11.52, twice, then -200 - 11.52.
    assert [r["n"] for r in fixed["rows"]] == [2, 2, 2]
    assert fixed["final"] == pytest.approx(10000 + 188.48 * 2 - 211.52)
    assert [p["time"] for p in fixed["curve"]] == [20, 30, 50]
    pct = _sizing(f"simulateAccount({trades}, {{X: {_SPEC}}}, "
                  "{size: 10000, mode: 'pct', risk: 3, products: 'full'})")
    # 3% of 10000 = $300 = 3 contracts for the first two (the second opens
    # before the first closes); the third sees 10000 + 2 * (300 - 17.28).
    assert [r["n"] for r in pct["rows"]] == [3, 3, 3]
    assert pct["rows"][2]["budget"] == pytest.approx((10000 + 2 * 282.72) * 0.03)
    small = _sizing(f"simulateAccount({trades}, {{X: {_SPEC}}}, "
                    "{size: 10000, mode: 'fixed', risk: 50, products: 'full'})")
    assert small["tooWide"] == 3 and small["curve"] == [] and small["final"] == 10000
