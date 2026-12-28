// ════════════════════════════════════════════════════════════════════════════
// replay.js: backtest replay transport and the trace state fold for /replay.
//
// The page replays a finished, traced backtest one base (1m) bar at a time.
// Everything the strategy knew at a bar is rebuilt by folding trace records
// forward from the latest snapshot:
// ReplayState is that fold and has no DOM access, so the node test can load
// this file with require() and drive it directly. The chart overlay lives in
// overlay.js and the decision diagram in diagram.js; this file wires them to
// the transport, the API (or ./mock/*.json with ?mock=1) and the keyboard.
// ════════════════════════════════════════════════════════════════════════════
"use strict";

const TF_SEC = { "1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400 };
const DEFAULT_LEVEL_FIELDS = ["lid", "price", "side", "source", "ltf", "lts", "touch", "sig", "decay", "last_touch", "developing"];
const DEFAULT_DEV_FIELDS = ["lid", "tf", "start_ts", "extreme", "extreme_ts", "count"];
// Kinds that are bookkeeping, not decisions: they never count as "an event on
// this bar" for the event counter, the runs strip or next-event jumps.
// ms.* (market-structure labels) land on most bars of every timeframe; they
// draw on the chart but never stop "next event".
const QUIET_KINDS = new Set(["snap.levels", "snap.dev", "snap.script", "snap.ms", "hook", "lv.prune", "ms.tier", "ms.taken"]);

// A strategy script may write its setups as `<name>.sweep`, `<name>.break`,
// `<name>.gap` and `<name>.dead` records instead of the engine's dev.* and trk.*
// ones. All names read the same: this gives "setup.sweep" and so on, or null.
function setupStep(k) {
  const m = /^[\w-]+\.(sweep|break|gap|dead)$/.exec(k || "");
  return m ? `setup.${m[1]}` : null;
}

function runKind(run) {
  if (!run) return "";
  if (run.startsWith("CX")) return "CX";
  return run[0];
}

// Rows from a snapshot arrive positional (manifest snap_*_fields) to keep the
// file small; accept objects too so a hand-written fixture stays readable.
function rowsToObjects(rows, fields) {
  return (rows || []).map((r) => {
    if (!Array.isArray(r)) return { ...r };
    const o = {};
    fields.forEach((f, i) => { o[f] = r[i]; });
    return o;
  });
}

class ReplayState {
  constructor(opts = {}) {
    this.levelFields = opts.levelFields || DEFAULT_LEVEL_FIELDS;
    this.devFields = opts.devFields || DEFAULT_DEV_FIELDS;
    this.clear();
  }

  clear() {
    this.b = null;            // the base bar folded through
    this.epoch = 0;
    this.levels = new Map();    // L{epoch}.{lid}
    this.crossings = new Map(); // S...: open crossings (developing, not final)
    this.sweeps = new Map();    // S...: final sweeps and what the script did with them
    this.devs = new Map();      // D{id}
    this.opps = new Map();      // O{id}
    this.trades = new Map();    // O{id}: book events
    this.steps = new Map();     // O{id}: the steps the script named with step(), any strategy
    this.watches = new Map();   // W{id}
    this.cx = { bias: null, eta: null, narr: null, draw: null, card: null };
    this.cooldown = {};         // tf -> base bar until which triggers on tf are cooled down
    this.dropped = [];          // proposals dropped at riskq/zoneq/biasq, drawn for one bar
    this.parents = new Map();   // run -> parent run, as records declare it
    this.ms = new Map();        // M:<tf>:<H|L>:<ts>: structure points (STH/ITH/LTH and lows)
    this.applied = 0;
  }

  // snapshot: {b, levels, dev, script} from /api/trace/window. levels/dev may be
  // the snapshot record's v ({epoch, levels}) or the bare rows.
  reset(snapshot) {
    this.clear();
    if (!snapshot) return this;
    this.b = snapshot.b != null ? snapshot.b : null;
    const lv = snapshot.levels;
    const levelRows = Array.isArray(lv) ? lv : (lv && lv.levels) || [];
    this.epoch = (lv && !Array.isArray(lv) && lv.epoch != null) ? lv.epoch
      : (snapshot.epoch != null ? snapshot.epoch : 0);
    for (const o of rowsToObjects(levelRows, this.levelFields)) this._seedLevel(o, this.b);
    const dv = snapshot.dev;
    const devRows = Array.isArray(dv) ? dv : (dv && dv.dev) || [];
    for (const o of rowsToObjects(devRows, this.devFields)) this._seedCrossing(o);
    if (snapshot.script && snapshot.script.cooldown) Object.assign(this.cooldown, snapshot.script.cooldown);
    if (snapshot.ms) this._resyncMs({ points: snapshot.ms.points || snapshot.ms });
    return this;
  }

  // A structure point as its latest record states it. Ids are stable across
  // rebuild epochs (timeframe, side, extreme bar), so a snapshot upserts.
  _msPoint(v, b) {
    if (!v || !v.id) return;
    const P = this.ms.get(v.id);
    if (P) { Object.assign(P, v); if (P.b == null) P.b = b; }
    else this.ms.set(v.id, { ...v, b });
  }
  _resyncMs(v) { for (const p of v.points || []) this._msPoint(p, this.b); }

  _seedLevel(o, b) {
    const id = `L${this.epoch}.${o.lid}`;
    this.levels.set(id, {
      id, lid: o.lid, epoch: this.epoch, price: o.price, side: o.side, source: o.source,
      ltf: o.ltf, lts: o.lts, sig: o.sig, touch: o.touch,
      born_b: o.lts != null && b != null ? Math.min(o.lts, b) : b,
      touches: [], status: "active", end_b: null, end_reason: null, sweep: null,
    });
  }

  _seedCrossing(o) {
    const level = `L${this.epoch}.${o.lid}`;
    const id = `S${this.epoch}.${o.lid}.${o.tf}.${o.start_ts}`;
    const lvl = this.levels.get(level);
    this.crossings.set(id, {
      id, level, lid: o.lid, tf: o.tf, start: o.start_ts, extreme: o.extreme,
      extreme_ts: o.extreme_ts, count: o.count, side: lvl ? lvl.side : null,
      price: lvl ? lvl.price : null, line: null, b: this.b,
    });
  }

  _dev(id) {
    let d = this.devs.get(id);
    if (!d) {
      d = { id, dir: null, tf: null, sweep: null, sweepRun: null, born_b: null, cs: 0,
            tracks: {}, ready: null, target: null, trigger: null, opp: null, score: null,
            end_b: null, end_reason: null, ext: null, statuses: null };
      this.devs.set(id, d);
    }
    return d;
  }

  _opp(id) {
    let o = this.opps.get(id);
    if (!o) {
      o = { id, dev: null, b: null, terms: null, total: null, min: null, gates: [],
            verdict: null, reason: null, end_node: null, entry: null, stop: null, tp: null,
            target: null, model: null, signal_type: null, dir: null };
      this.opps.set(id, o);
    }
    return o;
  }

  _track(dev, model) {
    let t = dev.tracks[model];
    if (!t) { t = { model, status: "watching", fvg: null, fvg_b: null, state: "watching", entry: null, stop: null, ready_b: null, end_b: null }; dev.tracks[model] = t; }
    return t;
  }

  // Fold one record. Records must arrive in file order (b non-decreasing,
  // q increasing); everything here only reads `r`.
  apply(r) {
    const v = r.v || {};
    const b = r.b;
    if (this.b == null || b > this.b) this.b = b;
    if (r.run && r.p && !this.parents.has(r.run)) this.parents.set(r.run, r.p);
    // A script that writes its own setup records instead of dev.*
    // (setupStep) may carry no `p`. The record still names
    // its sweep (level_id, start_ts, tf are the sweep's run id) and its
    // opportunity (opp_id), so the trade -> setup -> sweep -> level chain,
    // and with it the trigger-sweep layer, holds for any strategy.
    if (runKind(r.run) === "D") {
      const tf = v.tf || r.tf;
      if (!this.parents.has(r.run) && v.level_id != null && v.start_ts != null && tf) {
        this.parents.set(r.run, `S${this.epoch}.${v.level_id}.${tf}.${v.start_ts}`);
      }
      if (v.opp_id && !this.parents.has(`O${v.opp_id}`)) this.parents.set(`O${v.opp_id}`, r.run);
    }
    this.applied++;
    switch (setupStep(r.k) || r.k) {
      case "snap.levels": return this._resyncLevels(v, b);
      case "snap.dev": return this._resyncDev(v);
      case "snap.script": if (v.cooldown) Object.assign(this.cooldown, v.cooldown); return;
      case "snap.ms": return this._resyncMs(v);
      case "ms.tier": case "ms.taken": return this._msPoint(v, b);
      case "lv.rebuild": this.epoch = v.epoch_to != null ? v.epoch_to : this.epoch + 1; return;
      case "lv.birth": {
        const id = r.run || `L${this.epoch}.${v.lid}`;
        this.levels.set(id, {
          id, lid: v.lid, epoch: this.epoch, price: v.price, side: v.side, source: v.source,
          ltf: v.ltf, lts: v.lts, sig: v.sig, touch: v.touch, born_b: b, touches: [],
          status: "active", end_b: null, end_reason: null, sweep: null,
        });
        return;
      }
      case "lv.merge": {
        const L = this.levels.get(r.run || `L${this.epoch}.${v.lid}`);
        if (L) {
          if (v.price != null) L.price = v.price;
          if (v.touch != null) L.touch = v.touch;
          if (v.sig != null) L.sig = v.sig;
          L.touches.push(b);
        }
        // An absorbed level that had its own line ends here.
        if (v.in_lid != null) {
          const gone = `L${this.epoch}.${v.in_lid}`;
          this._endLevel(gone, b, "merged");
          const G = this.levels.get(gone);
          if (G && G.status === "merged") G.merged_into = r.run || `L${this.epoch}.${v.lid}`;
        }
        return;
      }
      case "lv.refresh": return;
      case "lv.expire": return this._endLevel(r.run || `L${this.epoch}.${v.lid}`, b, "expired");
      case "sw.cross": {
        const lvl = this.levels.get(r.p || `L${this.epoch}.${v.lid}`);
        this.crossings.set(r.run, {
          id: r.run, level: r.p || `L${this.epoch}.${v.lid}`, lid: v.lid, tf: r.tf,
          start: r.t, b, extreme: v.extreme, extreme_ts: r.t, count: 0, side: v.side,
          price: v.level != null ? v.level : (lvl ? lvl.price : null), line: v.line, atr: v.atr,
        });
        return;
      }
      case "sw.dev": {
        const c = this.crossings.get(r.run);
        if (c) { c.count = v.count; c.extreme = v.extreme; c.extreme_ts = v.extreme_ts; }
        return;
      }
      case "sw.done": {
        const c = this.crossings.get(r.run);
        if (c) c.how = v.how;
        return;
      }
      case "sw.final": {
        const c = this.crossings.get(r.run);
        this.crossings.delete(r.run);
        const level = r.p || `L${this.epoch}.${v.level_id}`;
        this.sweeps.set(r.run, {
          id: r.run, level, lid: v.level_id, price: v.level_price, source: v.level_source,
          sig: v.level_sig, dir: v.direction, extreme: v.extreme_price, extreme_ts: v.extreme_ts,
          start: v.start_ts != null ? v.start_ts : (c ? c.start : b), tf: v.tf || r.tf,
          magnitude_atr: v.magnitude_atr, how: r.o || v.how, b, script: "pending",
          reason: null, cooldown_left: null, dev: null,
        });
        const L = this.levels.get(level);
        if (L) { L.status = "swept"; L.end_b = v.start_ts != null ? v.start_ts : b; L.end_reason = "swept"; L.sweep = r.run; L.swept_b = b; }
        return;
      }
      case "tr.cool": case "tr.dup": {
        const s = this.sweeps.get(r.run);
        if (!s) return;
        if (r.o === "ignored") {
          s.script = "ignored";
          s.reason = r.k === "tr.cool" ? "cooldown" : "shallower";
          if (v.cooldown_left != null) s.cooldown_left = v.cooldown_left;
        } else if (s.script === "pending") s.script = "passing";
        return;
      }
      case "dev.new": {
        const d = this._dev(r.run);
        d.dir = v.dir; d.tf = v.tf || r.tf; d.sweep = v.sweep || null; d.sweepRun = r.p || null;
        d.born_b = b;
        const s = r.p && this.sweeps.get(r.p);
        if (s) { s.script = "tracked"; s.dev = r.run; }
        return;
      }
      case "dev.step": {
        const d = this._dev(r.run);
        d.cs = v.cs; d.ext = v.ext; d.statuses = v.tracks || d.statuses;
        if (r.o === "no") { d.end_b = b; d.end_reason = v.inv || "dead"; this._killTracks(d, b); }
        return;
      }
      case "dev.end": {
        const d = this._dev(r.run);
        d.end_b = b; d.end_reason = v.inv || "ended";
        if (d.end_reason !== "triggered") this._killTracks(d, b);
        else for (const t of Object.values(d.tracks)) if (t.end_b == null) t.end_b = b;
        return;
      }
      // A scripted setup: sweep -> break -> gap (plan placed) or dead.
      // Its records carry no parent; the gap names its opportunity.
      case "setup.sweep": {
        const d = this._dev(r.run);
        d.dir = v.dir; d.tf = v.tf || r.tf; d.born_b = b;
        d.sweep = { level_id: v.level_id, level_price: v.level_price, extreme_price: v.extreme_price,
                    level_sig: v.level_sig, level_source: v.level_source,
                    start_ts: v.start_ts != null ? v.start_ts : (r.t != null ? r.t : b),
                    close: r.t != null && TF_SEC[d.tf] ? r.t + TF_SEC[d.tf] : b };
        return;
      }
      case "setup.break": {
        const d = this._dev(r.run);
        d.brk = { b, level: v.break_level, swept: v.swept_level, ok: r.o === "accepted" };
        return;
      }
      case "setup.gap": {
        const d = this._dev(r.run);
        if (!d.tf) d.tf = r.tf;
        // Only a placed plan is a plan; the other outcomes (no target, gap
        // too small, no gap in the leg, same gap as an earlier plan) are not.
        if (r.o !== "plan_placed") { d.gap_reject = { b, why: r.o, near: v.gap_near != null ? v.gap_near : v.near, far: v.gap_far != null ? v.gap_far : v.far }; return; }
        const model = r.k.split(".")[0];
        const t = this._track(d, model);
        t.fvg = { near: v.near, far: v.far, ts: r.t != null ? r.t : b };
        t.fvg_b = b; t.entry = v.entry; t.stop = v.stop; t.ready_b = b; t.state = "ready"; t.end_b = null;
        d.ready = { model, entry: v.entry, stop: v.stop, b };
        if (v.opp_id) {
          const oid = `O${v.opp_id}`;
          d.opp = oid;
          if (!this.parents.has(oid)) this.parents.set(oid, r.run);
          const o = this._opp(oid);
          o.dev = o.dev || r.run; if (d.dir) o.dir = d.dir;
        }
        return;
      }
      case "setup.dead": {
        const d = this._dev(r.run);
        d.end_b = b; d.end_reason = r.o || "dead";
        this._killTracks(d, b);
        return;
      }
      case "trk.m1": case "trk.m2": case "trk.m3": {
        const d = this._dev(r.run);
        const t = this._track(d, r.k.slice(4));
        t.status = r.o || t.status;
        if (v.fvg) {
          // A new gap replaces the box; the old one ends where the new begins.
          t.fvg = v.fvg; t.fvg_b = b; t.state = "watching"; t.end_b = null; t.entry = null; t.stop = null; t.ready_b = null;
        }
        return;
      }
      case "trk.ready": {
        const d = this._dev(r.run);
        const t = this._track(d, v.model || "m1");
        t.entry = v.entry; t.stop = v.stop; t.ready_b = b;
        if (v.fvg) { t.fvg = v.fvg; if (t.fvg_b == null) t.fvg_b = b; }
        d.ready = { model: t.model, entry: v.entry, stop: v.stop, b };
        return;
      }
      case "trk.retrace": {
        const d = this._dev(r.run);
        const t = this._track(d, v.model || "m1");
        if (r.o === "retraced") t.state = "ready";
        else if (r.o === "dies" || r.o === "stop_hit") { t.state = "dead"; t.end_b = b; t.dead_reason = v.inv || r.o; }
        return;
      }
      case "trk.try": {
        const d = this._dev(r.run);
        const t = this._track(d, v.model || "m1");
        if (r.o && r.o !== "proposal" && r.o !== "pass") {
          t.state = "dead"; t.end_b = b; t.dead_reason = r.o;
          this.dropped.push({ b, dev: r.run, model: t.model, node: r.n, reason: r.o,
            entry: v.entry, stop: v.stop, fvg: t.fvg, risk: v.risk, min_risk: v.min_risk });
        }
        return;
      }
      case "trg.dedup": return;
      case "trg.target": {
        const d = this._dev(r.run);
        if (r.o === "found" && v.target) d.target = { ...v.target, b, entry: v.entry, stop: v.stop };
        return;
      }
      case "trg.fire": {
        const d = this._dev(r.run);
        d.trigger = { b, model: v.model, signal_type: v.signal_type, entry: v.entry, stop: v.stop,
                      target: v.target, target_lid: v.target_lid };
        const tf = d.tf || r.tf;
        if (v.cooldown && TF_SEC[tf]) this.cooldown[tf] = b + v.cooldown * TF_SEC[tf];
        for (const k of v.killed || []) { const kd = this.devs.get(k); if (kd && kd.end_b == null) { kd.end_b = b; kd.end_reason = "opposing_direction_triggered"; } }
        return;
      }
      case "score": {
        // The score may be written on the dev run (before its opportunity id
        // exists) or on the opp run; a dev's score waits for its opp.min.
        if (runKind(r.run) === "D") { this._dev(r.run).score = { ...v, b }; return; }
        const o = this._opp(r.run);
        o.dev = o.dev || r.p || null; o.b = o.b != null ? o.b : b;
        o.terms = scoreTerms(v);
        o.total = v.total; o.score_v = v;
        const d = o.dev && this.devs.get(o.dev);
        if (d) d.opp = r.run;
        return;
      }
      case "opp.min": {
        const o = this._opp(r.run);
        o.dev = o.dev || r.p || null; o.b = o.b != null ? o.b : b;
        o.min = { score: v.score, min_score: v.min_score, ok: r.o === "pass" };
        o.entry = v.entry; o.stop = v.stop; o.target = v.target; o.model = v.model;
        o.signal_type = v.signal_type;
        const pd = o.dev && this.devs.get(o.dev);
        if (!o.terms && pd && pd.score) {
          const sv = pd.score;
          o.terms = scoreTerms(sv);
          o.total = sv.total; o.score_v = sv;
        }
        if (o.total == null) o.total = v.score;
        if (r.o === "skip") { o.verdict = "skip"; o.reason = "min_score"; o.end_node = "minq"; o.end_b = b; }
        const d = o.dev && this.devs.get(o.dev);
        if (d) { d.opp = r.run; if (d.dir) o.dir = d.dir; }
        return;
      }
      case "adm.gate": {
        const o = this._opp(r.run);
        o.gates.push({ n: r.n, o: r.o, v, cmp: r.cmp || null, b, q: r.q });
        if (r.o === "skip") { o.verdict = "skip"; o.reason = v.reason || r.n; o.end_node = r.n; o.end_b = b; }
        else if (r.n === "take") { o.verdict = "take"; o.end_node = "take"; o.end_b = b; o.entry = v.entry; o.stop = v.stop; o.tp = v.tp; }
        return;
      }
      case "adm.result": {
        const o = this._opp(r.run);
        if (v.decision === "skip" && o.verdict !== "skip") { o.verdict = "skip"; o.reason = v.reason; o.end_node = o.end_node || r.n; o.end_b = b; }
        if (v.decision === "take") { o.verdict = "take"; o.entry = v.entry; o.stop = v.stop; o.tp = v.tp; o.end_b = o.end_b || b; }
        if (v.engine_override) o.engine_override = v.engine_override;
        return;
      }
      case "book.entry_placed": case "book.entry_filled": case "book.closed": case "book.skipped":
      case "book.entry_cancelled": case "book.stop_moved": case "book.target_moved": case "book.partial_banked":
        return this._book(r, v, b);
      case "rc.arm": {
        this.watches.set(r.run, { id: r.run, trade: r.p || null, b, armed: !!v.armed, window_s: v.window_s || 3600,
                                  adverse: null, outcome: v.armed ? "armed" : "not_armed", end_b: v.armed ? null : b });
        return;
      }
      case "rc.step": {
        const w = this.watches.get(r.run);
        if (!w) return;
        w.adverse = v.adverse_extreme; w.age_s = v.age_s; if (v.window_s) w.window_s = v.window_s;
        if (r.o && r.o !== "hold") { w.outcome = r.o; if (r.o !== "blocked") w.end_b = b; }
        return;
      }
      case "rc.fire": {
        const w = this.watches.get(r.run);
        if (w) { w.outcome = "fire"; w.end_b = b; w.fire = { b, ...v }; }
        return;
      }
      // step(id, name, values) from any script: what the setup behind an
      // opportunity was made of, in the script's own words. Nothing here
      // reads `v`; steps.js draws it.
      case "step": {
        const a = this.steps.get(r.run) || [];
        a.push({ ...v, name: r.n, t: v.t != null ? v.t : (r.t != null ? r.t : b), b });
        this.steps.set(r.run, a);
        return;
      }
      case "cx.v4": this.cx.bias = { ...v, b }; return;
      case "cx.eta": this.cx.eta = { ...v, b }; return;
      case "cx.narr": this.cx.narr = { ...v, b }; return;
      case "cx.draw": this.cx.draw = { ...v, b }; return;
      case "cx.day": case "cx.card": this.cx.card = { ...v, b }; return;
      default: return;
    }
  }

  _book(r, v, b) {
    const id = r.run || (v.opportunity_id ? `O${v.opportunity_id}` : null);
    if (!id) return;
    if (r.k === "book.skipped") {
      const o = this._opp(id);
      if (!o.verdict) { o.verdict = "skip"; o.reason = v.reason; o.end_b = b; }
      return;
    }
    let t = this.trades.get(id);
    if (!t) {
      t = { id, placed_b: null, filled_b: null, closed_b: null, entry: null, stop: null, tp: null,
            fill: null, direction: null, reason: null, result: null, r_pnl: null, events: [] };
      this.trades.set(id, t);
    }
    t.events.push({ k: r.k, b, v });
    switch (r.k) {
      case "book.entry_placed": {
        const o = this.opps.get(id), d = o && o.dev && this.devs.get(o.dev);
        if (d && !d.dir && v.direction) d.dir = v.direction;
      }
        t.placed_b = b; t.entry = v.entry; t.stop = v.stop; t.tp = v.tp; t.direction = v.direction; t.score = v.score; break;
      case "book.entry_filled":
        t.filled_b = b; t.fill = v.price; t.entry = v.entry; t.stop = v.stop; t.tp = v.tp; t.direction = v.direction; t.maker = v.maker;
        if (t.placed_b == null) t.placed_b = b; break;
      case "book.entry_cancelled": t.closed_b = b; t.reason = "cancelled"; break;
      case "book.stop_moved": t.stop = v.stop; break;
      case "book.target_moved": t.tp = v.tp; break;
      case "book.closed": t.closed_b = b; t.reason = v.reason; t.result = v.result; t.r_pnl = v.r_pnl; break;
      default: break;
    }
  }

  _endLevel(id, b, reason) {
    const L = this.levels.get(id);
    if (L && L.status === "active") { L.status = reason; L.end_b = b; L.end_reason = reason; }
  }

  _killTracks(d, b) {
    for (const t of Object.values(d.tracks)) if (t.state !== "dead" && t.end_b == null) { t.state = "dead"; t.end_b = b; }
  }

  // A mid-window snapshot re-asserts the level book. Levels already known keep
  // their history; unknown ones are added; active ones the engine no longer
  // lists ended without a record we saw (a rebuild), so close them here.
  _resyncLevels(v, b) {
    if (v.epoch != null) this.epoch = v.epoch;
    const seen = new Set();
    for (const o of rowsToObjects(v.levels, this.levelFields)) {
      const id = `L${this.epoch}.${o.lid}`;
      seen.add(id);
      const L = this.levels.get(id);
      if (L) { L.price = o.price; L.sig = o.sig; L.touch = o.touch; }
      else this._seedLevel(o, b);
    }
    for (const L of this.levels.values()) if (L.status === "active" && !seen.has(L.id)) this._endLevel(L.id, b, "snapshot");
  }

  _resyncDev(v) {
    const rows = rowsToObjects(v.dev, this.devFields);
    for (const o of rows) {
      const id = `S${this.epoch}.${o.lid}.${o.tf}.${o.start_ts}`;
      if (!this.crossings.has(id)) this._seedCrossing(o);
    }
  }

  // ── read helpers used by the overlay, context strip and tests ──────────
  activeLevels() {
    return [...this.levels.values()].filter((L) => L.status === "active");
  }

  cooldownLeft(tf, b = this.b) {
    const until = this.cooldown[tf];
    if (!until || b == null || b >= until) return 0;
    return Math.ceil((until - b) / (TF_SEC[tf] || 60));
  }

  // The chain a run hangs from, nearest parent first (O -> D -> S -> L).
  chain(run) {
    const out = [];
    let cur = this.parents.get(run);
    const guard = new Set([run]);
    while (cur && !guard.has(cur)) { out.push(cur); guard.add(cur); cur = this.parents.get(cur); }
    return out;
  }

  // Small, comparable digest of the whole state; the test compares the digest
  // of a seek against a fold from the start.
  digest() {
    const m = (map) => Object.fromEntries([...map.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
    return JSON.stringify({ b: this.b, epoch: this.epoch, levels: m(this.levels), crossings: m(this.crossings),
      sweeps: m(this.sweeps), devs: m(this.devs), opps: m(this.opps), trades: m(this.trades),
      watches: m(this.watches), cx: this.cx, cooldown: this.cooldown, dropped: this.dropped });
  }
}

// Fold `records` (file order) into a fresh state from `snapshot` up to and
// including base bar `b`. Returns {state, index}: index is the first record
// not folded, so a forward step can continue from it.
function foldTo(snapshot, records, b, opts) {
  const st = new ReplayState(opts).reset(snapshot);
  let i = 0;
  // Records stamped before the snapshot belong to an earlier window.
  const from = snapshot && snapshot.b != null ? snapshot.b : -Infinity;
  while (i < records.length && records[i].b < from) i++;
  // Snapshot records at the snapshot bar restate what reset() already loaded.
  for (; i < records.length && records[i].b <= b; i++) st.apply(records[i]);
  st.b = b;
  return { state: st, index: i };
}

// Records of one bar grouped into decision runs, in execution order.
function runsAtBar(records, b) {
  const runs = new Map();
  for (const r of records) {
    if (r.b !== b || !r.run || QUIET_KINDS.has(r.k)) continue;
    let e = runs.get(r.run);
    if (!e) { e = { run: r.run, p: r.p || null, kinds: [], nodes: [], records: [], outcome: null, q: r.q }; runs.set(r.run, e); }
    if (!e.p && r.p) e.p = r.p;
    e.records.push(r);
    if (!e.kinds.includes(r.k)) e.kinds.push(r.k);
    if (r.n && !e.nodes.includes(r.n)) e.nodes.push(r.n);
    if (r.o) e.outcome = r.o;
  }
  return [...runs.values()].sort((a, b2) => a.q - b2.q);
}

function eventCount(records, b) {
  let n = 0;
  for (const r of records) if (r.b === b && !QUIET_KINDS.has(r.k)) n++;
  return n;
}

// ════════════════════════════════════════════════════════════════════════════
// Browser side. Nothing below runs under node (the test only needs the fold).
// ════════════════════════════════════════════════════════════════════════════

const ET_TZ = "America/New_York";
const SPEED_PRESETS = [1, 5, 20, 100];
const LAMP_TFS = ["1m", "5m", "15m", "1h", "4h"];
const DAY = 86400;

function etParts(ts) {
  const f = new Intl.DateTimeFormat("en-US", { timeZone: ET_TZ, year: "numeric", month: "2-digit", day: "2-digit",
    weekday: "short", hour: "2-digit", minute: "2-digit", hour12: false });
  const p = Object.fromEntries(f.formatToParts(new Date(ts * 1000)).map((x) => [x.type, x.value]));
  return { date: `${p.year}-${p.month}-${p.day}`, wd: p.weekday, hm: `${p.hour === "24" ? "00" : p.hour}:${p.minute}`, hour: +p.hour % 24 };
}
function etHM(ts) { return etParts(ts).hm; }
// The script's own session hours (ET), the diagram's sess node sublabel.
function sessionLabel(h) {
  if (h >= 20) return "Asia";
  if (h >= 2 && h < 5) return "London";
  if (h >= 7 && h < 10) return "NY AM";
  if (h >= 10 && h < 16) return "NY";
  return "";
}
function fmtN(x, d = 2) { return typeof x === "number" && isFinite(x) ? x.toFixed(d) : "-"; }
// Escapes for text AND attribute values (single- or double-quoted).
function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c])); }

// ── frame links ─────────────────────────────────────────────────────────────
// The address bar always names the frame on screen, so a copied URL reopens it:
// trace (short id of the traced run), asset, b (clock bar, unix s), run (the
// selected decision run), n (record index inside that run on its bar), tf
// (chart timeframe, omitted at the 1m default). Fixed key order keeps links
// diffable. mock is kept so mock-mode links stay mock links.
// play: the focused plays (dev ids, comma-joined); focus=off keeps them
// listed but draws everything.
const FRAME_KEYS = ["trace", "asset", "b", "run", "n", "tf", "levels", "ms", "mk", "play", "focus", "mock"];

// The three families the level toggles split the registry into. Period marks
// are placed once per day, week, month or session at that period's extreme;
// swings are confirmed swing points, merging when a later swing lands within
// the cluster tolerance; equal_* come from the 4-hour cluster scan of the last
// 500 bars. Anything else (fvg_ce, ob_mean, sweep_extreme) is "other" and is
// never hidden.
const LEVEL_FAMILIES = ["marks", "swings", "equal"];
function levelFamily(source) {
  switch (source) {
    case "pdh": case "pdl": case "pwh": case "pwl": case "pmh": case "pml":
    case "session_high": case "session_low": case "open_930": return "marks";
    case "swing_high": case "swing_low": return "swings";
    case "equal_highs": case "equal_lows": return "equal";
    default: return "other";
  }
}
// The frame's `levels` value: null when every family is on (the default, so
// links stay as they were), else the families still shown, comma-joined.
function familiesParam(fams) {
  const on = LEVEL_FAMILIES.filter((f) => !fams || fams[f] !== false);
  return on.length === LEVEL_FAMILIES.length ? null : on.join(",");
}
function parseFamilies(s) {
  const out = { marks: true, swings: true, equal: true };
  if (s == null || s === "") return out;
  const on = new Set(String(s).split(",").filter(Boolean));
  for (const f of LEVEL_FAMILIES) out[f] = on.has(f);
  return out;
}
function familyCounts(levels) {
  const c = { marks: 0, swings: 0, equal: 0, other: 0 };
  for (const L of levels) c[levelFamily(L.source)]++;
  return c;
}
function frameQuery(f) {
  const q = new URLSearchParams();
  for (const k of FRAME_KEYS) {
    const v = f[k];
    if (v == null || v === "" || v === false) continue;
    if (k === "tf" && +v === 60) continue;
    q.set(k, v === true ? "1" : String(v));
  }
  return q.toString().replace(/%3A/gi, ":").replace(/%2C/gi, ",");
}
function parseFrame(params) {
  const num = (k) => { const v = params.get(k); return v != null && v !== "" && isFinite(+v) ? +v : null; };
  return {
    trace: params.get("trace") || null,
    asset: params.get("asset") || null,
    b: num("b"),
    run: params.get("run") || null,
    n: num("n"),
    tf: num("tf"),
    levels: params.get("levels") || null,
    ms: parseMs(params.get("ms")),
    mk: params.get("mk") === "off" ? "off" : null,
    play: parsePlays(params.get("play")),
    focus: params.get("focus") === "off" ? "off" : null,
  };
}

// Market-structure layer: off, or the lowest tier drawn. The header button
// cycles off -> IT+ -> ST+ -> LT+ -> off; the frame link carries ms=it|st|lt.
const MS_MODES = [null, "it", "st", "lt"];
const MS_MIN_TIER = { st: 0, it: 1, lt: 2 };
function parseMs(s) { return MS_MODES.includes(s) ? s : null; }
function nextMs(m) { return MS_MODES[(MS_MODES.indexOf(m || null) + 1) % MS_MODES.length]; }
// The structure points a chart of timeframe tfSec draws at min tier: same
// timeframe only (a 1m chart shows 1m structure), oldest first.
function msVisible(points, tfSec, minTier) {
  const out = [];
  for (const p of points) if (TF_SEC[p.tf] === tfSec && p.tier >= minTier) out.push(p);
  return out.sort((a, b) => a.ts - b.ts);
}

// A per-trade trace records, per trade opened from it, whether the traced
// run's trade equals the one clicked (trade_replay.py checks.json). The note
// for the run a link selects: its trade and verdict, or null.
function identityNote(checks, run) {
  if (!checks || !run) return null;
  for (const [id, c] of Object.entries(checks)) {
    if (!c || c.run !== run) continue;
    if (c.ok) return { ok: true, text: `${id}: traced run's trade is identical to the clicked one`,
                       title: "entry, stop, tp, fill, open/fill/close times and R all equal" };
    const why = c.missing ? "the traced run has no such trade" : `differs in ${(c.differs || []).join(", ")}`;
    return { ok: false, text: `MISMATCH ${id}: ${why}. This is NOT the state of the clicked run.` };
  }
  return null;
}

// ── API, with a static mock mode ──────────────────────────────────────────
// ?mock=1 reads ./mock/<endpoint>.json instead of /api/...: manifest, window,
// diagram and chart are the response bodies as served; bar and run are maps
// keyed by the query value (b or run id), since one file stands in for many
// requests. Used to look at the page without the trade-viz server.
const PARAMS = new URLSearchParams(typeof location !== "undefined" ? location.search : "");
const MOCK = PARAMS.has("mock");
const TRACE_PARAM = PARAMS.get("trace") || null;
const _mockCache = new Map();

async function api(endpoint, params = {}) {
  if (MOCK) {
    if (!_mockCache.has(endpoint)) _mockCache.set(endpoint, fetch(`./mock/${endpoint}.json`).then((r) => {
      if (!r.ok) throw new Error(`mock ${endpoint}: ${r.status}`);
      return r.json();
    }));
    const body = await _mockCache.get(endpoint);
    if (endpoint === "run") return body[params.run] || { records: [], chain: [], children: [] };
    if (endpoint === "bar") return body[String(params.b)] || { runs: [] };
    if (endpoint === "chart") {
      const lo = +params.entry, hi = +params.exit;
      return { ...body, candles: body.candles.filter((c) => c.time >= lo && c.time <= hi) };
    }
    if (endpoint === "window") {
      const lo = +params.from, hi = +params.to;
      return { snapshot: body.snapshot, records: body.records.filter((r) => r.b <= hi && r.b >= Math.min(lo, body.snapshot.b)) };
    }
    return body;
  }
  const path = endpoint === "chart" ? "/api/chart" : `/api/trace/${endpoint}`;
  // A frame link names its trace: the server holds per-trade traces beside
  // the last traced run, and every read (and the chart's source map) must
  // come from the one the link names.
  const qs = new URLSearchParams(TRACE_PARAM && params.trace == null ? { ...params, trace: TRACE_PARAM } : params).toString();
  const r = await fetch(qs ? `${path}?${qs}` : path);
  if (!r.ok) throw new Error(`${path}: ${r.status} ${await r.text()}`);
  return r.json();
}

// Display candles from 1m bars. Buckets are epoch-aligned (t - t % tf),
// which is how the engine's TimeframeBuilder groups higher timeframes: from
// UTC midnight, and every chart tf divides a day, so a 4h candle opens at
// 00/04/08/12/16/20 UTC, the same bar the strategy sees as 4h.
function aggregate(candles, tfSec) {
  if (tfSec === 60) return candles;
  const out = [];
  for (const c of candles) {
    const t = c.time - (c.time % tfSec);
    const last = out[out.length - 1];
    if (last && last.time === t) {
      last.high = Math.max(last.high, c.high); last.low = Math.min(last.low, c.low); last.close = c.close;
    } else out.push({ time: t, open: c.open, high: c.high, low: c.low, close: c.close });
  }
  return out;
}

// ── finding objects: shorthand, sweep and level geometry ─────────────────

// What the find box was given. A full run id stands for itself; "101",
// "#101" and "L101" mean level 101 of the current epoch; "S101" means a
// sweep of level 101 (the caller picks one from the level's children);
// "D32", "O..", "W.." are dev/opportunity/watch ids. Null when unreadable.
function parseRef(q, epoch = 0) {
  const t = String(q || "").trim();
  if (!t) return null;
  if (/^(L|S)\d+\.\d+/.test(t) || /^(O|W|CX)/.test(t) && t.length > 2) return { id: t };
  let m = t.match(/^(?:#|L|l)?(\d+)$/);
  if (m) return { id: `L${epoch}.${+m[1]}` };
  m = t.match(/^[Ss]#?(\d+)$/);
  if (m) return { sweepOf: `L${epoch}.${+m[1]}` };
  m = t.match(/^[Dd]#?(\d+)$/);
  if (m) return { id: `D${+m[1]}` };
  return null;
}

// Of a level's child runs (/api/trace/run children), the sweep to show: the
// last one that started at or before the clock, else the first after it.
function pickSweep(children, clock) {
  const sw = (children || []).filter((c) => runKind(c.run) === "S").sort((a, b) => a.fb - b.fb);
  if (!sw.length) return null;
  const past = sw.filter((c) => c.fb <= clock);
  return (past.length ? past[past.length - 1] : sw[0]).run;
}

// A sweep as the chart draws it, from the folded state when it still holds
// it (open crossing or finished sweep), else from the run's own records
// (sw.cross / sw.dev / sw.final), cut at the clock.
function sweepGeom(st, id, recs, clock) {
  if (!id || runKind(id) !== "S") return null;
  const c = st.crossings.get(id), s = st.sweeps.get(id);
  const own = (recs || []).filter((r) => r.run === id && r.b <= clock);
  const cross = own.find((r) => r.k === "sw.cross"), fin = own.find((r) => r.k === "sw.final");
  if (!c && !s && !cross) return null;
  const devs = own.filter((r) => r.k === "sw.dev");
  const last = devs.length ? devs[devs.length - 1].v || {} : {};
  const parts = id.split(".");
  const lid = +parts[1], tf = parts[2], start0 = +parts[3];
  const level = (s && s.level) || (c && c.level) || (cross && cross.p) || `L${parts[0].slice(1)}.${lid}`;
  const L = st.levels.get(level);
  const pick = (...v) => { for (const x of v) if (x != null) return x; return null; };
  const fv = (fin && fin.v) || {}, cv = (cross && cross.v) || {};
  const start = pick(s && s.start, c && c.start, fv.start_ts, cross && cross.t, start0);
  const finalB = pick(s && s.b, fin && fin.b);
  return {
    id, lid, tf, level, start,
    price: pick(s && s.price, c && c.price, fv.level_price, cv.level, L && L.price),
    extreme: pick(s && s.extreme, c && c.extreme, fv.extreme_price, last.extreme, cv.extreme),
    extreme_ts: pick(s && s.extreme_ts, c && c.extreme_ts, fv.extreme_ts, last.extreme_ts, start),
    final_b: finalB, end: finalB != null ? finalB : clock,
    // The finishing candle's close: its record's t is the candle open.
    // (A 1m record is stamped at its own bar; a higher timeframe's at its close.)
    close: fin && fin.t != null && TF_SEC[tf] ? fin.t + TF_SEC[tf] : finalB != null ? (tf === "1m" ? finalB + 60 : finalB) : null,
    how: pick(s && s.how, fin && fin.o, fv.how, finalB == null ? "developing" : null),
    magnitude_atr: pick(s && s.magnitude_atr, fv.magnitude_atr),
    script: s ? s.script : null,
    bars: [...new Set(devs.map((r) => r.b))],
    lts: pick(L && L.lts, L && L.born_b, start),
    source: pick(s && s.source, fv.level_source, L && L.source),
  };
}

// The sweep an entry trigger grew from: the run itself when it is a sweep,
// else the sweep of the dev that the run is (D), came from (O, and the trade
// that carries the opportunity's id) or has among its parents. Null for a
// run with no dev behind it (a level, a context run).
function triggerSweep(st, id) {
  if (!st || !id) return null;
  const k = runKind(id);
  if (k === "S") return id;
  const devOf = (r) => {
    if (runKind(r) === "D") return st.devs.get(r) || null;
    if (runKind(r) === "O") { const o = st.opps.get(r); return o && o.dev ? st.devs.get(o.dev) || null : null; }
    return null;
  };
  for (const r of [id, ...st.chain(id)]) {
    if (runKind(r) === "S") return r;
    const d = devOf(r);
    if (d && d.sweepRun) return d.sweepRun;
    // A dev.new without a parent still names its sweep: level, tf and start
    // are the sweep's run id.
    const sw = d && d.sweep;
    if (sw && sw.level_id != null && sw.start_ts != null && d.tf) return `S${st.epoch || 0}.${sw.level_id}.${d.tf}.${sw.start_ts}`;
  }
  return null;
}

// The dev behind a run, for the sweep summary a dev.new record carries
// (level and extreme price), used when the sweep's own run is not at hand.
function triggerDev(st, id) {
  if (!st || !id) return null;
  for (const r of [id, ...st.chain(id)]) {
    if (runKind(r) === "D" && st.devs.get(r)) return st.devs.get(r);
    if (runKind(r) === "O") { const o = st.opps.get(r); if (o && o.dev && st.devs.get(o.dev)) return st.devs.get(o.dev); }
  }
  return null;
}

// The setup a selection belongs to: the dev itself, the dev behind an
// opportunity or trade, or the dev a sweep started. setup records carry no
// parent, so a sweep is matched in the window's records up to the clock: the
// sweep step names its level, timeframe and start, which make the sweep's run
// id, and the placed gap names its opportunity.
function setupDevOf(st, id, records, clock) {
  if (!id) return null;
  const k = runKind(id);
  if (k === "D") return id;
  const d = st ? triggerDev(st, id) : null;
  if (d) return d.id;
  const epoch = st ? st.epoch || 0 : 0;
  for (const r of records || []) {
    if (clock != null && r.b > clock) break;
    const v = r.v || {};
    if (k === "S" && setupStep(r.k) === "setup.sweep" && v.level_id != null && `S${epoch}.${v.level_id}.${v.tf || r.tf}.${v.start_ts != null ? v.start_ts : r.t}` === id) return r.run;
    if (k === "O" && setupStep(r.k) === "setup.gap" && v.opp_id && `O${v.opp_id}` === id) return r.run;
  }
  return null;
}

// The structure level a setup broke, from the dev's records: the launch
// swing the sweep step fixed (mss_level at mss_ts) and, once a close went
// through it, the break step (break_level, swing_ts, break_ts, close). Only
// records at or before `clock` count, so the level does not exist before the
// bar whose record first names it, and is not broken before the break bar.
// Null when the dev has no launch swing yet.
function setupMss(recs, dev, clock) {
  let m = null;
  for (const r of recs || []) {
    if (dev && r.run !== dev) continue;
    if (clock != null && r.b > clock) continue;
    const v = r.v || {};
    if (setupStep(r.k) === "setup.sweep") {
      if (v.mss_level != null && !m) m = { dev: r.run, dir: v.dir || null, tf: v.tf || r.tf || null, price: v.mss_level, swing_ts: v.mss_ts, break_ts: null, close: null };
      else if (m && !m.dir) m.dir = v.dir || null;
    } else if (setupStep(r.k) === "setup.break" && r.o === "accepted" && v.break_level != null) {
      m = { ...(m || { dev: r.run, dir: null, tf: r.tf || null }), price: v.break_level,
            swing_ts: v.swing_ts != null ? v.swing_ts : m && m.swing_ts, break_ts: v.break_ts != null ? v.break_ts : r.b, close: v.close != null ? v.close : null };
    }
  }
  if (m && !m.dir && m.close != null) m.dir = m.close < m.price ? "bear" : "bull";
  return m;
}

// ── plays: one setup, sweep to trade ────────────────────────────────────────
// A play is one setup the strategy followed: its dev (D run) with the sweep
// it grew from, the swept level, its FVG box and structure break, the
// opportunity and the trade. Focus mode draws the chosen plays and nothing
// else. A play is keyed by its dev; an opportunity or trade whose dev is not
// known (yet) is keyed by itself until the fold links it.
function playKey(st, id) {
  if (!id) return null;
  const k = runKind(id);
  if (k === "D") return id;
  if (k === "O") {
    const o = st && st.opps.get(id);
    if (o && o.dev) return o.dev;
    const up = st ? st.chain(id).find((r) => runKind(r) === "D") : null;
    return up || id;
  }
  if (k === "W") {
    const w = st && st.watches.get(id);
    const p = (w && w.trade) || (st && st.parents.get(id));
    return p ? playKey(st, p) : null;
  }
  return null;
}

// Every run id that belongs to play `key`: the dev, its opportunity and
// trade, the sweep it grew from and the swept level, the target level it
// chose, and reclaim watches on its trade. `devRecs` are the dev's own
// records, for a dev the fold does not hold (born in an earlier window).
function playMembers(st, key, devRecs) {
  const ids = new Set();
  if (!key) return ids;
  ids.add(key);
  const epoch = st ? st.epoch || 0 : 0;
  const addSweep = (s) => {
    if (!s || runKind(s) !== "S") return;
    ids.add(s);
    const p = s.split(".");
    ids.add(`L${p[0].slice(1)}.${p[1]}`);
  };
  if (runKind(key) === "D") {
    const d = st && st.devs.get(key);
    if (d) {
      if (d.opp) ids.add(d.opp);
      addSweep(triggerSweep(st, key));
      if (d.target && d.target.level_id != null && d.target.level_id >= 0) ids.add(`L${epoch}.${d.target.level_id}`);
      if (d.trigger && d.trigger.target_lid != null && d.trigger.target_lid >= 0) ids.add(`L${epoch}.${d.trigger.target_lid}`);
    }
    for (const r of devRecs || []) {
      const v = r.v || {};
      if (setupStep(r.k) === "setup.sweep" && v.level_id != null) addSweep(`S${epoch}.${v.level_id}.${v.tf || r.tf}.${v.start_ts != null ? v.start_ts : r.t}`);
      if (r.k === "dev.new" && r.p) addSweep(r.p);
      if (v.opp_id) ids.add(`O${v.opp_id}`);
    }
    if (st) for (const [run, p] of st.parents) if (p === key && runKind(run) === "O") ids.add(run);
  } else if (st) {
    for (const r of st.chain(key)) { if (runKind(r) === "S") addSweep(r); else ids.add(r); }
  }
  if (st) for (const w of st.watches.values()) if (w.trade && ids.has(w.trade)) ids.add(w.id);
  return ids;
}

// Where a play stands at the clock, for the plays list: a short label, a
// rank (open trade first, then a placed plan, a broken structure, watching,
// finished) and the bar it finished on (null while live).
function playStage(st, key) {
  const d = runKind(key) === "D" ? st.devs.get(key) : null;
  const oid = d ? d.opp : runKind(key) === "O" ? key : null;
  const t = oid ? st.trades.get(oid) : null, o = oid ? st.opps.get(oid) : null;
  if (t && t.closed_b != null) {
    const r = t.r_pnl != null ? ` ${t.r_pnl >= 0 ? "+" : ""}${t.r_pnl.toFixed(2)}R` : "";
    return { label: `${t.reason || "closed"}${r}`, rank: 4, end_b: t.closed_b, tone: t.reason === "cancelled" ? "dim" : t.r_pnl != null && t.r_pnl < 0 ? "loss" : "win" };
  }
  if (t && t.filled_b != null) return { label: "filled", rank: 0, end_b: null, tone: "on" };
  if (t && t.placed_b != null) return { label: "limit", rank: 0, end_b: null, tone: "on" };
  if (o && o.verdict === "skip") return { label: `skip ${o.reason || ""}`.trim(), rank: 4, end_b: o.end_b != null ? o.end_b : null, tone: "skip" };
  if (!d) return { label: "-", rank: 3, end_b: null, tone: "dim" };
  if (d.end_b != null) return { label: d.end_reason || "ended", rank: 4, end_b: d.end_b, tone: "dim" };
  if (d.ready) return { label: "plan", rank: 1, end_b: null, tone: "on" };
  if (d.brk && d.brk.ok) return { label: "broken", rank: 2, end_b: null, tone: "" };
  if (d.gap_reject) return { label: `no plan · ${d.gap_reject.why}`, rank: 2, end_b: null, tone: "" };
  const live = Object.values(d.tracks).filter((x) => x.state !== "dead").map((x) => x.model);
  return { label: live.length ? `watching ${live.join("/")}` : "watching", rank: 3, end_b: null, tone: "" };
}

// The plays the list shows at the clock: every dev born by then that is
// still live, or finished within `span` seconds, plus trades with no known
// dev, plus every play in `keep` (the focused ones) whatever their state.
// Ordered by stage rank, newest first within a rank.
function playsAt(st, clock, span, keep = []) {
  const out = new Map();
  const add = (key, born) => {
    if (out.has(key)) return;
    const stage = playStage(st, key);
    const d = st.devs.get(key);
    out.set(key, { key, born_b: born, dir: d ? d.dir : null, tf: d ? d.tf : null, stage,
                   sweep: d && d.sweep ? d.sweep : null, recent: stage.end_b != null });
  };
  for (const d of st.devs.values()) {
    if (d.born_b == null || d.born_b > clock) continue;
    const s = playStage(st, d.id);
    if (s.end_b != null && s.end_b < clock - span) continue;
    add(d.id, d.born_b);
  }
  for (const t of st.trades.values()) {
    if (t.placed_b == null || t.placed_b > clock) continue;
    const key = playKey(st, t.id);
    if (out.has(key)) continue;
    if (t.closed_b != null && t.closed_b < clock - span) continue;
    add(key, t.placed_b);
  }
  for (const k of keep) if (k && !out.has(k)) add(k, (st.devs.get(k) || {}).born_b ?? null);
  return [...out.values()].sort((a, b) => a.stage.rank - b.stage.rank || (b.born_b ?? 0) - (a.born_b ?? 0));
}

// Play keys arrive from the URL (?play=): keep only the run-id grammar (D32, L101, CX…), so a
// crafted link cannot carry markup into the panels that render them.
const PLAY_KEY_RE = /^[A-Za-z0-9_:.\-]+$/;
function parsePlays(s) {
  return [...new Set(String(s || "").split(",").map((x) => x.trim()).filter((x) => PLAY_KEY_RE.test(x)))];
}

// The price step the candles are quoted in, as a power of ten: the fewest
// decimals that write every open/high/low/close exactly (silver at 25.335
// needs three). Used when the trace manifest names no tick.
function inferTick(candles) {
  let d = 0;
  const n = candles ? candles.length : 0, stride = Math.max(1, Math.floor(n / 500));
  for (let i = 0; i < n && d < 6; i += stride) {
    const c = candles[i];
    for (const p of [c.open, c.high, c.low, c.close]) {
      while (d < 6 && Math.abs(p * 10 ** d - Math.round(p * 10 ** d)) > 1e-6 * Math.max(1, Math.abs(p))) d++;
    }
  }
  return 10 ** -d;
}

// A level's whole life, birth to end (or the clock), from the state, or from
// its own records (lv.birth / lv.expire) when the state never saw it.
function levelGeom(st, id, recs, clock) {
  if (!id || runKind(id) !== "L") return null;
  const L = st.levels.get(id);
  const own = (recs || []).filter((r) => r.run === id && r.b <= clock);
  const birth = own.find((r) => r.k === "lv.birth"), exp = own.find((r) => r.k === "lv.expire");
  if (!L && !birth) return null;
  const bv = (birth && birth.v) || {};
  const ended = L ? L.status !== "active" : !!exp;
  return {
    id, lid: L ? L.lid : bv.lid, price: L ? L.price : bv.price, source: L ? L.source : bv.source,
    sig: L ? L.sig : bv.sig, lts: L ? (L.lts != null ? L.lts : L.born_b) : (bv.lts != null ? bv.lts : birth.b),
    born_b: L ? L.born_b : birth.b,
    end_b: ended ? (L ? L.end_b : exp.b) : null,
    end_reason: ended ? (L ? L.end_reason : "expired") : null,
    touches: L ? L.touches : [], sweep: L ? L.sweep : null, swept_b: L ? L.swept_b || null : null, merged_into: L ? L.merged_into || null : null,
  };
}

// What ended in the last `span` seconds before the clock, newest first:
// finished sweeps and levels that were swept, merged or expired.
function recentEnded(st, clock, span) {
  const out = [];
  for (const s of st.sweeps.values()) if (s.b != null && s.b <= clock && s.b > clock - span) out.push({ id: s.id, b: s.b, kind: "S", s });
  for (const L of st.levels.values()) {
    if (L.status === "active" || L.end_b == null) continue;
    const at = L.status === "swept" && L.swept_b != null ? L.swept_b : L.end_b;
    if (at <= clock && at > clock - span) out.push({ id: L.id, b: at, kind: "L", L });
  }
  return out.sort((a, b) => b.b - a.b || (a.kind < b.kind ? 1 : -1));
}

// ── framing: where a chart object is, and the view that shows it ─────────

// Time and price extent of one chart object at the clock: {t0, t1, lo, hi},
// any of them null when the object has no such extent. A level runs from its
// pivot to its end (or the clock); a dev from its birth or first FVG to its
// end, over its boxes, entries and stops; a crossing from its start over
// level and extreme; a trade or opportunity over entry, stop and TP.
function objectBounds(st, id, clock, recs) {
  let t0 = null, t1 = null; const ps = [];
  const at = (t) => { if (t == null || !isFinite(t)) return; t0 = t0 == null ? t : Math.min(t0, t); t1 = t1 == null ? t : Math.max(t1, t); };
  const px = (...p) => { for (const v of p) if (v != null && isFinite(v)) ps.push(+v); };
  const end = (e) => (e != null && e <= clock ? e : clock);
  const k = runKind(id);
  if (!st || !id) return null;
  if (k === "L") {
    const g = levelGeom(st, id, recs, clock);
    if (!g) return null;
    at(g.lts); at(g.end_b != null ? end(g.end_b) : clock); px(g.price);
  } else if (k === "D") {
    const d = st.devs.get(id);
    if (!d) return null;
    at(d.born_b);
    const tracks = Object.values(d.tracks).filter((t) => t.fvg);
    const live = tracks.filter((t) => t.state !== "dead");
    for (const t of live.length ? live : tracks) { at(t.fvg.ts); px(t.fvg.near, t.fvg.far, t.entry, t.stop); }
    if (d.ready) px(d.ready.entry, d.ready.stop);
    const tr = d.opp && st.trades.get(d.opp);
    if (tr && tr.placed_b != null) px(tr.entry, tr.stop, tr.tp);
    // The sweep the dev grew from: its level and how far price ran past it.
    if (d.sweep) { at(d.sweep.start_ts); px(d.sweep.level_price, d.sweep.extreme_price); }
    at(end(d.end_b));
  } else if (k === "S") {
    const g = sweepGeom(st, id, recs, clock);
    if (!g) return null;
    at(g.start); at(g.extreme_ts); at(g.end); px(g.price, g.extreme);
  } else if (k === "O" || k === "T") {
    const o = st.trades.get(id) || st.opps.get(id);
    if (!o) return null;
    at(o.placed_b != null ? o.placed_b : o.b); at(end(o.closed_b != null ? o.closed_b : o.end_b));
    px(o.entry, o.stop, o.tp, o.fill);
  } else return null;
  if (t1 != null && t1 > clock) t1 = clock;
  return { t0, t1, lo: ps.length ? Math.min(...ps) : null, hi: ps.length ? Math.max(...ps) : null };
}

// ── the current step: what its record points at ──────────────────────────

// Price fields a step record can carry, drawn as labelled lines under the
// field's own name. Level prices (level, level_price, price) are left out:
// the level itself is drawn.
const STEP_PRICE_KEYS = ["entry", "stop", "tp", "target", "tp_line", "stop_line", "min_tp", "ssl", "bsl", "mid",
  "line", "ext", "new_extreme", "rival_extreme", "sb_level", "in_price", "entry_override", "dh", "dl",
  "break_level", "near", "far", "extreme_price", "mss_level", "gap_near", "gap_far"];
// Two fields that bound one zone, drawn as a band.
const STEP_BANDS = [["zone_lo", "zone_hi", "zone"], ["breaker_lo", "breaker_hi", "breaker"], ["range_low", "range_high", "range"]];

// The chart objects one trace record (the diagram's current box) refers to:
// levels by id (lid, level_id, target_lid, and any value object carrying a
// level_id: target, best_target, top, opp, sweep), the run itself when it is
// a level or a sweep, the sweep a dev grew from when the record carries it,
// FVG boxes in the record (or the box of the model a dev/opp record names),
// named price lines and zone bands. Ids only; the app turns them into
// geometry. Pure, so the node test drives it.
function stepRefs(rec, st) {
  const out = { node: rec ? rec.n || rec.k : null, run: rec ? rec.run : null, b: rec ? rec.b : null,
    levels: [], sweeps: [], boxes: [], prices: [], bands: [] };
  if (!rec || !st) return out;
  const v = rec.v || {}, epoch = st.epoch || 0, k = runKind(rec.run);
  const addLevel = (id, role) => { if (id && !out.levels.some((l) => l.id === id)) out.levels.push({ id, role }); };
  const lvl = (lid, role) => { if (lid != null && lid !== "" && isFinite(+lid)) addLevel(`L${epoch}.${+lid}`, role); };
  const addSweep = (id, role) => { if (id && runKind(id) === "S" && !out.sweeps.some((s) => s.id === id)) out.sweeps.push({ id, role }); };
  const addBox = (fvg, role, model) => {
    if (!fvg || fvg.near == null || fvg.far == null || fvg.ts == null) return;
    if (out.boxes.some((x) => x.fvg.ts === fvg.ts && x.fvg.near === fvg.near && x.fvg.far === fvg.far)) return;
    out.boxes.push({ fvg, role, model: model || null });
  };
  if (k === "L") addLevel(rec.run, "level");
  if (k === "S") {
    addSweep(rec.run, "sweep");
    if (rec.p && runKind(rec.p) === "L") addLevel(rec.p, "swept");
    else lvl(rec.run.split(".")[1], "swept");
  }
  lvl(v.lid, k === "S" ? "swept" : "level");
  lvl(v.level_id, k === "S" ? "swept" : "level");
  lvl(v.target_lid, "target");
  // Value objects one level down: a level_id names a level in the role of
  // the key holding it; near/far/ts is an FVG.
  for (const [key, x] of Object.entries(v)) {
    if (!x || typeof x !== "object" || Array.isArray(x)) continue;
    if (x.level_id != null) lvl(x.level_id, key === "sweep" ? "swept" : key === "opp" ? "opposite draw" : key === "top" ? "draw" : key);
    if (x.near != null && x.far != null) addBox(x, key === "fvg" ? "fvg" : key, v.model);
  }
  const dev = k === "D" ? st.devs.get(rec.run) : k === "O" ? st.devs.get((st.opps.get(rec.run) || {}).dev || rec.p) : null;
  if (dev && dev.sweepRun && (v.sweep || v.ext != null || v.magnitude_atr != null)) addSweep(dev.sweepRun, "swept");
  // A record about one model of a dev (retrace, try, ready, score, gates)
  // points at that model's box even when it does not repeat the FVG.
  const model = v.model || (k === "O" ? (st.opps.get(rec.run) || {}).model : null);
  if (dev && model && dev.tracks[model] && dev.tracks[model].fvg) addBox(dev.tracks[model].fvg, `${model} fvg`, model);
  for (const key of STEP_PRICE_KEYS) {
    const p = v[key];
    if (typeof p === "number" && isFinite(p) && !out.prices.some((q) => q.key === key)) out.prices.push({ key, price: p });
  }
  for (const [lo, hi, role] of STEP_BANDS) {
    if (typeof v[lo] === "number" && typeof v[hi] === "number") out.bands.push({ role, lo: Math.min(v[lo], v[hi]), hi: Math.max(v[lo], v[hi]) });
  }
  return out;
}

// Base-bar epoch -> logical index on the display bars: the bar that holds
// it, plus the fraction of a display period past that bar's open; outside
// the bars, one index per display period (overlay._x does the same).
function logicalOf(bars, tfSec, t) {
  if (!bars.length || t == null) return null;
  if (t <= bars[0].time) return (t - bars[0].time) / tfSec;
  const n = bars.length - 1;
  if (t >= bars[n].time) return n + (t - bars[n].time) / tfSec;
  let lo = 0, hi = n;
  while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (bars[mid].time <= t) lo = mid; else hi = mid - 1; }
  return lo + (t - bars[lo].time) / tfSec;
}

// Visible logical range that shows [b.t0, b.t1]. The view is at most
// max(4 x the span, 60 bars) wide, so a two-bar sweep in a three-hour view
// zooms in to be seen. A span that fits that width keeps the current view
// when already on screen, else pans with the width kept (t1 a little left
// of the right edge); a wider one zooms out on the current timeframe with a
// 5% margin each side. Null when the object has no time extent.
function frameRange(b, bars, tfSec, cur, rightOffset = 12) {
  if (!b || b.t0 == null) return null;
  const i0 = logicalOf(bars, tfSec, b.t0), i1 = logicalOf(bars, tfSec, b.t1 != null ? b.t1 : b.t0) + 1;
  const need = i1 - i0;
  const cap = Math.max(need * 4, 60);
  const width = Math.min(cur ? cur.to - cur.from : 120, cap);
  if (cur && cur.to - cur.from <= cap && i0 >= cur.from && i1 <= cur.to) return { from: cur.from, to: cur.to };
  if (need * 1.1 <= width) {
    const to = Math.min(i1 + rightOffset, i0 + width - (width - need) * 0.1);
    return { from: to - width, to };
  }
  const m = Math.max(1, need * 0.05);
  return { from: i0 - m, to: i1 + m };
}

// The series' own autoscale range widened to take in [lo, hi] plus 6% of
// the joint span each side, so a box below the candles is on screen.
function widenPriceRange(r, lo, hi) {
  if (lo == null || hi == null) return r;
  const mn = r && r.priceRange ? Math.min(r.priceRange.minValue, lo) : lo;
  const mx = r && r.priceRange ? Math.max(r.priceRange.maxValue, hi) : hi;
  const pad = Math.max((mx - mn) * 0.06, Math.abs(mx) * 1e-4);
  return { ...(r || {}), priceRange: { minValue: mn - pad, maxValue: mx + pad } };
}

// Visible range after the chart timeframe changes: the same time span (in
// new bars), with the clock bar at the same fraction across the view. At
// least `minBars` bars stay visible so 1m -> 4h does not show half a candle;
// when the span holds more than every bar, show them all.
function tfSwitchRange(cur, oldTf, newTf, oldClockIdx, newClockIdx, nBars, minBars = 40) {
  if (!cur) return null;
  const oldW = cur.to - cur.from;
  const frac = oldW > 0 ? (oldClockIdx - cur.from) / oldW : 0.9;
  let w = Math.max(minBars, (oldW * oldTf) / newTf);
  if (w >= nBars + 12) return { from: -2, to: nBars + 10 };
  const from = newClockIdx - frac * w;
  return { from, to: from + w };
}

// The tf a link asks for, if the chart offers it; otherwise null.
function chartTf(tf, offered) {
  return tf && offered.includes(tf) ? tf : null;
}

// The terms of a score: every c_* value its record carries.
function scoreTerms(v) {
  return Object.fromEntries(Object.entries(v).filter(([k]) => k.startsWith("c_")));
}

class ReplayApp {
  constructor() {
    this.$ = (id) => document.getElementById(id);
    this.manifest = null; this.asset = null;
    this.windows = new Map();   // window start -> Promise<{from,to,snapshot,records,candles}>
    this.win = null;            // current window
    this.state = null; this.recIdx = 0;
    this.clock = null;          // base bar epoch
    this.clockBars = [];        // 1m bars inside the current window's trace span
    this.displayTf = 60;
    this.runInfo = new Map();   // run id -> Promise</api/trace/run body> (records, fb, lb, children)
    // Every candle of the trace, fetched once per asset. The trace starts at
    // the engine's first bar (warmup included), and the chart draws every
    // bar from there to the clock: no bar behind the engine's state is hidden,
    // whatever day window the clock is in.
    this.candlesP = null;
    this.playing = false; this.speed = 1; this.acc = 0; this.lastFrame = 0;
    this.selRun = null; this.selCursor = 0; this.selBar = null;
    this.eventFilter = "any";
    this.diagram = null;
    // Tabs are independent: this page neither listens to nor posts to other
    // tabs. Replay tabs used to follow each other's opens on the same asset,
    // which collapsed two unrelated debugging sessions onto one frame.
    this.reduced = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  }

  async start() {
    this._initChart();
    this._bindUi();
    try {
      this.manifest = await api("manifest", PARAMS.get("asset") ? { asset: PARAMS.get("asset") } : {});
    } catch (e) { return this._fatal(`trace manifest: ${e.message}`); }
    const m = this.manifest;
    if (m.missing) return this._fatal(m.reason || `trace ${TRACE_PARAM} is not on this server`);
    if (!m.available) return this._fatal("No trace for the current backtest. Open a backtest trade's \"replay decision\" on the trades page, or run one with a trace (scripts/backtest.sh).");
    if (m.stale) this.$("stale").hidden = false;
    const assets = Array.isArray(m.assets) ? m.assets : Object.keys(m.assets || {});
    const sel = this.$("asset");
    sel.innerHTML = assets.map((a) => `<option>${esc(a)}</option>`).join("");
    this.asset = PARAMS.get("asset") && assets.includes(PARAMS.get("asset")) ? PARAMS.get("asset") : assets[0];
    sel.value = this.asset;
    this.from = this._ts(m.from); this.to = this._ts(m.to);
    this.$("uid").textContent = m.uid || m.strategy || "";
    this.levelFields = m.snap_level_fields; this.devFields = m.snap_dev_fields;
    api("diagram").then((d) => this._initDiagram(d)).catch((e) => {
      this.$("flow").innerHTML = `<div class="empty">diagram: ${esc(e.message)}</div>`;
    });
    const f = parseFrame(PARAMS);
    this.traceId = m.trace_id || null;
    if (f.trace && this.traceId && f.trace !== this.traceId) {
      const w = this.$("link-mismatch");
      w.textContent = `link is for trace ${f.trace}; loaded trace is ${this.traceId}. The frame below may not be the one linked.`;
      w.hidden = false;
    }
    this._showIdentity(identityNote(m.checks, f.run));
    const tf = chartTf(f.tf, [...this.$("tf").options].map((o) => +o.value));
    if (tf) { this.displayTf = tf; this.$("tf").value = String(tf); }
    this.families = parseFamilies(f.levels);
    this.overlay.families = this.families;
    this._paintFamilies();
    this.msMode = f.ms;
    this.overlay.msMode = f.ms;
    this._paintMs();
    this.marksOff = f.mk === "off";
    this.overlay.marksOff = this.marksOff;
    this._paintMarks();
    this.plays = f.play;
    this.focusOn = f.play.length > 0 && f.focus !== "off";
    await this.seek(f.b != null ? f.b : this.from);
    // A run named in the URL opens at n when given, else at its verdict on
    // this bar, not its first node.
    if (f.run) {
      this.selectRun(f.run, { cursor: f.n != null ? f.n : "last" });
    } else if (this.focusOn && this.plays.length) {
      this._normalizePlays();
      this._frame(this.plays[0]);
      this.render(true);
    }
    this._urlReady = true;
    this._syncUrl();
  }

  _showIdentity(note) {
    const el = this.$("identity");
    if (!el || !note) return;
    el.textContent = note.text;
    el.title = note.title || "";
    el.className = "identity " + (note.ok ? "ok" : "bad");
    el.hidden = false;
  }

  // The frame on screen as a URL. replaceState, not pushState: stepping bar
  // by bar must not fill the back button with thousands of entries.
  frameUrl() {
    // A run is only part of the frame while it has records on its bar in the
    // loaded window; a selection kept across a seek to an empty bar is not.
    const run = this.selRun && this._selRecs().length ? this.selRun : null;
    const q = frameQuery({ trace: this.traceId, asset: this.asset, b: this.clock, run,
                           n: run ? this._cursorIndex() : null, tf: this.displayTf,
                           levels: familiesParam(this.families), ms: this.msMode, mk: this.marksOff ? "off" : null,
                           play: this.plays.length ? this.plays.join(",") : null,
                           focus: this.plays.length && !this.focusOn ? "off" : null, mock: MOCK });
    return `${location.pathname}?${q}`;
  }

  // ── play focus ───────────────────────────────────────────────────────────
  // The plays list (right panel) ticks plays into the focus set; the header
  // button (F) turns focus on and off without losing the set. With focus on
  // the chart draws the focused plays' sweep, level, structure break, FVG
  // box and trade, and nothing else of the strategy's.
  togglePlay(key) {
    if (!key) return;
    const i = this.plays.indexOf(key);
    if (i >= 0) this.plays.splice(i, 1); else { this.plays.push(key); this.focusOn = true; }
    if (!this.plays.length) this.focusOn = false;
    this._afterFocus();
  }
  toggleFocus() {
    if (!this.plays.length) {
      const key = this.state ? playKey(this.state, this.selRun || this.overlay.selectedId) : null;
      if (!key) { this._flashFocus("select a play first"); return; }
      this.plays.push(key);
      this.focusOn = true;
    } else this.focusOn = !this.focusOn;
    this._afterFocus();
  }
  _afterFocus() {
    this._markerSig = null;
    if (this.focusOn) this._autoSelect(true);
    this.render(true);
  }
  _flashFocus(msg) {
    const b = this.$("focus-btn");
    if (!b) return;
    b.title = msg; b.classList.add("warn");
    setTimeout(() => b.classList.remove("warn"), 900);
  }
  // A link may name a play by its opportunity before the fold knows the dev;
  // once it does, the play is keyed by the dev.
  _normalizePlays() {
    if (!this.state || !this.plays.length) return;
    const out = [];
    for (const k of this.plays) { const n = playKey(this.state, k) || k; if (!out.includes(n)) out.push(n); }
    this.plays = out;
  }
  // Union of the focused plays' members, or null when focus is off.
  _focusIds() {
    if (!this.focusOn || !this.plays.length || !this.state) return null;
    const ids = new Set();
    for (const k of this.plays) {
      if (runKind(k) === "D" && !this.state.devs.has(k)) this._want(k);
      for (const id of playMembers(this.state, k, this._recsOf(k))) ids.add(id);
    }
    return ids;
  }
  // Fetch a run's own records once; redraw when they land.
  _want(r) {
    if (!r || this._recsOf(r) || this.runInfo.has(r) || (this._stepMiss || (this._stepMiss = new Set())).has(r)) return;
    this._runInfo(r).then(() => this.render(false)).catch(() => this._stepMiss.add(r));
  }
  _paintFocus() {
    const b = this.$("focus-btn");
    if (!b) return;
    const on = this.focusOn && this.plays.length > 0;
    b.classList.toggle("on", on);
    b.setAttribute("aria-pressed", on ? "true" : "false");
    const n = b.querySelector(".n");
    if (n) n.textContent = this.plays.length ? String(this.plays.length) : "";
    b.title = this.plays.length
      ? `${on ? "Showing only" : "Focus off; ticked"}: ${this.plays.join(", ")}. Click (F) to ${on ? "show everything" : "show only the ticked plays"}.`
      : "Show only one play (its sweep, level, break, FVG box and trade). Tick plays in the panel, or select a run and press F.";
  }

  // ── level families ───────────────────────────────────────────────────────
  _famOn(source) { return !this.families || this.families[levelFamily(source)] !== false; }
  toggleFamily(fam) {
    if (!LEVEL_FAMILIES.includes(fam)) return;
    const cur = this.families || parseFamilies(null);
    this.families = { ...cur, [fam]: cur[fam] === false };
    this.overlay.families = this.families;
    this._paintFamilies();
    this.overlay.update();
    this._renderContext();
    this._syncUrl();
  }
  // ── chart markers ────────────────────────────────────────────────────────
  // Sweep arrows, trigger and ignored-sweep dots, crossing triangles and
  // re-entry dots. Off keeps only trade fill / exit markers; mk=off in the
  // frame link.
  toggleMarks() {
    this.marksOff = !this.marksOff;
    this.overlay.marksOff = this.marksOff;
    this._paintMarks();
    this._markerSig = null;
    this.render();
    this._syncUrl();
  }
  _paintMarks() {
    const b = this.$("mk-btn");
    if (!b) return;
    b.classList.toggle("on", !this.marksOff);
    b.setAttribute("aria-pressed", this.marksOff ? "false" : "true");
  }
  // ── market structure ─────────────────────────────────────────────────────
  cycleMs() {
    this.msMode = nextMs(this.msMode);
    this.overlay.msMode = this.msMode;
    this._paintMs();
    this.overlay.update();
    this._syncUrl();
  }
  _paintMs() {
    const b = this.$("ms-btn");
    if (!b) return;
    const on = !!this.msMode;
    b.classList.toggle("on", on);
    b.setAttribute("aria-pressed", on ? "true" : "false");
    b.firstChild.textContent = on ? `structure ${this.msMode.toUpperCase()}+` : "structure";
    const n = b.querySelector(".n");
    if (n) {
      const tf = Object.keys(TF_SEC).find((k) => TF_SEC[k] === this.displayTf);
      n.textContent = on && this.state ? String(msVisible(this.state.ms.values(), this.displayTf, MS_MIN_TIER[this.msMode]).filter((p) => p.taken_ts == null).length) : "";
      b.title = `market structure on the ${tf || "chart"} timeframe: STH/STL (3-bar swing), ITH/ITL (ST with a lower ST each side, or a rebalanced gap), LTH/LTL (reaction off a higher-timeframe level), T4+ (fractal above LT). Click cycles off / IT+ / ST+ / LT+. The count is untaken points drawn.`;
    }
  }
  // The toggles show their state and, once a state is folded, how many active
  // levels each family holds at the clock.
  _paintFamilies() {
    const counts = this.state ? familyCounts(this.state.activeLevels()) : null;
    for (const b of document.querySelectorAll(".lv-fam[data-fam]")) {
      const fam = b.dataset.fam, on = !this.families || this.families[fam] !== false;
      b.classList.toggle("on", on);
      b.setAttribute("aria-pressed", on ? "true" : "false");
      const n = b.querySelector(".n");
      if (n) n.textContent = counts ? String(counts[fam]) : "";
    }
  }
  _syncUrl() {
    if (!this._urlReady || this.playing || typeof history === "undefined") return;
    const url = this.frameUrl();
    if (url !== location.pathname + location.search) history.replaceState(null, "", url);
  }
  async copyLink() {
    this._syncUrl();
    const href = location.origin + this.frameUrl();
    const btn = this.$("copy-link");
    try { await navigator.clipboard.writeText(href); btn.textContent = "copied"; }
    catch { window.prompt("Frame link", href); }
    setTimeout(() => { btn.textContent = "Link"; }, 1200);
  }

  _ts(x) { return typeof x === "number" ? x : Math.floor(Date.parse(/[zZ]|[+-]\d\d:?\d\d$/.test(x) ? x : x + "Z") / 1000); }
  _fatal(msg) { this.$("chart").innerHTML = `<div class="empty">${esc(msg)}</div>`; }

  // ── windows ──────────────────────────────────────────────────────────────
  // One window per UTC day of the trace (the server caps a window at 2 days).
  _winStart(b) { return Math.max(this.from, b - (b % DAY)); }
  _loadWindow(start) {
    if (!this.windows.has(start)) {
      const from = start, to = Math.min(this.to, start - (start % DAY) + DAY - 60);
      const p = Promise.all([
        api("window", { asset: this.asset, from, to }),
        this._allCandles(),
      ]).then(([w, all]) => ({ from, to, snapshot: w.snapshot, records: w.records || [],
                               candles: all.filter((c) => c.time <= to) }));
      p.catch(() => this.windows.delete(start));
      this.windows.set(start, p);
    }
    return this.windows.get(start);
  }
  _allCandles() {
    if (!this.candlesP) {
      const p = api("chart", { asset: this.asset, entry: this.from, exit: this.to, pad_minutes: 0, source: "backtest" })
        .then((ch) => ch.candles || []);
      p.catch(() => { if (this.candlesP === p) this.candlesP = null; });
      this.candlesP = p;
    }
    return this.candlesP;
  }
  _nextWindowStart() { const s = this.win.to - (this.win.to % DAY) + DAY; return s <= this.to ? s : null; }

  // ── clock ────────────────────────────────────────────────────────────────
  async seek(b, opts = {}) {
    b = Math.max(this.from, Math.min(this.to, b));
    const start = this._winStart(b);
    const win = await this._loadWindow(start);
    if (this.win !== win) {
      this.win = win;
      this.clockBars = win.candles.filter((c) => c.time >= win.from && c.time <= win.to);
      this.allBars = win.candles;
    }
    // Snap to an actual bar at or before b (weekends, gaps).
    let bar = null;
    for (const c of this.clockBars) { if (c.time <= b) bar = c; else break; }
    if (!bar) bar = this.clockBars[0];
    if (!bar) return;
    const t0 = performance.now();
    const { state, index } = foldTo(win.snapshot, win.records, bar.time, { levelFields: this.levelFields, devFields: this.devFields });
    this.state = state; this.recIdx = index; this.clock = bar.time;
    this.lastFoldMs = performance.now() - t0;
    this._setSeriesData();
    if (!opts.keepSelection) this._autoSelect();
    this.render(true);
    this._prefetch();
  }

  // Change the chart timeframe, keeping the time span on screen and the clock
  // where it was (1m bar spacing on 4h candles would cram them at the edge).
  setTf(tf) {
    const ts = this.chart.timeScale();
    const cur = ts.getVisibleLogicalRange();
    const oldTf = this.displayTf, oldIdx = logicalOf(this.displayBars, oldTf, this.clock);
    this.displayTf = tf;
    this._setSeriesData();
    this._markerSig = null;
    const r = tfSwitchRange(cur, oldTf, tf, oldIdx, logicalOf(this.displayBars, tf, this.clock), this.displayBars.length);
    if (r) ts.setVisibleLogicalRange(r);
    this.render(false);
  }

  _setSeriesData() {
    const shown = this.allBars.filter((c) => c.time <= this.clock);
    this.displayBars = aggregate(shown, this.displayTf);
    this.series.setData(this.displayBars);
  }

  // Forward one base bar without a refold: fold just that bar's records and
  // update the last candle. Returns false at the end of the window.
  _stepFast() {
    const i = this.clockBars.findIndex((c) => c.time > this.clock);
    if (i < 0) return false;
    const bar = this.clockBars[i];
    const recs = this.win.records;
    while (this.recIdx < recs.length && recs[this.recIdx].b <= bar.time) this.state.apply(recs[this.recIdx++]);
    this.state.b = bar.time;
    this.clock = bar.time;
    const t = bar.time - (bar.time % this.displayTf);
    const last = this.displayBars[this.displayBars.length - 1];
    if (last && last.time === t) {
      last.high = Math.max(last.high, bar.high); last.low = Math.min(last.low, bar.low); last.close = bar.close;
      this.series.update({ ...last });
    } else {
      const nb = { time: t, open: bar.open, high: bar.high, low: bar.low, close: bar.close };
      this.displayBars.push(nb); this.series.update(nb);
    }
    return true;
  }

  async stepForward(n = 1) {
    for (let k = 0; k < n; k++) {
      if (!this._stepFast()) {
        const ns = this._nextWindowStart();
        if (ns == null) { this.pause(); break; }
        await this.seek(ns);
      }
    }
    this._autoSelect();
    this.render(true);
    this._prefetch();
  }
  async stepBack() {
    const i = this.clockBars.findIndex((c) => c.time >= this.clock);
    if (i > 0) return this.seek(this.clockBars[i - 1].time);
    if (this.win.from > this.from) return this.seek(this.win.from - 60);
  }
  _prefetch() {
    if (!this.win) return;
    if (this.clock - this.win.from > (this.win.to - this.win.from) / 2) {
      const ns = this._nextWindowStart();
      if (ns != null) this._loadWindow(ns);
    }
  }

  // Next bar after the clock that carries a matching event, across windows.
  async jumpNext(pred) {
    let win = this.win, after = this.clock;
    for (let hop = 0; hop < 40 && win; hop++) {
      const r = win.records.find((x) => x.b > after && !QUIET_KINDS.has(x.k) && pred(x));
      if (r) return this.seek(r.b);
      const ns = win.to - (win.to % DAY) + DAY;
      if (ns > this.to) break;
      win = await this._loadWindow(ns); after = ns - 1;
    }
  }
  _eventPred() {
    const f = this.eventFilter;
    if (f === "sweep") return (r) => r.k === "sw.final";
    if (f === "trigger") return (r) => r.k === "trg.fire";
    if (f === "opp") return (r) => r.k === "opp.min" || r.k === "adm.result";
    if (f === "trade") return (r) => r.k.startsWith("book.") && r.k !== "book.skipped";
    return () => true;
  }

  // ── transport ────────────────────────────────────────────────────────────
  play() {
    if (this.playing) return;
    this.playing = true; this.acc = 0; this.lastFrame = performance.now();
    this.$("play").textContent = "❚❚"; this.$("play").classList.add("on");
    const frame = async (ts) => {
      if (!this.playing) return;
      this.acc += ((ts - this.lastFrame) / 1000) * this.speed;
      this.lastFrame = ts;
      const n = Math.floor(this.acc);
      if (n > 0) {
        this.acc -= n;
        let k = 0;
        for (; k < n; k++) if (!this._stepFast()) break;
        if (k < n) {
          // Window edge: load the next day, keep playing from it.
          const ns = this._nextWindowStart();
          if (ns == null) { this.pause(); this.render(true); return; }
          this.playing = false;
          await this.seek(ns);
          this.playing = true; this.lastFrame = performance.now();
        }
        this._autoSelect();
        // One overlay redraw per frame; the diagram only at 5 bars/s or slower.
        this.render(this.speed <= 5);
        this._prefetch();
      }
      requestAnimationFrame(frame);
    };
    requestAnimationFrame(frame);
  }
  pause() {
    if (!this.playing) return;
    this.playing = false;
    this.$("play").textContent = "▶"; this.$("play").classList.remove("on");
    this.render(true);
  }
  setSpeed(s) {
    this.speed = Math.max(0.5, Math.min(200, s));
    this.$("speed").value = String(Math.log(this.speed));
    this.$("speed-val").textContent = `${this.speed < 1 ? this.speed : Math.round(this.speed)}×`;
    for (const b of document.querySelectorAll(".spd")) b.classList.toggle("on", +b.dataset.s === this.speed);
  }

  // ── chart ────────────────────────────────────────────────────────────────
  _initChart() {
    const el = this.$("chart");
    const LW = window.LightweightCharts;
    this.chart = LW.createChart(el, {
      autoSize: true,
      layout: { background: { color: "#0b0b0d" }, textColor: "#ebe9e2", fontFamily: getComputedStyle(document.body).fontFamily, fontSize: 11 },
      grid: { vertLines: { color: "#1b1b1d" }, horzLines: { color: "#1b1b1d" } },
      rightPriceScale: { borderColor: "#3a3a38" },
      timeScale: { borderColor: "#3a3a38", timeVisible: true, secondsVisible: false, rightOffset: 12,
        // Replay reasons in ET, like the script; the axis agrees with the clock.
        tickMarkFormatter: (t) => etHM(t) },
      localization: { timeFormatter: (t) => `${etParts(t).date} ${etHM(t)} ET` },
      crosshair: { mode: LW.CrosshairMode.Normal },
    });
    this.series = this.chart.addCandlestickSeries({
      upColor: "#37d67a", downColor: "#ff5d52", borderUpColor: "#37d67a", borderDownColor: "#ff5d52",
      wickUpColor: "#37d67a", wickDownColor: "#ff5d52", priceLineVisible: false, lastValueVisible: true,
      // While an object picked from the panel is framed, the price scale
      // takes in its prices too, not just the candles.
      autoscaleInfoProvider: (orig) => {
        const r = orig();
        return this.priceFrame ? widenPriceRange(r, this.priceFrame.lo, this.priceFrame.hi) : r;
      },
    });
    // Framing lasts until the user pans or zooms the chart themselves.
    const unframe = () => { this.priceFrame = null; };
    el.addEventListener("wheel", unframe, { passive: true });
    el.addEventListener("pointerdown", unframe);
    this.overlay = new ReplayOverlay();
    this.overlay.reducedMotion = this.reduced;
    this.series.attachPrimitive(this.overlay);
    this.chart.subscribeClick((p) => {
      if (!p.hoveredObjectId) return;
      const id = String(p.hoveredObjectId);
      // The MSS line is not a run: a click pins (or unpins) its tag.
      if (id.startsWith(MSS_HIT)) { this.overlay.mssPinned = this.overlay.mssPinned === id ? null : id; this.overlay.update(); return; }
      this.select(id, { frame: true });
    });
    this.chart.subscribeCrosshairMove((p) => {
      const id = p.hoveredObjectId ? String(p.hoveredObjectId) : null;
      if (id !== this.overlay.hoverId) { this.overlay.hoverId = id; this.overlay.update(); }
      this._tooltip(id, p.point);
    });
  }

  _timeOf(b) { return b - (b % this.displayTf); }

  // Select a chart object (level, dev, crossing, sweep, opportunity): the
  // chart draws it in the highlight colour, its panel row shows selected, and
  // the debugger follows it. With frame, pan/zoom so it is fully on screen.
  select(id, opts = {}) {
    this.selectRun(id, { frame: opts.frame !== false });
  }

  // Every way of selecting a run ends here: the chart highlights it (and its
  // parent chain in a secondary colour) and, with frame, brings it on screen.
  // Sweeps and levels the folded state no longer holds are drawn from their
  // own trace records, fetched once per run.
  _focusSel(id, opts = {}) {
    this.overlay.selectedId = id;
    this.overlay.highlight = null;
    if (!id) return;
    if (opts.frame !== false) this._frame(id);
    // The run itself (its records, and the server's parent chain), then the
    // sweeps and levels up its chain; redraw (and reframe) as they land.
    const fetchChain = () => {
      for (const r of this._chainOf(id)) {
        if (!["S", "L"].includes(runKind(r)) || this._recsOf(r)) continue;
        this._runInfo(r).then(() => { if (this.overlay.selectedId === id) this.render(false); }).catch(() => {});
      }
    };
    if (this._recsOf(id)) fetchChain();
    else this._runInfo(id).then(() => {
      if (this.overlay.selectedId !== id) return;
      if (opts.frame !== false) this._frame(id);
      fetchChain();
      this.render(false);
    }).catch(() => {});
  }

  _runInfo(id) {
    if (!this.runInfo.has(id)) {
      const p = api("run", { asset: this.asset, run: id });
      p.then((d) => { p.done = d; }).catch(() => this.runInfo.delete(id));
      this.runInfo.set(id, p);
    }
    return this.runInfo.get(id);
  }
  // The price step: labels and the price axis both write prices to it.
  _setTick(tick) {
    if (tick === this.overlay.tick && this._tickSet) return;
    this._tickSet = true;
    this.overlay.tick = tick;
    const precision = tickDecimals(tick);
    if (this.series) this.series.applyOptions({ priceFormat: { type: "price", precision, minMove: tick } });
  }
  _recsOf(id) { const p = this.runInfo.get(id); return p && p.done ? p.done.records : null; }

  // Parents of a run (level <- sweep <- dev <- opp), from the fold, topped up
  // with what the sweep geometry knows when the fold lost the link.
  _chainOf(id) {
    const st = this.state, out = st.chain(id);
    const p = this.runInfo.get(id);
    for (const c of (p && p.done && p.done.chain) || []) if (c.present && !out.includes(c.run)) out.push(c.run);
    if (runKind(id) === "D") { const d = st.devs.get(id); if (d && d.sweepRun && !out.includes(d.sweepRun)) out.push(d.sweepRun); }
    for (const r of [id, ...out]) {
      if (runKind(r) !== "S") continue;
      const g = sweepGeom(st, r, this._recsOf(r), this.clock);
      if (g && g.level && !out.includes(g.level) && g.level !== id) out.push(g.level);
    }
    return out;
  }

  // What the overlay draws for the selection: sweeps and levels as geometry.
  _picks() {
    const sel = this.overlay.selectedId;
    if (!sel || !this.state) return [];
    const out = [], seen = new Set();
    const add = (id, role) => {
      if (seen.has(id)) return; seen.add(id);
      const k = runKind(id), recs = this._recsOf(id);
      const g = k === "S" ? sweepGeom(this.state, id, recs, this.clock) : k === "L" ? levelGeom(this.state, id, recs, this.clock) : null;
      if (g) out.push({ id, role, kind: k, g });
    };
    add(sel, "sel");
    for (const r of this._chainOf(sel)) add(r, "chain");
    return out;
  }

  // Find box: a run id or shorthand (101, #101, L101, S101, D32). Seeks when
  // the object starts after the clock or is a dev/opp the fold does not hold.
  async find(q) {
    const msg = this.$("find-msg");
    msg.textContent = "";
    const ref = parseRef(q, this.state ? this.state.epoch : 0);
    if (!ref) { msg.textContent = "try 101, L101, S101, D32 or a run id"; return; }
    try {
      let id = ref.id;
      if (ref.sweepOf) {
        const L = await this._runInfo(ref.sweepOf);
        id = pickSweep(L.children, this.clock);
        if (!id) throw new Error(`no sweep of ${ref.sweepOf}`);
      }
      const info = await this._runInfo(id);
      const k = runKind(id);
      const held = k === "S" || k === "L" || (k === "D" ? this.state.devs.has(id) : k === "O" ? this.state.opps.has(id) : false);
      if (info.fb > this.clock || !held) await this.seek(info.lb, { keepSelection: true });
      this.selectRun(id, { cursor: "last" });
      msg.textContent = id;
    } catch (e) {
      msg.textContent = /404|not in trace/.test(e.message) ? `${ref.id || ref.sweepOf} is not in this trace` : e.message;
    }
  }

  _frame(id) {
    const b = objectBounds(this.state, id, this.clock, this._recsOf(id));
    if (!b) return;
    const ts = this.chart.timeScale();
    const r = frameRange(b, this.displayBars, this.displayTf, ts.getVisibleLogicalRange(), ts.options().rightOffset);
    this.priceFrame = b.lo != null ? { lo: b.lo, hi: b.hi } : null;
    this.chart.priceScale("right").applyOptions({ autoScale: true });
    if (r) ts.setVisibleLogicalRange(r);
  }

  focus(ref) {
    // From a context row or a value-card link: select and frame an object,
    // pan to a bar, or mark a price.
    const sel = { frame: true };
    if (ref.sel) return this.select(ref.sel, sel);
    if (ref.run) return this.select(ref.run, sel);
    if (ref.lid != null) return this.select(`L${this.state.epoch}.${ref.lid}`, sel);
    const hl = {};
    if (ref.price != null) {
      hl.price = ref.price;
      this.priceFrame = { lo: ref.price, hi: ref.price };
      this.chart.priceScale("right").applyOptions({ autoScale: true });
    }
    if (ref.ts != null) {
      hl.t = ref.ts;
      const i = this.displayBars.findIndex((c) => c.time >= this._timeOf(ref.ts));
      if (i >= 0) {
        const r = this.chart.timeScale().getVisibleLogicalRange();
        const span = r ? r.to - r.from : 120;
        this.chart.timeScale().setVisibleLogicalRange({ from: i - span / 2, to: i + span / 2 });
      }
    }
    this.overlay.highlight = Object.keys(hl).length ? hl : null;
    this.overlay.update();
  }

  // ── runs & debugger selection ────────────────────────────────────────────
  _barRuns(b = this.clock) { return this.win ? runsAtBar(this.win.records, b) : []; }

  // Keep a selection on the bar if it still has records here; otherwise pick
  // the first decision run of the bar so the diagram always shows something.
  // With focus on, a run of a focused play wins; a bar without one keeps a
  // focused selection and never switches to another play's run.
  _autoSelect() {
    const runs = this._barRuns();
    const fids = this._focusIds();
    if (fids) {
      if (this.selRun && fids.has(this.selRun)) {
        if (runs.some((r) => r.run === this.selRun)) { this.selBar = this.clock; return; }
      }
      const mine = runs.filter((r) => fids.has(r.run));
      if (mine.length) { this.selRun = mine[0].run; this.selCursor = 0; this.selBar = this.clock; return; }
      if (!this.selRun || !fids.has(this.selRun)) { this.selRun = this.plays[0]; this.selCursor = 0; this.selBar = this.clock; this._focusSel(this.selRun, { frame: false }); }
      return;
    }
    if (this.selRun && runs.some((r) => r.run === this.selRun)) { this.selBar = this.clock; return; }
    if (this.selRun && this.selBar != null && this.selBar !== this.clock && !runs.length) return;
    if (runs.length) { this.selRun = runs[0].run; this.selCursor = 0; this.selBar = this.clock; }
  }

  selectRun(run, opts = {}) {
    const recs = this.win.records.filter((r) => r.run === run && r.b <= this.clock);
    this.selRun = run;
    if (recs.length) {
      const atClock = recs.filter((r) => r.b === this.clock);
      this.selBar = atClock.length ? this.clock : recs[recs.length - 1].b;
    } else this.selBar = this.clock;
    this.selCursor = typeof opts.cursor === "number" && opts.cursor >= 0 ? opts.cursor : 0;
    if (opts.cursor === "last") {
      // The verdict: the last record on this bar whose node is on the diagram.
      // Book echoes and other off-diagram records trail it and are not the point.
      const here = this.win.records.filter((r) => r.run === run && r.b === this.selBar && !QUIET_KINDS.has(r.k));
      let i = here.length - 1;
      while (i > 0 && (!here[i].n || here[i].n.startsWith("x_"))) i--;
      this.selCursor = Math.max(0, i);
    }
    this._focusSel(run, { frame: opts.frame });
    this.render(true);
    if (this.diagram) this.diagram.scrollToCurrent();
  }

  _cursorIndex() {
    const len = this._selRecs().length;
    return len ? Math.max(0, Math.min(this.selCursor, len - 1)) : 0;
  }

  _selRecs() {
    if (!this.selRun || !this.win) return [];
    return this.win.records.filter((r) => r.run === this.selRun && r.b === this.selBar && !QUIET_KINDS.has(r.k));
  }

  // PgUp/PgDn inside a run; past the last record go to the next run, past the last
  // run to the next bar with events. There the run being followed stays
  // selected if it goes on (a trade stepped from its decision to its fill stays
  // the trade, whatever else ended on that bar); else the bar's first run.
  async stepNode(dir) {
    const recs = this._selRecs();
    const runs = this._barRuns(this.selBar);
    const ri = runs.findIndex((r) => r.run === this.selRun);
    const c = Math.min(this.selCursor, recs.length - 1) + dir;
    if (c >= 0 && c < recs.length) { this.selCursor = c; this.render(true); this.diagram && this.diagram.scrollToCurrent(); return; }
    if (dir > 0) {
      if (ri >= 0 && ri < runs.length - 1) { this.selRun = runs[ri + 1].run; this.selCursor = 0; }
      else {
        const was = this.selRun;
        await this.jumpNext(() => true);
        const r2 = this._barRuns();
        if (r2.length) { this.selRun = (r2.find((r) => r.run === was) || r2[0]).run; this.selCursor = 0; this.selBar = this.clock; }
      }
    } else if (ri > 0) { this.selRun = runs[ri - 1].run; this.selCursor = Infinity; }
    if (this.selRun !== this.overlay.selectedId) this._focusSel(this.selRun);
    this.render(true);
    this.diagram && this.diagram.scrollToCurrent();
  }

  stepRun(dir) {
    const runs = this._barRuns(this.selBar);
    if (!runs.length) return;
    let ri = runs.findIndex((r) => r.run === this.selRun) + dir;
    ri = (ri + runs.length) % runs.length;
    this.selRun = runs[ri].run; this.selCursor = 0;
    this._focusSel(this.selRun);
    this.render(true);
    this.diagram && this.diagram.scrollToCurrent();
  }

  // Next / previous bar of the selected run; the clock moves with it.
  // The run's own records come from the server (all of them), so the next bar
  // is found even when it lies in another day's window.
  async stepRunBar(dir) {
    if (!this.selRun) return;
    let all = this.win ? this.win.records.filter((r) => r.run === this.selRun) : [];
    try { const d = await this._runInfo(this.selRun); if (d && d.records && d.records.length) all = d.records; } catch (e) { /* window records */ }
    const recs = all.filter((r) => !QUIET_KINDS.has(r.k)).sort((a, b) => a.b - b.b);
    const r = dir > 0 ? recs.find((x) => x.b > this.selBar) : [...recs].reverse().find((x) => x.b < this.selBar);
    if (!r) return;
    const run = this.selRun;
    await this.seek(r.b, { keepSelection: true });
    this.selRun = run; this.selBar = r.b; this.selCursor = 0;
    this.render(true);
  }

  // Step out: to the parent run at the bar where it handed over.
  async stepOut() {
    const p = this.state.parents.get(this.selRun) || (this._selRecs()[0] || {}).p;
    if (!p) return;
    const recs = this.win.records.filter((r) => r.run === p && r.b <= this.selBar && !QUIET_KINDS.has(r.k));
    if (recs.length) {
      const last = recs[recs.length - 1];
      if (last.b !== this.clock) await this.seek(last.b, { keepSelection: true });
      this.selRun = p; this.selBar = last.b; this.selCursor = Infinity;
    } else { this.selRun = p; this.selBar = this.clock; this.selCursor = 0; }
    this._focusSel(p);
    this.render(true);
    this.diagram && this.diagram.scrollToCurrent();
  }

  // Step in: the child a spawning node started (track -> D, trig -> O, exit -> W).
  async stepIn() {
    const recs = this._selRecs();
    const cur = recs[Math.min(this.selCursor, recs.length - 1)];
    const child = this.win.records.find((r) => r.p === this.selRun && r.b >= (cur ? cur.b : this.selBar) && r.run !== this.selRun && !QUIET_KINDS.has(r.k));
    if (!child) return;
    if (child.b !== this.clock) await this.seek(child.b, { keepSelection: true });
    this.selRun = child.run; this.selBar = child.b; this.selCursor = 0;
    this._focusSel(child.run);
    this.render(true);
    this.diagram && this.diagram.scrollToCurrent();
  }

  // The diagram's current box as chart geometry: the levels, sweeps, model
  // boxes, prices and zones its record refers to (stepRefs). Levels and
  // sweeps the fold no longer holds come from their own records, fetched
  // once, with a redraw when they land.
  _stepGeom() {
    const recs = this._selRecs();
    if (!recs.length || !this.state) return null;
    const rec = recs[this._cursorIndex()];
    const refs = stepRefs(rec, this.state);
    const geom = (id) => {
      const k = runKind(id), r = this._recsOf(id);
      const g = k === "S" ? sweepGeom(this.state, id, r, this.clock) : levelGeom(this.state, id, r, this.clock);
      if (!g && !r && !(this._stepMiss || (this._stepMiss = new Set())).has(id) && !this.runInfo.has(id)) {
        this._runInfo(id).then(() => this.render(false)).catch(() => this._stepMiss.add(id));
      }
      return g;
    };
    const levels = refs.levels.map((l) => ({ ...l, g: geom(l.id) })).filter((l) => l.g);
    const sweeps = refs.sweeps.map((s) => ({ ...s, g: geom(s.id) })).filter((s) => s.g);
    return { ...refs, levels, sweeps };
  }

  // The sweep behind the selected run (dev, opportunity, trade or the sweep
  // itself) as chart geometry, with the swept level's pivot, source and
  // significance. From the sweep's run when the fold or its records hold it,
  // else from the summary the dev was born with; fetched once when missing.
  _triggerGeom() { return this._triggerGeomOf(this.selRun || this.overlay.selectedId); }

  // The sweep behind every trade the clock has reached, so each trade on the
  // chart shows the level it was taken off without being selected. The
  // selected trade's sweep is the full trigger layer and is left out here.
  _tradeSweepGeoms(skip) {
    const st = this.state, out = [];
    if (!st) return out;
    for (const t of st.trades.values()) {
      if (t.placed_b == null || t.placed_b > this.clock) continue;
      const g = this._triggerGeomOf(t.id);
      if (!g || g.price == null || (skip && (g.id === skip.id || g.level === skip.level))) continue;
      if (!out.some((x) => x.id === g.id)) out.push({ ...g, trade: t.id });
    }
    return out;
  }

  _triggerGeomOf(sel) {
    const st = this.state;
    if (!st || !sel) return null;
    const id = triggerSweep(st, sel), d = triggerDev(st, sel);
    const want = (r) => {
      if (r && !this._recsOf(r) && !this.runInfo.has(r) && !(this._stepMiss || (this._stepMiss = new Set())).has(r)) {
        this._runInfo(r).then(() => this.render(false)).catch(() => this._stepMiss.add(r));
      }
    };
    let g = id ? sweepGeom(st, id, this._recsOf(id), this.clock) : null;
    if (id && !g) want(id);
    // A dev born on an earlier day is not in this window's fold: its sweep
    // comes from the dev's own records.
    let dsw = d && d.sweep;
    if (d && !dsw) {
      const recs = this._recsOf(d.id);
      if (!recs) want(d.id);
      const sr = recs && recs.find((r) => setupStep(r.k) === "setup.sweep" || r.k === "dev.new");
      if (sr && setupStep(sr.k) === "setup.sweep") {
        const tf = sr.v.tf || sr.tf;
        dsw = { ...sr.v, start_ts: sr.v.start_ts != null ? sr.v.start_ts : sr.t, born_b: sr.b,
                close: sr.t != null && TF_SEC[tf] ? sr.t + TF_SEC[tf] : sr.b };
      }
      else if (sr && sr.v && sr.v.sweep) dsw = { ...sr.v.sweep, born_b: sr.b };
    }
    if (!g && dsw && dsw.level_price != null) {
      const sw = dsw;
      g = { id: d.sweepRun, lid: sw.level_id, tf: d.tf, level: sw.level_id != null ? `L${st.epoch || 0}.${sw.level_id}` : null,
            start: sw.start_ts, price: sw.level_price, extreme: sw.extreme_price, extreme_ts: sw.extreme_ts != null ? sw.extreme_ts : sw.start_ts,
            end: d.born_b != null ? d.born_b : sw.born_b != null ? sw.born_b : this.clock, close: sw.close != null ? sw.close : null,
            how: null, magnitude_atr: sw.magnitude_atr, lts: null, source: sw.level_source };
    }
    if (!g) return null;
    const L = g.level ? levelGeom(st, g.level, this._recsOf(g.level), this.clock) : null;
    if (g.level && !L) want(g.level);
    const sw = dsw || {};
    return { ...g, dir: d ? d.dir || sw.dir || null : null,
      lts: L && L.lts != null ? L.lts : g.lts,
      source: g.source || (L && L.source) || sw.level_source || null,
      sig: L && L.sig != null ? L.sig : sw.level_sig != null ? sw.level_sig : null };
  }

  // The structure level the selected setup broke (its launch swing), from
  // the dev's records in this window, or its own run's records when it was
  // born on an earlier day. Drawn whatever step the diagram is on.
  _mssGeom() { return this._mssGeomOf(this.selRun || this.overlay.selectedId); }
  _mssGeomOf(sel) {
    const st = this.state;
    if (!st || !sel) return null;
    const recs = this.win ? this.win.records : null;
    const dev = setupDevOf(st, sel, recs, this.clock);
    if (!dev) return null;
    let m = setupMss(recs, dev, this.clock);
    if (!m || m.swing_ts == null) {
      const own = this._recsOf(dev);
      if (own) m = setupMss(own, dev, this.clock) || m;
      else if (!this.runInfo.has(dev) && !(this._stepMiss || (this._stepMiss = new Set())).has(dev)) {
        this._runInfo(dev).then(() => this.render(false)).catch(() => this._stepMiss.add(dev));
      }
    }
    return m;
  }

  // ── rendering ────────────────────────────────────────────────────────────
  render(withDiagram) {
    if (!this.state) return;
    this._normalizePlays();
    const fids = this._focusIds();
    this.overlay.focusIds = fids;
    this._setTick(this.manifest && this.manifest.tick ? this.manifest.tick : inferTick(this.allBars));
    this.overlay.picks = this._picks();
    const step = this._stepGeom();
    // In focus, the diagram's step is drawn only while it is a focused play's.
    this.overlay.step = fids && step && !fids.has(step.run) ? null : step;
    if (fids) {
      // Each focused play shows its sweep and its structure break; the one
      // the selection belongs to gets the full trigger layer.
      const sel = this.selRun || this.overlay.selectedId;
      const sk = sel && fids.has(sel) ? playKey(this.state, sel) : null;
      const primary = sk && this.plays.includes(sk) ? sk : this.plays[0];
      this.overlay.trigger = this._triggerGeomOf(primary);
      this.overlay.tradeSweeps = this.plays.filter((k) => k !== primary).map((k) => {
        const g = this._triggerGeomOf(k);
        return g && g.price != null ? { ...g, trade: k } : null;
      }).filter(Boolean);
      this.overlay.mssList = this.plays.map((k) => this._mssGeomOf(k)).filter(Boolean);
    } else {
      this.overlay.trigger = this._triggerGeom();
      this.overlay.tradeSweeps = this._tradeSweepGeoms(this.overlay.trigger);
      this.overlay.mssList = [this._mssGeom()].filter(Boolean);
    }
    this.overlay.chainIds = new Set(this.overlay.selectedId ? this._chainOf(this.overlay.selectedId) : []);
    this.overlay.setFrame(this.state, this.clock, this.displayBars, this.displayTf);
    const hot = new Set([this.overlay.selectedId, ...this.overlay.chainIds]);
    const markers = buildReplayMarkers(this.state, this.clock, (b) => this._timeOf(b), hot,
      { tradesOnly: !!this.marksOff, show: fids ? (id) => fids.has(id) : null });
    const sig = markers.map((m) => m.id + m.time + m.text + m.color).join("|");
    if (sig !== this._markerSig) { this.series.setMarkers(markers); this._markerSig = sig; }
    this._renderClock();
    this._renderRuns();
    this._renderContext();
    if (withDiagram) { this._renderDiagram(); this._renderDrawer(); }
    this._syncUrl();
  }

  _renderClock() {
    const p = etParts(this.clock);
    const n = Math.round((this.clock - this.from) / 60) + 1, N = Math.round((this.to - this.from) / 60) + 1;
    const sess = sessionLabel(p.hour);
    this.$("clock").innerHTML = `<span><b>${p.date}</b> ${p.wd} <b>${p.hm}</b> ET${sess ? ` · ${sess}` : ""} · bar <b>${n}</b> / ${N}</span>`;
    for (const tf of LAMP_TFS) {
      const el = document.querySelector(`.lamp[data-tf="${tf}"]`);
      if (el) el.classList.toggle("on", (this.clock + 60) % TF_SEC[tf] === 0);
    }
    const ev = eventCount(this.win.records, this.clock);
    this.$("events").textContent = `${ev} event${ev === 1 ? "" : "s"}`;
    this.$("events").classList.toggle("has", ev > 0);
  }

  _runLabel(e) {
    const st = this.state, k = runKind(e.run);
    const tail = e.outcome;
    const endMark = (o) => (["skip", "ignored", "dies", "risk", "side", "zone", "bias", "no", "expired"].includes(o) ? " ✕" : "");
    if (k === "L") {
      const L = st.levels.get(e.run);
      return `lvl#${L ? L.lid : e.run.split(".")[1]} · ${L ? L.source : ""} · ${e.kinds.map((x) => x.split(".")[1]).join(" ")}`;
    }
    if (k === "S") {
      const s = st.sweeps.get(e.run) || st.crossings.get(e.run) || {};
      const lid = e.run.split(".")[1], tf = e.run.split(".")[2];
      if (s.script === "ignored") return `lvl#${lid} · ${tf} · ${s.reason} ✕`;
      return `lvl#${lid} · ${tf} · ${tail || "crossing"}`;
    }
    if (k === "D") {
      const d = st.devs.get(e.run) || {};
      const m = e.kinds.find((x) => x.startsWith("trk.m"));
      return `dev#${e.run.slice(1)} · ${d.dir || ""}${m ? " · " + m.slice(4) : ""} · ${tail || "step"}${endMark(tail)}`;
    }
    if (k === "O") {
      const o = st.opps.get(e.run) || {};
      const v = o.verdict ? (o.verdict === "skip" ? `${o.reason} ✕` : o.verdict) : tail || "";
      return `opp#${e.run.split("_").pop()} · ${o.model || ""} · score ${fmtN(o.total, 1)} · ${v}`;
    }
    if (k === "W") return `watch ${e.run.slice(1)} · ${tail || ""}`;
    return `${e.run} · ${e.kinds[0]}`;
  }

  _renderRuns() {
    const runs = this._barRuns(this.selBar != null ? this.selBar : this.clock);
    const el = this.$("runs");
    const head = this.selBar != null && this.selBar !== this.clock ? `<span class="runs-note">records from ${etHM(this.selBar)} ET</span>` : "";
    el.innerHTML = head + (runs.length ? runs.map((e) => {
      const o = this.state.opps.get(e.run);
      const cls = ["chip"];
      if (e.run === this.selRun) cls.push("on");
      if (this.overlay.focusIds && !this.overlay.focusIds.has(e.run)) cls.push("out");
      if (o && o.verdict === "take") cls.push("take");
      return `<button class="${cls.join(" ")}" data-run="${esc(e.run)}">${esc(this._runLabel(e))}</button>`;
    }).join("") : '<span class="runs-empty">no decision runs on this bar</span>');
  }

  _renderDiagram() {
    if (!this.diagram) return;
    const recs = this._selRecs();
    if (this.selCursor >= recs.length) this.selCursor = Math.max(0, recs.length - 1);
    const others = this._barRuns(this.selBar).filter((e) => e.run !== this.selRun).map((e) => e.records);
    this.diagram.setRun({ recs, cursor: this.selCursor, others });
    // Follow the cursor: scroll only when the current node changes, so the
    // user can pan the diagram while paused on one step.
    const key = `${this.selRun}|${this.selBar}|${this.selCursor}`;
    if (key !== this._scrolledKey) { this._scrolledKey = key; this.diagram.scrollToCurrent(); }
    this._renderCrumbs();
  }

  _renderCrumbs() {
    const el = this.$("crumbs");
    if (!this.selRun) { el.innerHTML = ""; return; }
    const chain = [this.selRun, ...this.state.chain(this.selRun)].reverse();
    const names = { L: "Level", S: "Sweep", D: "Dev", O: "Opp", W: "Watch", CX: "Context" };
    const parts = chain.map((r) => `<button class="crumb${r === this.selRun ? " on" : ""}" data-run="${esc(r)}">${names[runKind(r)] || "Run"} ${esc(r)}</button>`);
    const t = this.state.trades.get(this.selRun);
    if (t) parts.push(`<span class="crumb">Trade ${t.result || (t.filled_b ? "open" : "placed")}</span>`);
    el.innerHTML = parts.join('<span class="sep">›</span>');
  }

  _scoreFor(run) {
    // The selected run's opportunity: itself, or the opp its dev spawned.
    const st = this.state;
    if (runKind(run) === "O") return st.opps.get(run);
    if (runKind(run) === "D") { const d = st.devs.get(run); return d && d.opp ? st.opps.get(d.opp) : null; }
    return null;
  }

  _sweptSource(run) {
    const st = this.state;
    let r = run;
    for (let i = 0; i < 5 && r; i++) {
      if (runKind(r) === "S") { const s = st.sweeps.get(r) || st.crossings.get(r); if (s) { const L = st.levels.get(s.level); return s.source || (L && L.source); } }
      if (runKind(r) === "D") { const d = st.devs.get(r); if (d && d.sweep) return d.sweep.level_source; }
      if (runKind(r) === "L") { const L = st.levels.get(r); return L && L.source; }
      r = st.parents.get(r);
    }
    return null;
  }

  _renderDrawer() {
    const el = this.$("drawer");
    if (!this.diagramData) return;
    const o = this.selRun ? this._scoreFor(this.selRun) : null;
    let h = '<div class="sect">Score terms</div><table class="tbl"><tbody>';
    let sum = 0;
    const map = (this.diagramData && this.diagramData.node_map) || {};
    const terms = map.score_rows || Object.keys((o && o.terms) || {}).map((k) => [k.slice(2), k, ""]);
    for (const [lab, key, formula] of terms) {
      const v = o && o.terms ? o.terms[key] : null;
      if (typeof v === "number") sum += v;
      h += `<tr><td class="k">${lab}</td><td class="v">${fmtN(v)}</td><td class="f">${esc(formula)}</td></tr>`;
    }
    const min = o && o.min ? o.min.min_score : map.min_score;
    const tot = o && o.total != null ? o.total : null;
    h += `<tr class="sum"><td class="k">sum</td><td class="v">${o ? fmtN(sum) : "-"}</td><td class="f">${tot != null ? `reported ${fmtN(tot)} · needs ${fmtN(min, 1)}` : `needs ${fmtN(min, 1)}`}</td></tr></tbody></table>`;
    const src = this.selRun ? this._sweptSource(this.selRun) : null;
    h += '<div class="sect">Significance</div><table class="tbl"><tbody>';
    for (const [lab, sig, srcs] of map.level_weights || []) h += `<tr class="${src && srcs.includes(src) ? "hot" : ""}"><td class="k">${lab}</td><td class="v">${sig}</td></tr>`;
    h += '</tbody></table>' + (map.level_note ? `<div class="note">${esc(map.level_note)}</div>` : "");
    const cards = this.diagramData.candidate.cards || [];
    const code = cards.find((c) => /code/i.test(c.title));
    if (code) h += `<div class="sect">${esc(code.title)}</div><ul class="notes">${code.items.map((x) => `<li>${esc(x)}</li>`).join("")}</ul>`;
    const recs = this._selRecs();
    const rec = recs[Math.min(this.selCursor, recs.length - 1)];
    const nid = rec && nodeOf(rec, this.diagramData.node_map);
    const det = nid && (this.diagramData.details.nodes || {})[nid];
    const cn = nid && this.diagramData.candidate.nodes.find((n) => n.id === nid);
    if (det || cn) {
      h += `<div class="sect">Node · ${esc(nid)}</div>`;
      if (det && det.desc) h += det.desc.map((p) => `<p class="desc">${esc(p)}</p>`).join("");
      if (det && det.knobs && det.knobs.length) h += `<div class="note">knobs: ${det.knobs.map(esc).join(" · ")}</div>`;
      if (cn && cn.sources) h += `<div class="note">${cn.sources.map((s) => `${esc(s.path.split("/").pop())}:${s.line}${s.end_line ? "-" + s.end_line : ""}`).join(" · ")}</div>`;
    }
    el.innerHTML = h;
  }

  // The right panel. Plays first: every setup live at the clock (or just
  // finished), each with a box that ticks it into the focus set; plays still
  // only watching for a break fold under one line. Strategy context shows
  // only when the strategy writes any. Crossings, levels and recent ends are
  // folded until opened.
  _renderContext() {
    const st = this.state, cx = st.cx;
    const row = (k, v) => `<div class="cx-row"><span class="k">${k}</span><span class="v">${v}</span></div>`;
    const sel = this.overlay.selectedId;
    const on = (id) => (id === sel ? " on" : "");
    const fold = this._fold || (this._fold = { watching: false, crossings: false, levels: false, recent: false });
    const head = (key, title, n, tip = "") => `<div class="sect fold${fold[key] ? " open" : ""}" data-fold="${key}" title="${esc(tip)}"><span class="caret">${fold[key] ? "▾" : "▸"}</span>${title} <b>${n}</b></div>`;
    const fids = this.overlay.focusIds;
    const selKey = playKey(st, this.selRun || sel);
    // Setups take their colours in trade order, as the chart hands them out.
    for (const t of st.trades.values()) if (t.placed_b != null && t.placed_b <= this.clock) this.overlay._setupColor(t.id);
    const plays = playsAt(st, this.clock, 30 * this.displayTf, this.plays);
    const playRow = (p) => {
      const ticked = this.plays.includes(p.key);
      const d = st.devs.get(p.key);
      const oid = d ? d.opp : runKind(p.key) === "O" ? p.key : null;
      const col = oid && st.trades.has(oid) ? this.overlay._setupColor(p.key) : null;
      const sw = p.sweep;
      const what = sw && sw.level_price != null
        ? `${esc(sw.level_source || "level")} ${fmtN(sw.level_price)} → ${fmtN(sw.extreme_price)}` : "";
      const cls = ["play", p.recent ? "done" : "", ticked ? "ticked" : "", p.key === selKey ? "on" : ""].filter(Boolean).join(" ");
      return `<div class="${cls}">`
        + `<input type="checkbox" data-play="${esc(p.key)}"${ticked ? " checked" : ""} aria-label="focus ${esc(p.key)}" title="show only this play (with the other ticked ones)">`
        + `<span class="sw"${col ? ` style="background:${col}"` : ""}></span>`
        + `<a data-focus="${esc(JSON.stringify({ sel: p.key }))}" title="select and frame ${esc(p.key)}">${esc(p.key)} ${esc(p.dir || "")} ${esc(p.tf || "")}</a>`
        + `<span class="when">${p.born_b != null ? etHM(p.born_b) : ""}</span>`
        + `<div class="what"><span class="stage ${p.stage.tone}" title="${esc(p.stage.label)}">${esc(p.stage.label.replace(/_/g, " "))}</span>${what}</div>`
        + `</div>`;
    };
    const main = plays.filter((p) => p.stage.rank !== 3 || this.plays.includes(p.key));
    const watching = plays.filter((p) => p.stage.rank === 3 && !this.plays.includes(p.key));
    const state = this.plays.length ? (this.focusOn ? `<span class="pf-on">focus on</span>` : `<span class="dim">focus off</span>`) : "";
    let h = `<div class="sect">Plays <b>${main.length}</b> ${state}</div><div class="cx plays">`;
    h += main.length ? main.map(playRow).join("") : '<div class="cx-row"><span class="k">none past watching</span></div>';
    h += "</div>";
    if (watching.length) {
      h += head("watching", "Watching", watching.length, 'plays that swept a level and wait for the structure break');
      if (fold.watching) h += `<div class="cx plays">${watching.map(playRow).join("")}</div>`;
    }
    // Strategy context: a strategy may write bias, eta, narrative and draws; one
    // that writes none gets no rows of dashes.
    const draws = [];
    if (cx.draw && cx.draw.targets) for (const t of cx.draw.targets.slice(0, 3)) draws.push(t);
    else if (cx.bias) { if (cx.bias.top) draws.push([cx.bias.top.level_id, cx.bias.top.price]); if (cx.bias.opp) draws.push([cx.bias.opp.level_id, cx.bias.opp.price]); }
    const cds = Object.keys(st.cooldown).filter((tf) => st.cooldownLeft(tf) > 0);
    if (cx.bias || cx.eta || cx.narr || draws.length || cds.length) {
      h += '<div class="sect">Context</div><div class="cx">';
      if (cx.bias) h += row("bias", `${esc(cx.bias.direction)} ${fmtN(cx.bias.confidence)}`);
      if (cx.eta) h += row("eta", `${fmtN(cx.eta.eta_low)} / ${fmtN(cx.eta.eta_high)}`);
      if (cx.narr) h += row("narr", `${esc(cx.narr.phase || "-")}${cx.narr.dir ? " " + esc(cx.narr.dir) : ""} ${cx.narr.conf ? fmtN(cx.narr.conf) : ""}`);
      draws.forEach((t, i) => {
        const L = st.levels.get(`L${st.epoch}.${t[0]}`);
        // The draw map's synthetic targets carry level_id -1: show the price alone.
        const name = L ? L.source : (t[0] != null && t[0] >= 0 ? "#" + t[0] : "");
        const onL = L && L.id === sel ? " on" : "";
        h += `<div class="cx-row${onL}"><span class="k">${i ? "" : "draw"}</span><span class="v"><a data-focus="${esc(JSON.stringify(L ? { sel: L.id } : { price: t[1] }))}">${esc(name)} ${fmtN(t[1])}</a></span></div>`;
      });
      if (cds.length) h += row("cooldown", cds.map((tf) => `${tf} ${st.cooldownLeft(tf)}`).join(" · "));
      h += "</div>";
    }
    const cross = [...st.crossings.values()].filter((c) => !fids || fids.has(c.id));
    if (cross.length) {
      h += head("crossings", "Crossings", cross.length, 'levels crossed whose sweep is not final yet');
      if (fold.crossings) {
        h += '<div class="cx">';
        for (const c of cross) h += `<div class="cx-row${on(c.id)}"><a data-focus="${esc(JSON.stringify({ sel: c.id }))}">cross #${c.lid} ${esc(c.tf)}</a><span class="v">${c.count}/3</span></div>`;
        h += "</div>";
      }
    }
    const all = st.activeLevels();
    const lv = all.filter((L) => (fids ? fids.has(L.id) : this._famOn(L.source))).sort((a, b) => b.sig - a.sig || b.price - a.price);
    const hidden = all.length - lv.length;
    h += head("levels", fids ? "Play levels" : "Active levels", lv.length, fids ? "levels of the focused plays still active" : hidden ? `${hidden} hidden by the level-family toggles` : "");
    if (fold.levels) {
      h += '<div class="cx">';
      for (const L of lv.slice(0, 40)) {
        h += `<div class="cx-row lvl t${levelTier(L.sig).tier}${on(L.id)}"><a data-focus="${esc(JSON.stringify({ sel: L.id }))}">▸ ${esc(L.source)} ${fmtN(L.price)}</a><span class="v">s${L.sig}</span></div>`;
      }
      h += "</div>";
    }
    const recent = recentEnded(st, this.clock, 30 * this.displayTf)
      .filter((e) => (fids ? fids.has(e.id) : e.kind !== "L" || this._famOn(e.L.source))).slice(0, 12);
    h += head("recent", "Recent", recent.length, 'sweeps and levels that ended in the last 30 candles');
    if (fold.recent) {
      h += '<div class="cx">';
      for (const e of recent) {
        const txt = e.kind === "S"
          ? `S #${e.s.lid} ${e.s.tf} ${e.s.how || ""}${e.s.script === "ignored" ? " · ignored" : ""}`
          : `L #${e.L.lid} ${e.L.source} ${e.L.status}`;
        h += `<div class="cx-row${on(e.id)}"><a data-focus="${esc(JSON.stringify({ sel: e.id }))}">${esc(txt)}</a><span class="v">${etHM(e.b)}</span></div>`;
      }
      h += "</div>";
    }
    if (this.lastFoldMs != null) h += `<div class="cx-foot">refold ${fmtN(this.lastFoldMs, 1)} ms · ${st.applied} records</div>`;
    const body = this.$("context-body");
    const scroll = body.parentElement ? body.parentElement.scrollTop : 0;
    body.innerHTML = h;
    if (body.parentElement) body.parentElement.scrollTop = scroll;
    this._paintFamilies();
    this._paintMs();
    this._paintFocus();
  }

  _tooltip(id, point) {
    const tip = this.$("tip");
    if (!id || !point || id.startsWith(MSS_HIT)) { tip.hidden = true; return; }
    const st = this.state;
    const k = runKind(id);
    let lines = [];
    if (k === "L") { const L = st.levels.get(id); if (L) lines = [`${L.source} · ${L.ltf}`, `price ${fmtN(L.price)}`, `sig ${L.sig} · touch ${L.touch}`, `status ${L.status}`]; }
    else if (k === "S") { const s = st.sweeps.get(id) || st.crossings.get(id); if (s) lines = [`sweep lvl#${s.lid} ${s.tf}`, `extreme ${fmtN(s.extreme)}`, s.magnitude_atr != null ? `${fmtN(s.magnitude_atr)} ATR` : `count ${s.count}/3`, s.script ? `script ${s.script}${s.reason ? " · " + s.reason : ""}` : ""]; }
    else if (k === "D") { const d = st.devs.get(id); if (d) lines = [[id, d.dir, d.tf].filter(Boolean).join(" "), `cs ${d.cs}`, ...Object.values(d.tracks).map((t) => `${t.model} ${t.state}${t.fvg ? ` ${fmtN(t.fvg.near)}-${fmtN(t.fvg.far)}` : ""}`)]; }
    else if (k === "M") { const p = st.ms.get(id); if (p) lines = [`${p.label} · ${p.tf} · ${p.kind}`, `price ${fmtN(p.price)}`, p.htf ? `HTF: ${p.htf}` : "", p.rebal ? `rebalanced: ${p.rebal}` : "", p.taken_ts != null ? `taken ${new Date(p.taken_ts * 1000).toISOString().slice(5, 16).replace("T", " ")}` : "intact"]; }
    else if (k === "O") { const o = st.opps.get(id); if (o) lines = [`${id}`, `score ${fmtN(o.total)}`, `verdict ${o.verdict || "-"}${o.reason ? " · " + o.reason : ""}`, `entry ${fmtN(o.entry)} stop ${fmtN(o.stop)}`]; }
    if (!lines.length) { tip.hidden = true; return; }
    tip.innerHTML = lines.filter(Boolean).map((l, i) => (i ? `<div>${esc(l)}</div>` : `<div class="t">${esc(l)}</div>`)).join("");
    tip.style.left = `${point.x + 14}px`; tip.style.top = `${point.y + 14}px`;
    tip.hidden = false;
  }

  _initDiagram(d) {
    this.$("diagram-name").textContent = d.strategy;
    if (!this.$("uid").textContent) this.$("uid").textContent = d.strategy;
    this.$("diagram-name").hidden = false;
    this.diagramData = d;
    this.diagram = new FlowDiagram(this.$("flow"), d, {
      onFocus: (ref) => this.focus(ref),
      fmtTs: (t) => `${etHM(t)} ET`,
      onNodeClick: (id) => {
        const recs = this._selRecs();
        const i = recs.findIndex((r) => nodeOf(r, d.node_map) === id);
        if (i >= 0) { this.selCursor = i; this._renderDiagram(); this._renderDrawer(); this._syncUrl(); }
      },
    });
    new ResizeObserver(() => this.diagram.resize()).observe(this.$("flow"));
    this.render(true);
    this.diagram.scrollToCurrent();
  }

  // ── UI wiring ────────────────────────────────────────────────────────────
  _bindUi() {
    const $ = this.$;
    const on = (id, ev, fn) => $(id).addEventListener(ev, fn);
    on("play", "click", () => (this.playing ? this.pause() : this.play()));
    on("back", "click", () => this.stepBack());
    on("fwd", "click", () => this.stepForward());
    on("home", "click", () => this.seek(this.from));
    on("end", "click", () => this.seek(this.to));
    on("next-ev", "click", () => this.jumpNext(this._eventPred()));
    on("next-tr", "click", () => this.jumpNext((r) => r.k === "book.entry_placed"));
    on("ev-filter", "change", (e) => { this.eventFilter = e.target.value; });
    on("speed", "input", (e) => this.setSpeed(+Math.exp(+e.target.value).toFixed(1)));
    for (const b of document.querySelectorAll(".spd")) b.addEventListener("click", () => this.setSpeed(+b.dataset.s));
    on("events", "click", () => document.body.classList.remove("runs-collapsed"));
    on("find", "keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); this.find(e.target.value); } e.stopPropagation(); });
    on("asset", "change", (e) => { this.runInfo.clear(); if (this._stepMiss) this._stepMiss.clear(); this.asset = e.target.value; this.windows.clear(); this.candlesP = null; this.win = null; this.seek(this.clock); });
    on("tf", "change", (e) => this.setTf(+e.target.value));
    for (const b of document.querySelectorAll(".lv-fam[data-fam]")) b.addEventListener("click", () => this.toggleFamily(b.dataset.fam));
    if (this.$("ms-btn")) this.$("ms-btn").addEventListener("click", () => this.cycleMs());
    if (this.$("mk-btn")) this.$("mk-btn").addEventListener("click", () => this.toggleMarks());
    on("goto", "change", (e) => { const t = Date.parse(e.target.value + ":00Z"); if (!isNaN(t)) this.seek(t / 1000); });
    on("copy-link", "click", () => this.copyLink());
    on("legend-btn", "click", () => { $("legend").hidden = !$("legend").hidden; });
    on("legend", "click", (e) => { if (e.target === $("legend")) $("legend").hidden = true; });
    on("flow-toggle", "click", () => document.body.classList.toggle("flow-off"));
    on("runs", "click", (e) => { const b = e.target.closest("[data-run]"); if (b) this.selectRun(b.dataset.run); });
    on("crumbs", "click", (e) => { const b = e.target.closest("[data-run]"); if (b) this.selectRun(b.dataset.run, { cursor: "last" }); });
    on("step-in", "click", () => this.stepIn());
    on("step-out", "click", () => this.stepOut());
    on("run-prev", "click", () => this.stepRunBar(-1));
    on("run-next", "click", () => this.stepRunBar(1));
    on("context", "click", (e) => {
      const f = e.target.closest("[data-fold]");
      if (f) { this._fold[f.dataset.fold] = !this._fold[f.dataset.fold]; this._renderContext(); return; }
      const a = e.target.closest("[data-focus]"); if (a) this.focus(JSON.parse(a.dataset.focus));
    });
    on("context", "change", (e) => { const c = e.target.closest("[data-play]"); if (c) this.togglePlay(c.dataset.play); });
    if (this.$("focus-btn")) this.$("focus-btn").addEventListener("click", () => this.toggleFocus());
    // Hovering a row previews its object on the chart.
    const preview = (id) => { if (id !== this.overlay.hoverId) { this.overlay.hoverId = id; this.overlay.update(); } };
    on("context", "mouseover", (e) => { const a = e.target.closest("[data-focus]"); preview(a ? JSON.parse(a.dataset.focus).sel || null : null); });
    on("context", "mouseleave", () => preview(null));
    for (const t of document.querySelectorAll(".tab")) t.addEventListener("click", () => this._tab(t.dataset.tab));
    this._bindDivider();
    this.setSpeed(1);
    document.addEventListener("keydown", (e) => this._key(e));
  }

  _tab(name) {
    document.body.dataset.tab = name;
    for (const t of document.querySelectorAll(".tab")) t.classList.toggle("on", t.dataset.tab === name);
    if (name === "flow" && this.diagram) { this.diagram.resize(); this.diagram.scrollToCurrent(); }
  }

  _bindDivider() {
    const div = this.$("divider"), main = this.$("main");
    let drag = false;
    div.addEventListener("pointerdown", (e) => { drag = true; div.setPointerCapture(e.pointerId); });
    div.addEventListener("pointerup", () => { drag = false; });
    div.addEventListener("pointermove", (e) => {
      if (!drag) return;
      const r = main.getBoundingClientRect();
      const f = Math.max(0.2, Math.min(0.85, (e.clientY - r.top) / r.height));
      this._split(f);
    });
  }

  // Chart / diagram height split; D gives the diagram 70 %, C restores 55 / 45.
  _split(f) {
    const c = Math.round(f * 100);
    this.$("main").style.setProperty("--rows", `minmax(0, ${c}fr) 5px auto minmax(0, ${100 - c}fr)`);
    if (this.diagram) this.diagram.resize();
  }
  // D also opens the diagram pane, which starts collapsed.
  _emphasis(diagram) {
    if (diagram) document.body.classList.remove("flow-off");
    this._split(diagram ? 0.30 : 0.55);
  }

  _key(e) {
    if (e.target.matches("input, select, textarea") || e.metaKey || e.ctrlKey || e.altKey) return;
    const k = e.key;
    const map = {
      " ": () => (this.playing ? this.pause() : this.play()),
      ArrowLeft: () => this.stepBack(), ArrowRight: () => this.stepForward(),
      Home: () => this.seek(this.from), End: () => this.seek(this.to),
      e: () => this.jumpNext(this._eventPred()), E: () => this.jumpNext(this._eventPred()),
      t: () => this.jumpNext((r) => r.k === "book.entry_placed"), T: () => this.jumpNext((r) => r.k === "book.entry_placed"),
      1: () => this.setSpeed(1), 2: () => this.setSpeed(5), 3: () => this.setSpeed(20), 4: () => this.setSpeed(100),
      d: () => this._emphasis(true), D: () => this._emphasis(true), c: () => this._emphasis(false), C: () => this._emphasis(false),
      "[": () => this.stepRun(-1), "]": () => this.stepRun(1),
      ArrowUp: () => this.stepRunBar(-1), ArrowDown: () => this.stepRunBar(1),
      i: () => this.stepIn(), I: () => this.stepIn(), o: () => this.stepOut(), O: () => this.stepOut(),
      PageUp: () => this.stepNode(-1), PageDown: () => this.stepNode(1),
      l: () => this.copyLink(), L: () => this.copyLink(),
      f: () => this.toggleFocus(), F: () => this.toggleFocus(),
      "?": () => { this.$("legend").hidden = !this.$("legend").hidden; },
      Escape: () => { this.$("legend").hidden = true; },
    };
    if (map[k]) { e.preventDefault(); map[k](); }
  }
}

if (typeof module === "object" && module.exports) {
  module.exports = { playKey, playMembers, playStage, playsAt, parsePlays, setupDevOf, setupMss, parseMs, nextMs, msVisible, MS_MIN_TIER, triggerSweep, triggerDev, inferTick, levelFamily, familiesParam, parseFamilies, familyCounts, LEVEL_FAMILIES, stepRefs, identityNote, parseRef, pickSweep, sweepGeom, levelGeom, recentEnded, aggregate, chartTf, objectBounds, logicalOf, frameRange, widenPriceRange, tfSwitchRange, frameQuery, parseFrame, ReplayState, foldTo, runsAtBar, eventCount, runKind, QUIET_KINDS, TF_SEC };
} else if (typeof window !== "undefined") {
  window.addEventListener("DOMContentLoaded", () => { window.replayApp = new ReplayApp(); window.replayApp.start(); });
}
