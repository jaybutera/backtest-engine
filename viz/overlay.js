// ════════════════════════════════════════════════════════════════════════════
// overlay.js: the replay chart overlay for /replay.
//
// One lightweight-charts 4.1.3 series primitive (series.attachPrimitive) draws
// what the strategy held at the replay clock, straight from a ReplayState:
// level segments by significance tier, open crossings, entry-model FVG boxes,
// dropped proposals, the chosen target, score and skip chips, the trade, the
// reclaim watch. Series markers (sweeps, triggers, fills, exits) come from
// buildReplayMarkers(). Colours and lifecycles follow
// every drawn object is registered as
// a hit region so hitTest() hands the run id to chart.subscribeClick.
// ════════════════════════════════════════════════════════════════════════════
"use strict";

const OV = {
  ink: "#ebe9e2", dim: "#8b8a82", low: "#4a4a48", line: "#3a3a38",
  win: "#37d67a", loss: "#ff5d52", skip: "#e0a032", shu: "#e8452f", bg: "#0b0b0d",
  sweep: "#4dd0e1", entry: "#58a6ff", step: "#ffd84d", trigger: "#00e5ff", mss: "#ff6ec7",
  model: { m1: "#58a6ff", m2: "#c792ea", m3: "#ff9d52" },
  font: '10px ui-monospace, "SF Mono", "Cascadia Code", "JetBrains Mono", Menlo, Consolas, monospace',
  fontBold: 'bold 11px ui-monospace, "SF Mono", "Cascadia Code", "JetBrains Mono", Menlo, Consolas, monospace',
};

// Significance tier -> look. Tier 1 is the period book (PDH/PWH/PMH), tier 2
// session/equal/open levels, tier 3 swings and gap CEs.
function levelTier(sig) {
  if (sig >= 4) return { tier: 1, color: OV.ink, label: "full" };
  if (sig >= 3) return { tier: 2, color: OV.dim, label: "source" };
  return { tier: 3, color: OV.low, label: "hover" };
}

// One colour per trade setup: its sweep, its FVG box, its entry line and the
// entry / stop / target chips all wear it, so a setup reads as one object
// among several. Colours are handed out in the order setups are first drawn
// (the chart draws trades oldest first), so neighbouring setups differ; a
// setup keeps its colour for the page's life. None is red, green or the step
// yellow, which keep their meanings (loss, win, the diagram's current step).
const SETUP_COLORS = ["#00e5ff", "#ffa726", "#b388ff", "#c6ff00", "#f06292"];
function setupPalette() {
  const seen = new Map();
  return (key) => {
    if (!key) return null;
    if (!seen.has(key)) seen.set(key, SETUP_COLORS[seen.size % SETUP_COLORS.length]);
    return seen.get(key);
  };
}
// The setup a run belongs to: its dev (D run), found from the run itself, an
// opportunity's dev, or up the parent chain; an opportunity with no known dev
// is its own setup. Null for a level or sweep that fed no setup.
function setupKeyOf(st, id) {
  if (!st || !id) return null;
  const kind = (r) => (r || "")[0];
  if (kind(id) === "D") return id;
  if (kind(id) === "O") {
    const o = st.opps && st.opps.get(id);
    if (o && o.dev) return o.dev;
    const ch = st.chain ? st.chain(id) : [];
    return ch.find((r) => kind(r) === "D") || id;
  }
  return null;
}

// Decimals a tick needs to be written exactly: 0.25 -> 2, 0.005 -> 3, 1 -> 0.
// (Rounding -log10(tick) gave 0.25 one decimal, so 25.335 and 25.31 both
// read "25.3".)
function tickDecimals(tick) {
  if (!tick || !isFinite(tick) || tick <= 0) return 2;
  for (let d = 0; d <= 8; d++) if (Math.abs(tick * 10 ** d - Math.round(tick * 10 ** d)) < 1e-9) return d;
  return 8;
}

function fmtPx(p, tick) {
  if (p == null || !isFinite(p)) return "-";
  return Number(p).toFixed(tickDecimals(tick));
}

// The value a failing gate reports, with the unit its comparison is in.
function gateValue(g) {
  if (!g) return "";
  if (g.v && g.v.risk_atr != null) return `${g.v.risk_atr.toFixed(2)} ATR`;
  if (g.v && g.v.fee_r != null && g.v.score == null) return `${g.v.fee_r.toFixed(2)} R`;
  const c = g.cmp && g.cmp.find((x) => !x.ok);
  if (c && typeof c.lv === "number") return `${c.l} ${c.lv.toFixed(2)}`;
  return "";
}

class OverlayRenderer {
  constructor(ov) { this.ov = ov; }
  draw(target) {
    target.useMediaCoordinateSpace(({ context, mediaSize }) => this.ov._draw(context, mediaSize));
  }
}

class OverlayPaneView {
  constructor(ov) { this.ov = ov; this._r = new OverlayRenderer(ov); }
  zOrder() { return "top"; }
  renderer() { return this._r; }
}

// Hit id prefix of the MSS line (not a run: hovering shows its tag, a click
// pins it).
const MSS_HIT = "mss:";

class ReplayOverlay {
  constructor() {
    this.chart = null; this.series = null; this._requestUpdate = null;
    this.state = null; this.clock = null;
    this.bars = [];          // display candles currently in the series (time asc)
    this.tfSec = 60;         // display timeframe in seconds
    this.tick = 0.25;
    this.hits = [];          // [{id, x0, y0, x1, y1, z}] rebuilt every draw
    this.hoverId = null; this.selectedId = null; this.highlight = null;
    this.picks = [];
    this.step = null;        // the diagram's current box: what its record refers to (app._stepGeom)
    this.tradeSweeps = [];   // the sweep behind every other trade the clock has reached, drawn light
    this.trigger = null;     // the sweep behind the selected dev / opportunity / trade (app._triggerGeom)
    this.mssList = [];       // structure levels scripted setups broke: the selection's, or every focused play's (app._mssGeomOf)
    this.focusIds = null;    // play focus: the run ids drawn (app._focusIds), or null for everything
    this.mssPinned = null;   // MSS hit id whose tag a click pinned
    this.chainIds = new Set(); // parents of the selection (secondary highlight)         // [{id, role: "sel"|"chain", kind: "S"|"L", g}] from the app
    this.minSig = 0;
    // Level families the header toggles show (replay.js levelFamily); a level
    // of a hidden family is still drawn while hovered, selected or a parent
    // of the selection, so a find or a frame link never points at nothing.
    this.families = { marks: true, swings: true, equal: true };
    this.msMode = null;      // market structure: null (off) or "st" | "it" | "lt" (replay.js MS_MODES)
    this.layers = { levels: true, crossings: true, sweeps: true, models: true, targets: true, trades: true, chips: true, reclaim: true };
    this.reducedMotion = false;
    this._view = new OverlayPaneView(this);
  }

  // ── ISeriesPrimitive (4.1.3) ─────────────────────────────────────────────
  attached({ chart, series, requestUpdate }) { this.chart = chart; this.series = series; this._requestUpdate = requestUpdate; }
  detached() { this.chart = null; this.series = null; this._requestUpdate = null; }
  updateAllViews() {}
  paneViews() { return [this._view]; }
  hitTest(x, y) {
    // Last drawn wins, so a chip above a level line takes the click.
    for (let i = this.hits.length - 1; i >= 0; i--) {
      const h = this.hits[i];
      if (x >= h.x0 && x <= h.x1 && y >= h.y0 && y <= h.y1) {
        return { externalId: h.id, zOrder: "top", cursorStyle: "pointer" };
      }
    }
    return null;
  }

  // ── inputs ───────────────────────────────────────────────────────────────
  setFrame(state, clock, bars, tfSec) {
    this.state = state; this.clock = clock; this.bars = bars || []; this.tfSec = tfSec || 60;
    this.update();
  }
  update() { if (this._requestUpdate) this._requestUpdate(); }

  // ── coordinates ──────────────────────────────────────────────────────────
  // Base-bar epoch -> x. Times inside the loaded bars map through their index;
  // times before the first bar (a level's pivot from yesterday) extrapolate at
  // one bar per display period, so a level still starts left of the view.
  _x(t) {
    const ts = this.chart.timeScale();
    const bars = this.bars;
    if (!bars.length || t == null) return null;
    let logical;
    if (t <= bars[0].time) logical = (t - bars[0].time) / this.tfSec;
    else if (t >= bars[bars.length - 1].time) logical = bars.length - 1 + (t - bars[bars.length - 1].time) / this.tfSec;
    else {
      let lo = 0, hi = bars.length - 1;
      while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (bars[mid].time <= t) lo = mid; else hi = mid - 1; }
      logical = lo + (t - bars[lo].time) / this.tfSec;
    }
    return ts.logicalToCoordinate(logical);
  }
  _y(p) { return p == null ? null : this.series.priceToCoordinate(p); }
  _barAt(t) {
    const bars = this.bars;
    let lo = 0, hi = bars.length - 1;
    if (hi < 0 || t < bars[0].time) return null;
    while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (bars[mid].time <= t) lo = mid; else hi = mid - 1; }
    return bars[lo];
  }
  _half() { return Math.max(1, (this.chart.timeScale().options().barSpacing || 6) / 2); }
  _picked(id) { return this.picks.some((p) => p.id === id); }
  _familyOn(L) {
    const fam = typeof levelFamily === "function" ? levelFamily(L.source) : "other";
    return this.families[fam] !== false;
  }
  _inStep(id) {
    const s = this.step;
    return !!s && ((s.levels || []).some((l) => l.id === id) || (s.sweeps || []).some((x) => x.id === id));
  }
  _isTrigger(id) {
    const t = this.trigger;
    return !!t && id != null && (id === t.id || id === t.level);
  }
  // The colour of the setup `id` belongs to, else `fallback`.
  _setupColor(id, fallback) {
    if (!this._palette) this._palette = setupPalette();
    return this._palette(setupKeyOf(this.state, id)) || fallback;
  }
  // Play focus: an object outside the focused plays is not drawn, unless the
  // pointer is on it (a panel row previews it).
  _shown(id) { return !this.focusIds || (id != null && this.focusIds.has(id)) || (id != null && id === this.hoverId); }
  _hot(...ids) { return ids.some((id) => id != null && (id === this.hoverId || id === this.selectedId)); }
  _hit(id, x0, y0, x1, y1) {
    if (!id) return;
    this.hits.push({ id, x0: Math.min(x0, x1), y0: Math.min(y0, y1), x1: Math.max(x0, x1), y1: Math.max(y0, y1) });
  }

  // ── drawing ──────────────────────────────────────────────────────────────
  _draw(ctx, size) {
    this.hits = [];
    const st = this.state;
    if (!st || !this.chart || !this.series || !this.bars.length) return;
    // Setups take their colours in trade order, oldest first, whatever layer
    // draws one first.
    for (const t of st.trades.values()) if (t.placed_b != null && t.placed_b <= this.clock) this._setupColor(t.id);
    ctx.save();
    ctx.font = OV.font;
    ctx.textBaseline = "middle";
    if (this.layers.levels) this._levels(ctx, size);
    if (this.layers.models) this._models(ctx, size);
    if (this.layers.crossings && !this.marksOff) this._crossings(ctx, size);
    if (this.layers.sweeps !== false && !this.marksOff) this._ignoredSweeps(ctx, size);
    if (this.layers.targets) this._targets(ctx, size);
    if (this.layers.reclaim) this._reclaim(ctx, size);
    if (this.layers.chips) this._chips(ctx, size);
    // Above the chips: it is only on when asked for.
    if (this.msMode) this._structure(ctx, size);
    this._picksDraw(ctx, size);
    this._stepDraw(ctx, size);
    for (const g of this.tradeSweeps || []) this._triggerDraw(ctx, size, g, true);
    this._triggerDraw(ctx, size);
    for (const m of this.mssList || []) this._mssDraw(ctx, size, m);
    if (this.layers.trades) this._trades(ctx, size);
    this._namedSteps(ctx, size);
    this._highlight(ctx, size);
    ctx.restore();
  }

  // Market-structure points of the chart's timeframe at or above the chosen
  // tier, as the clock knows them: a label at the extreme (above a high,
  // below a low), and for IT+ a dotted line from the extreme to where it was
  // taken, or to the clock while intact.
  _structure(ctx, size) {
    const st = this.state;
    if (!st.ms || !st.ms.size) return;
    const minTier = { st: 0, it: 1, lt: 2 }[this.msMode] ?? 1;
    const pts = typeof msVisible === "function" ? msVisible(st.ms.values(), this.tfSec, minTier) : [];
    if (!pts.length) return;
    const t0 = this.bars[0].time - 2 * this.tfSec, t1 = this.bars[this.bars.length - 1].time + this.tfSec;
    const xClock = this._x(this.clock);
    // Lines: every LT+ until taken, but only the two most recent intact ITs
    // per side (older intact ITs keep their label), or a hovered one.
    const itLine = new Set();
    for (const side of ["high", "low"]) {
      const its = pts.filter((p) => p.side === side && p.tier === 1 && p.taken_ts == null);
      for (const p of its.slice(-2)) itLine.add(p.id);
    }
    for (const p of pts) {
      if (p.ts > t1) continue;
      const end = p.taken_ts != null ? p.taken_ts : this.clock;
      if (end < t0 && p.tier < 2) continue;
      const x = this._x(p.ts), y = this._y(p.price);
      if (x == null || y == null) continue;
      const hot = this._hot(p.id);
      // Taken by the clock: drawn faint and struck through, so a failed
      // point never reads as a live one.
      const taken = p.taken_ts != null && p.taken_ts <= this.clock;
      ctx.globalAlpha = taken && !hot ? 0.4 : 1;
      const col = hot ? OV.step : p.tier >= 3 ? OV.ink : p.tier === 2 ? "#4dd0e1" : p.tier === 1 ? "#e0a032" : OV.dim;
      if (p.tier >= 2 || (p.tier === 1 && (itLine.has(p.id) || hot))) {
        const xe = p.taken_ts != null ? this._x(p.taken_ts) : xClock;
        if (xe != null && xe > x) this._seg(ctx, x, Math.min(xe, size.width), y, col, p.tier >= 2 ? 1.25 : 1, p.taken_ts != null ? [1, 3] : [3, 3]);
      }
      const up = p.side === "high";
      const ly = y + (up ? -9 : 9);
      if (p.tier === 0) {
        ctx.strokeStyle = col; ctx.lineWidth = 1;
        ctx.beginPath(); ctx.moveTo(x - 3, y + (up ? -3 : 3)); ctx.lineTo(x + 3, y + (up ? -3 : 3)); ctx.stroke();
        if (hot) this._label(ctx, p.label, x, ly - (up ? 6 : -6), col, "center");
        this._hit(p.id, x - 4, y - 6, x + 4, y + 6);
        ctx.globalAlpha = 1;
        continue;
      }
      ctx.font = p.tier >= 2 ? OV.fontBold : OV.font;
      const txt = p.kind === "rebalanced" ? `${p.label}·r` : p.label;
      this._label(ctx, txt, x, ly, col, "center");
      const w = ctx.measureText(txt).width / 2 + 2;
      if (taken) this._seg(ctx, x - w, x + w, ly, col, 1);
      ctx.font = OV.font;
      this._hit(p.id, x - w, ly - 7, x + w, ly + 7);
    }
    ctx.globalAlpha = 1;
  }

  _seg(ctx, x0, x1, y, color, width, dash) {
    ctx.strokeStyle = color; ctx.lineWidth = width; ctx.setLineDash(dash || []);
    ctx.beginPath(); ctx.moveTo(Math.round(x0), Math.round(y) + 0.5); ctx.lineTo(Math.round(x1), Math.round(y) + 0.5); ctx.stroke();
    ctx.setLineDash([]);
  }

  _label(ctx, text, x, y, color, align = "right", boxed = false) {
    ctx.textAlign = align;
    if (boxed) {
      const w = ctx.measureText(text).width + 8;
      const bx = align === "right" ? x - w : align === "center" ? x - w / 2 : x;
      ctx.fillStyle = OV.bg; ctx.fillRect(bx, y - 7, w, 14);
      ctx.strokeStyle = color; ctx.lineWidth = 1; ctx.strokeRect(bx + 0.5, y - 6.5, w - 1, 13);
      ctx.fillStyle = color; ctx.fillText(text, align === "right" ? x - 4 : align === "center" ? x : x + 4, y);
      return [bx, y - 7, bx + w, y + 7];
    }
    ctx.fillStyle = color; ctx.fillText(text, x, y);
    const w = ctx.measureText(text).width;
    return align === "right" ? [x - w, y - 6, x, y + 6] : [x, y - 6, x + w, y + 6];
  }

  _levels(ctx, size) {
    const clock = this.clock, W = size.width, half = this._half();
    const fade = this.reducedMotion ? 0 : this.tfSec;
    // Labels are placed after every line is drawn, most significant first,
    // and a label that would sit within 12px of one already placed is
    // dropped (the line stays). Otherwise a cluster of equal highs at sig 5
    // writes eleven labels on top of each other.
    const labels = [];
    for (const L of this.state.levels.values()) {
      if (L.born_b != null && L.born_b > clock) continue;
      if (this._picked(L.id)) continue;
      if (this.focusIds) { if (!this._shown(L.id)) continue; }
      else {
        if (L.sig != null && L.sig < this.minSig) continue;
        if (!this._familyOn(L) && !this._hot(L.id) && !this.chainIds.has(L.id)) continue;
      }
      const y = this._y(L.price);
      if (y == null || y < -20 || y > size.height + 20) continue;
      let x0 = this._x(L.lts != null ? L.lts : L.born_b);
      let x1 = W;
      const tier = levelTier(L.sig || 0);
      let color = tier.color, alpha = 1;
      if (L.status === "swept") {
        // A swept level stops at the sweep bar and takes the sweep colour.
        x1 = this._x(L.end_b) + half; color = OV.sweep;
      } else if (L.status !== "active") {
        // Expired or merged: one bar of fade, then gone.
        if (clock - L.end_b >= Math.max(fade, 1) || fade === 0) continue;
        alpha = 0.35; x1 = this._x(L.end_b) + half;
      }
      if (x0 == null) x0 = 0;
      if (x1 < 0 || x0 > W) continue;
      const hot = this.hoverId === L.id || this.selectedId === L.id;
      ctx.globalAlpha = alpha;
      this._seg(ctx, Math.max(x0, -2), Math.min(x1, W), y, hot ? OV.shu : color, 1, [4, 3]);
      // One-bar tick per touch (a merge counts as a touch).
      for (const tb of L.touches || []) {
        if (tb > clock) continue;
        const tx = this._x(tb);
        if (tx == null) continue;
        ctx.strokeStyle = color; ctx.lineWidth = 1; ctx.beginPath();
        ctx.moveTo(Math.round(tx) + 0.5, y - 4); ctx.lineTo(Math.round(tx) + 0.5, y + 4); ctx.stroke();
      }
      let text = null;
      if (tier.label === "full") text = `${L.source} ${L.sig}`;
      else if (tier.label === "source") text = L.source;
      // A swept or ended level keeps its line but gives up its label unless
      // pointed at: what matters on screen is the live book.
      if (L.status !== "active" && !hot) text = null;
      if (hot || (tier.label === "hover" && this.hoverId === L.id)) text = `${L.source} ${L.sig} · ${fmtPx(L.price, this.tick)}`;
      if (text && L.touch > 1 && tier.label === "full") text += ` ×${L.touch}`;
      if (text) labels.push({ text, x: Math.min(x1, W) - 4, y: y - 7, color: hot ? OV.shu : color, alpha, hot, sig: L.sig || 0 });
      ctx.globalAlpha = 1;
      this._hit(L.id, Math.max(x0, 0), y - 4, Math.min(x1, W), y + 4);
    }
    labels.sort((a, b) => (b.hot - a.hot) || (b.sig - a.sig));
    const used = [];
    for (const l of labels) {
      if (!l.hot && used.some((u) => Math.abs(u - l.y) < 12)) continue;
      used.push(l.y);
      ctx.globalAlpha = l.alpha;
      this._label(ctx, l.text, l.x, l.y, l.color, "right");
      ctx.globalAlpha = 1;
    }
  }

  // A sweep the script ignored (cooldown, or shallower than one it already
  // follows) is a 2px dot at its extreme: present, quiet, clickable.
  _ignoredSweeps(ctx, size) {
    const half = this._half(), clock = this.clock;
    for (const s of this.state.sweeps.values()) {
      if (s.script !== "ignored" || !this._shown(s.id)) continue;
      const at = s.extreme_ts != null ? s.extreme_ts : s.b;
      if (at == null || at > clock) continue;
      const x = this._x(at), y = this._y(s.extreme != null ? s.extreme : s.price);
      if (x == null || y == null || y < -4 || y > size.height + 4) continue;
      const cx = x + half, cy = s.dir === "bull" ? y + 6 : y - 6;
      ctx.fillStyle = this.hoverId === s.id || this.selectedId === s.id ? OV.shu : OV.low;
      ctx.beginPath(); ctx.arc(cx, cy, 2, 0, Math.PI * 2); ctx.fill();
      this._hit(s.id, cx - 4, cy - 4, cx + 4, cy + 4);
    }
  }

  _crossings(ctx, size) {
    const half = this._half();
    for (const c of this.state.crossings.values()) {
      if (this._picked(c.id) || !this._shown(c.id)) continue;
      const x = this._x(c.extreme_ts != null ? c.extreme_ts : c.start);
      const y0 = this._y(c.price), y1 = this._y(c.extreme);
      if (x == null || y0 == null || y1 == null) continue;
      // Bracket from level to running extreme, the open crossing's magnitude.
      const hot = this._hot(c.id), color = hot ? OV.shu : OV.sweep;
      ctx.strokeStyle = color; ctx.lineWidth = hot ? 2 : 1;
      const bx = Math.round(x + half + 3) + 0.5;
      ctx.beginPath();
      ctx.moveTo(bx - 3, y0); ctx.lineTo(bx, y0); ctx.lineTo(bx, y1); ctx.lineTo(bx - 3, y1);
      ctx.stroke();
      // Developing: outlined triangle at the extreme, filled once final (marker).
      const up = c.side === "SSL";
      const ty = up ? y1 + 10 : y1 - 10;
      ctx.beginPath();
      if (up) { ctx.moveTo(x, ty - 5); ctx.lineTo(x - 5, ty + 4); ctx.lineTo(x + 5, ty + 4); }
      else { ctx.moveTo(x, ty + 5); ctx.lineTo(x - 5, ty - 4); ctx.lineTo(x + 5, ty - 4); }
      ctx.closePath(); ctx.stroke();
      ctx.lineWidth = 1;
      this._label(ctx, hot ? `cross #${c.lid} ${c.tf} · ${c.count || 0}/3 · ${fmtPx(c.price, this.tick)} → ${fmtPx(c.extreme, this.tick)}` : `${c.count || 0}/3`,
        x + 8, ty, color, "left", hot);
      this._hit(c.id, x - 6, Math.min(y0, y1, ty - 6), bx + 2, Math.max(y0, y1, ty + 6));
    }
  }

  _models(ctx, size) {
    const clock = this.clock, half = this._half();
    const fade = this.reducedMotion ? 0 : this.tfSec;
    const W = size.width;
    for (const d of this.state.devs.values()) {
      if (!this._shown(d.id)) continue;
      const hot = this._hot(d.id) || this.chainIds.has(d.id);
      for (const t of Object.values(d.tracks)) {
        if (!t.fvg) continue;
        const sc = this._setupColor(d.id, OV.shu);
        const color = hot ? sc : OV.model[t.model] || OV.dim;
        if (t.state === "dead" && t.end_b != null && (fade === 0 || clock - t.end_b >= fade)) continue;
        const x0 = this._x(t.fvg.ts);
        const endT = t.end_b != null ? t.end_b : clock;
        const x1 = this._x(endT) + half;
        const yA = this._y(t.fvg.near), yB = this._y(t.fvg.far);
        if (x0 == null || yA == null || yB == null) continue;
        const top = Math.min(yA, yB), h = Math.max(1, Math.abs(yA - yB));
        if (t.state === "ready") { ctx.fillStyle = color + "1f"; ctx.fillRect(x0, top, x1 - x0, h); }
        if (hot) { ctx.fillStyle = sc + "26"; ctx.fillRect(x0, top, x1 - x0, h); }
        ctx.globalAlpha = t.state === "dead" && !hot ? 0.45 : 1;
        ctx.strokeStyle = t.state === "dead" && !hot ? OV.dim : color; ctx.lineWidth = hot ? 2 : 1;
        ctx.setLineDash(t.state === "dead" ? [3, 3] : []);
        ctx.strokeRect(Math.round(x0) + 0.5, Math.round(top) + 0.5, Math.round(x1 - x0), Math.round(h));
        ctx.setLineDash([]);
        ctx.lineWidth = 1;
        ctx.globalAlpha = 1;
        if (t.entry != null && t.stop != null && (hot || (t.ready_b != null && t.state !== "dead"))) {
          const xe = t.ready_b != null ? this._x(t.ready_b) : x0;
          const ye = this._y(t.entry), ys = this._y(t.stop);
          this._seg(ctx, xe, x1, ye, color, hot ? 2 : 1);
          this._seg(ctx, xe, x1, ys, hot ? sc : OV.loss, 1, [1, 2]);
          if (hot) {
            const lx = Math.min(Math.max(x1 + 4, 4), W - 4), al = x1 + 90 > W ? "right" : "left";
            this._label(ctx, `entry ${fmtPx(t.entry, this.tick)}`, lx, ye - 7, sc, al);
            this._label(ctx, `stop ${fmtPx(t.stop, this.tick)}`, lx, ys - 7, sc, al);
          }
        }
        if (hot) this._label(ctx, `${d.id} ${t.model} ${fmtPx(t.fvg.near, this.tick)}-${fmtPx(t.fvg.far, this.tick)}`, Math.max(x0 + 2, 4), top - 10, sc, "left", true);
        else this._label(ctx, t.model, x0 + 2, top - 6, color, "left");
        this._hit(d.id, x0, top, x1, top + h);
      }
    }
    // A selected dev also shows the sweep it grew from: the swept level and
    // the extreme past it, from the sweep's start to the clock.
    for (const d of this.state.devs.values()) {
      const sw = d.sweep;
      if (this.trigger || !this._hot(d.id) || !sw || sw.start_ts == null || this.picks.some((p) => p.kind === "S")) continue;
      const xs = this._x(sw.start_ts), xc = this._x(clock) + half;
      const yl = this._y(sw.level_price), yx = this._y(sw.extreme_price);
      if (xs == null || yl == null) continue;
      this._seg(ctx, Math.max(xs, 0), xc, yl, OV.shu, 1, [6, 3]);
      if (yx != null) {
        this._seg(ctx, Math.max(xs, 0), xc, yx, OV.shu, 1, [1, 3]);
        ctx.strokeStyle = OV.shu; ctx.beginPath(); ctx.moveTo(Math.round(xs) + 0.5, yl); ctx.lineTo(Math.round(xs) + 0.5, yx); ctx.stroke();
      }
      const text = `${d.id} ${d.dir || ""} ${d.tf || ""} · swept ${sw.level_source || "level"} ${fmtPx(sw.level_price, this.tick)} → ${fmtPx(sw.extreme_price, this.tick)}`;
      const ly = (yx != null && ((d.dir === "bull") === (yx > yl)) ? yx : yl) + (d.dir === "bull" ? 12 : -12);
      const lx = Math.max(xs + 4, 4);
      if (lx + ctx.measureText(text).width + 12 > size.width) this._label(ctx, text, size.width - 4, ly, OV.shu, "right", true);
      else this._label(ctx, text, lx, ly, OV.shu, "left", true);
    }
    // A dropped proposal shows for its one bar only, dashed, with the reason.
    for (const p of this.state.dropped) {
      if (p.b !== clock || !p.fvg || !this._shown(p.dev)) continue;
      const x0 = this._x(p.fvg.ts), x1 = this._x(p.b) + half;
      const yA = this._y(p.entry != null ? p.entry : p.fvg.near), yB = this._y(p.stop != null ? p.stop : p.fvg.far);
      if (x0 == null || yA == null || yB == null) continue;
      const color = OV.model[p.model] || OV.dim;
      ctx.strokeStyle = color; ctx.setLineDash([4, 3]);
      ctx.strokeRect(Math.round(x0) + 0.5, Math.round(Math.min(yA, yB)) + 0.5, Math.round(x1 - x0), Math.round(Math.abs(yA - yB)) || 1);
      ctx.setLineDash([]);
      const why = p.reason === "risk" && p.risk != null && p.min_risk != null ? `dropped · ${p.reason} ${p.risk.toFixed(2)} < ${p.min_risk.toFixed(2)}` : `dropped · ${p.reason}`;
      const flip = x1 + 12 + ctx.measureText(why).width > size.width;
      const r = flip ? this._label(ctx, why, x0 - 4, Math.max(yA, yB) + 9, color, "right", true)
        : this._label(ctx, why, x1 + 4, Math.max(yA, yB) + 9, color, "left", true);
      this._hit(p.dev, Math.min(x0, r[0]), Math.min(yA, yB), Math.max(x1, r[2]), r[3]);
    }
  }

  _targets(ctx, size) {
    const clock = this.clock;
    for (const d of this.state.devs.values()) {
      const t = d.target;
      if (!t || t.b > clock || !this._shown(d.id)) continue;
      // The flag marks a live choice: gone once the dev's opportunity was
      // skipped, kept while its trade is open (the TP line takes over there).
      const opp = d.opp && this.state.opps.get(d.opp);
      const trade = d.opp && this.state.trades.get(d.opp);
      if (opp && opp.verdict === "skip" && opp.end_b != null && clock > opp.end_b) continue;
      if (trade && trade.closed_b != null && clock > trade.closed_b) continue;
      if (!opp && d.end_b != null && clock > d.end_b) continue;
      const x = this._x(t.b), y = this._y(t.price);
      if (x == null || y == null) continue;
      // Small filled flag on the chosen level at the selection bar.
      const ink = this._hot(d.id, d.opp) ? OV.shu : OV.ink;
      ctx.fillStyle = ink;
      ctx.fillRect(Math.round(x), Math.round(y) - 9, 1, 9);
      ctx.beginPath(); ctx.moveTo(x + 1, y - 9); ctx.lineTo(x + 9, y - 6); ctx.lineTo(x + 1, y - 3); ctx.closePath(); ctx.fill();
      const text = `target · ${t.rr != null ? t.rr.toFixed(1) : "?"}R`;
      // Near the right edge (the clock bar), put the text left of the flag.
      const left = x + 12 + ctx.measureText(text).width > size.width;
      const r = left ? this._label(ctx, text, x - 4, y - 6, ink, "right") : this._label(ctx, text, x + 12, y - 6, ink, "left");
      this._hit(d.opp || d.id, x - 2, y - 12, r[2], y);
    }
  }

  // A trade as a position box: profit zone entry -> target (green), risk zone
  // entry -> stop (red), the three lines dotted on to the price axis, and a
  // chip on each: side, entry and R:R; target and its R; stop. A plan with no
  // target yet shows the risk zone alone. Open trades run to the clock (at
  // least ~20 bars, so a fresh order is readable); a closed one ends at the
  // exit with its result.
  _trades(ctx, size) {
    const clock = this.clock, W = size.width, half = this._half(), tick = this.tick;
    const minW = Math.max(40 * half, 120);
    const sel = this.selectedId, hov = this.hoverId;
    // Times snap to the display candle that holds them (a 1m event inside a
    // 15m candle, or the clock inside the still-forming last candle).
    const xb = (b) => (b == null ? null : this._x(b - (((b % this.tfSec) + this.tfSec) % this.tfSec)));
    for (const t of this.state.trades.values()) {
      if (t.placed_b == null || t.placed_b > clock || t.entry == null || t.stop == null || !this._shown(t.id)) continue;
      const x0 = xb(t.placed_b);
      if (x0 == null || x0 > W) continue;
      const closed = t.closed_b != null && t.closed_b <= clock;
      let x1 = closed ? xb(t.closed_b) + half : Math.max(xb(clock) + half, x0 + minW);
      if (x1 < 0) continue;
      x1 = Math.min(x1, W);
      const opp = this.state.opps.get(t.id);
      const hot = [t.id, opp && opp.dev].some((id) => id && (id === sel || id === hov)) || this.chainIds.has(t.id);
      const ye = this._y(t.entry), ys = this._y(t.stop), yt = t.tp != null ? this._y(t.tp) : null;
      if (ye == null || ys == null) continue;
      const short = t.direction ? t.direction === "bear" || t.direction === "short" : t.stop > t.entry;
      const sc = this._setupColor(t.id, OV.entry);
      const risk = Math.abs(t.entry - t.stop);
      const rr = t.tp != null && risk > 0 ? Math.abs(t.tp - t.entry) / risk : null;
      const a = hot ? "38" : "1f";
      ctx.fillStyle = OV.loss + a; ctx.fillRect(x0, Math.min(ye, ys), x1 - x0, Math.abs(ys - ye));
      if (yt != null) { ctx.fillStyle = OV.win + a; ctx.fillRect(x0, Math.min(ye, yt), x1 - x0, Math.abs(yt - ye)); }
      if (yt != null) this._seg(ctx, x0, x1, yt, OV.win, 1.5);
      this._seg(ctx, x0, x1, ys, OV.loss, 1.5);
      this._seg(ctx, x0, x1, ye, sc, 2);
      if (hot) for (const [y, c] of [[ye, sc], [ys, OV.loss], [yt, OV.win]]) if (y != null) this._seg(ctx, x1, W, y, c, 1, [1, 3]);
      if (t.fill != null && t.filled_b != null && t.filled_b <= clock) {
        const xf = xb(t.filled_b), yf = this._y(t.fill);
        if (xf != null && yf != null) { ctx.fillStyle = OV.ink; ctx.beginPath(); ctx.arc(xf, yf, 3.5, 0, 2 * Math.PI); ctx.fill(); }
      }
      // Chips right of the box, or left of it when they would run off the pane.
      const state = closed ? "" : t.filled_b != null && t.filled_b <= clock ? " · filled" : " · limit";
      const chips = [
        [ye, `${short ? "SHORT" : "LONG"} ${fmtPx(t.entry, tick)}${rr != null ? ` · R:R ${rr.toFixed(2)}` : ""}${state}`, sc],
        [ys, `STOP ${fmtPx(t.stop, tick)} · -1R`, sc],
      ];
      if (yt != null) chips.push([yt, `TARGET ${fmtPx(t.tp, tick)} · +${rr.toFixed(2)}R`, sc]);
      if (!hot) {
        // Not the selected trade: one small label, so it does not crowd the one being read.
        const lt = `${short ? "short" : "long"} ${fmtPx(t.entry, tick)}${closed ? ` · ${t.reason || "closed"}${t.r_pnl != null ? ` ${t.r_pnl >= 0 ? "+" : ""}${t.r_pnl.toFixed(2)}R` : ""}` : ""}`;
        this._label(ctx, lt, Math.max(x0 + 2, 4), ye + (short ? 9 : -9), sc, "left");
        const ys3 = [ye, ys, yt].filter((y) => y != null);
        this._hit(t.id, x0, Math.min(...ys3) - 3, x1, Math.max(...ys3) + 3);
        continue;
      }
      ctx.save(); ctx.font = OV.fontBold || OV.font;
      const cw = Math.max(...chips.map((c) => ctx.measureText(c[1]).width + 12));
      ctx.restore();
      const cx = x1 + 6 + cw <= W - 4 ? x1 + 6 : x0 - 6 - cw >= 4 ? x0 - 6 - cw : Math.max(4, W - cw - 4);
      // Keep chips apart when two prices sit close together.
      const placed = [];
      for (const c of chips.sort((p, q) => p[0] - q[0])) {
        let y = c[0];
        for (const py of placed) if (Math.abs(y - py) < 20) y = py + 20;
        placed.push(y);
        this._tag(ctx, c[1], cx, y, c[2]);
      }
      if (closed) {
        const r = t.r_pnl, txt = `${(t.reason || "closed").toUpperCase()}${r != null ? ` ${r >= 0 ? "+" : ""}${r.toFixed(2)}R` : ""}`;
        const yr = t.reason === "target" && yt != null ? yt : t.reason === "stop" ? ys : ye;
        this._tag(ctx, txt, Math.max(4, x1 - 6 - (txt.length * 7 + 12)), yr + (yr === yt ? (short ? 14 : -14) : (short ? -14 : 14)), r != null && r < 0 ? OV.loss : OV.win);
      }
      const ys2 = [ye, ys, yt].filter((y) => y != null);
      this._hit(t.id, x0, Math.min(...ys2) - 3, x1, Math.max(...ys2) + 3);
    }
  }

  _reclaim(ctx, size) {
    const clock = this.clock;
    for (const w of this.state.watches.values()) {
      if (!w.armed || w.b > clock || !this._shown(w.id)) continue;
      const end = w.end_b != null ? Math.min(w.end_b, clock) : clock;
      if (w.end_b != null && clock > w.end_b) continue;
      const x0 = this._x(w.b), x1 = this._x(end);
      const y = size.height - 12;
      ctx.strokeStyle = OV.dim; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(x0 + 0.5, y - 4); ctx.lineTo(x0 + 0.5, y + 0.5); ctx.lineTo(x1 + 0.5, y + 0.5); ctx.lineTo(x1 + 0.5, y - 4); ctx.stroke();
      const left = Math.max(0, Math.ceil((w.b + (w.window_s || 3600) - clock) / 60));
      const r = this._label(ctx, `reclaim ${left}m`, x1 + 4, y, OV.dim, "left");
      this._hit(w.id, x0, y - 6, r[2], y + 6);
    }
  }

  _chips(ctx) {
    const clock = this.clock;
    for (const o of this.state.opps.values()) {
      if (o.b == null || o.b > clock || o.total == null || !this._shown(o.id)) continue;
      const x = this._x(o.b);
      const bar = this._barAt(o.b);
      const yTop = bar ? this._y(bar.high) : this._y(o.entry);
      if (x == null || yTop == null) continue;
      const ok = o.min ? o.min.score >= o.min.min_score : true;
      let y = yTop - 30;
      const r1 = this._label(ctx, o.total.toFixed(1), x, y, ok ? OV.ink : OV.dim, "center", true);
      this._hit(o.id, r1[0], r1[1], r1[2], r1[3]);
      if (o.verdict === "skip" && o.end_b != null && o.end_b <= clock) {
        const g = o.gates.find((gg) => gg.o === "skip");
        const txt = `${o.reason || "skip"} ${gateValue(g)}`.trim();
        y -= 17;
        const w = ctx.measureText(txt).width + 8;
        // Skip chip: amber inverted video, the same token the dashboard uses.
        ctx.fillStyle = OV.skip; ctx.fillRect(x - w / 2, y - 7, w, 14);
        ctx.fillStyle = OV.bg; ctx.textAlign = "center"; ctx.fillText(txt, x, y);
        this._hit(o.id, x - w / 2, y - 7, x + w / 2, y + 7);
      }
    }
  }

  // The selection and its parent chain, on top in the highlight colour
  // (chain: dimmer). These re-colour what the chart already draws, at the
  // same place: a level is its segment from pivot to end (the sweep start for
  // a swept level) with its touch ticks, plus how it ended; a sweep is the
  // swept level's segment (selected style), a bracket from level to extreme
  // and a label. The sweep's arrow marker turns red via buildReplayMarkers.
  _picksDraw(ctx, size) {
    const PC = this._setupColor(this.selectedId, OV.shu);
    const W = size.width, half = this._half(), clock = this.clock;
    const selSweep = this.picks.find((p) => p.role === "sel" && p.kind === "S");
    for (const p of [...this.picks].reverse()) {
      if (this._inStep(p.id) || this._isTrigger(p.id)) continue;   // the step / trigger layer draws and labels it
      const g = p.g;
      const sel = p.role === "sel" || (p.kind === "L" && selSweep && selSweep.g.level === p.id);
      ctx.globalAlpha = sel ? 1 : 0.6;
      const w = sel ? 2 : 1;
      const y = this._y(g.price);
      if (y == null) { ctx.globalAlpha = 1; continue; }
      if (p.kind === "S") {
        const xe = this._x(g.extreme_ts), ye = this._y(g.extreme);
        // The level segment comes from the level's own pick; draw it here only
        // when the level is not in the picks (another epoch, say).
        if (!this.picks.some((q) => q.kind === "L" && q.id === g.level)) {
          const x0 = this._x(g.lts), x1 = this._x(g.start) + half;
          if (x0 != null && x1 != null) this._seg(ctx, Math.max(x0, -2), Math.min(x1, W), y, PC, w, [4, 3]);
        }
        if (xe == null) { ctx.globalAlpha = 1; continue; }
        if (ye != null) {
          const bx = Math.round(xe + half + 4) + 0.5;
          ctx.strokeStyle = PC; ctx.lineWidth = w;
          ctx.beginPath(); ctx.moveTo(bx - 4, y); ctx.lineTo(bx, y); ctx.lineTo(bx, ye); ctx.lineTo(bx - 4, ye); ctx.stroke();
          ctx.lineWidth = 1;
        }
        const below = g.extreme != null && g.extreme < g.price;
        const ly = (ye != null ? ye : y) + (below ? 30 : -30);
        const text = `S #${g.lid} ${g.tf} · ${g.how || "?"} · ${fmtPx(g.price, this.tick)} → ${fmtPx(g.extreme, this.tick)}`
          + (g.magnitude_atr != null ? ` · ${g.magnitude_atr.toFixed(1)} ATR` : "") + (g.script === "ignored" ? " · ignored" : "");
        const tw = ctx.measureText(text).width + 12;
        const lx = Math.min(Math.max(xe - tw / 2, 4), W - tw - 4);
        const r = this._label(ctx, text, lx, ly, PC, "left", true);
        this._hit(p.id, Math.min(xe, r[0]), Math.min(y, ye != null ? ye : y, r[1]), Math.max(xe + half + 6, r[2]), Math.max(y, ye != null ? ye : y, r[3]));
      } else {
        const x0 = this._x(g.lts);
        const ended = g.end_b != null;
        const xEnd = ended ? this._x(g.end_b) + half : W;
        if (x0 == null || xEnd == null) { ctx.globalAlpha = 1; continue; }
        this._seg(ctx, Math.max(x0, -2), Math.min(xEnd, W), y, PC, w, [4, 3]);
        ctx.strokeStyle = PC; ctx.lineWidth = 1;
        for (const tb of g.touches || []) {
          if (tb > clock) continue;
          const tx = this._x(tb);
          if (tx == null) continue;
          ctx.beginPath(); ctx.moveTo(Math.round(tx) + 0.5, y - 5); ctx.lineTo(Math.round(tx) + 0.5, y + 5); ctx.stroke();
        }
        if (ended && g.end_reason !== "swept") {
          ctx.lineWidth = w;
          ctx.beginPath(); ctx.moveTo(xEnd - 4, y - 4); ctx.lineTo(xEnd + 4, y + 4); ctx.moveTo(xEnd + 4, y - 4); ctx.lineTo(xEnd - 4, y + 4); ctx.stroke();
          ctx.lineWidth = 1;
        }
        const how = !ended ? "active"
          : g.end_reason === "swept" ? `swept${g.sweep ? " by S #" + g.sweep.split(".")[1] + " " + g.sweep.split(".")[2] : ""}`
          : g.end_reason === "merged" ? `merged into ${g.merged_into ? "#" + g.merged_into.split(".")[1] : "another level"}`
          : g.end_reason;
        const text = `L #${g.lid} ${g.source || ""} ${g.sig != null ? g.sig : ""} · ${fmtPx(g.price, this.tick)} · ${how}`;
        const tw = ctx.measureText(text).width + 12;
        const lx = Math.min(Math.max(Math.min(xEnd, W) - tw, 4), W - tw - 4);
        const r = this._label(ctx, text, lx, y - 14, PC, "left", true);
        this._hit(p.id, Math.max(x0, 0), Math.min(y - 4, r[1]), Math.min(xEnd, W), y + 4);
      }
      ctx.globalAlpha = 1;
    }
  }

  // The diagram's current box, in the step colour on top of everything: the
  // levels, sweeps, FVG boxes, zones and prices its record refers to, each
  // labelled with the role it plays in that step, and a chip in the corner
  // naming the step and listing them. Changes with every step of the cursor.
  _stepDraw(ctx, size) {
    const s = this.step;
    if (!s) return;
    const W = size.width, half = this._half(), C = OV.step, tick = this.tick;
    const xb = s.b != null ? Math.min(this._x(s.b) + half, W) : W;
    const right = [];   // right-edge labels, spread apart after drawing
    for (const z of s.bands || []) {
      const ya = this._y(z.lo), yb = this._y(z.hi);
      if (ya == null || yb == null) continue;
      const top = Math.min(ya, yb), h = Math.max(1, Math.abs(ya - yb));
      ctx.fillStyle = C + "14"; ctx.fillRect(0, top, xb, h);
      this._seg(ctx, 0, xb, ya, C, 1, [2, 4]); this._seg(ctx, 0, xb, yb, C, 1, [2, 4]);
      this._label(ctx, `${z.role} ${fmtPx(z.lo, tick)}-${fmtPx(z.hi, tick)}`, 6, top + 9, C, "left");
    }
    for (const l of s.levels || []) {
      const g = l.g, y = this._y(g.price);
      if (y == null || this._isTrigger(l.id)) continue;
      const x0 = this._x(g.lts), x1 = g.end_b != null ? this._x(g.end_b) + half : W;
      if (x0 == null || x1 == null) continue;
      this._seg(ctx, Math.max(x0, -2), Math.min(x1, W), y, C, 2, [6, 3]);
      const how = g.end_b == null || g.end_b > this.clock ? "" : g.end_reason === "swept" ? " · swept"
        : g.end_reason === "merged" ? ` · merged${g.merged_into ? " into #" + g.merged_into.split(".")[1] : ""}` : ` · ${g.end_reason}`;
      right.push({ y, text: `L #${g.lid} ${g.source || ""} ${g.sig != null ? g.sig : ""} · ${fmtPx(g.price, tick)}${how} · ${l.role}`, id: l.id, x0: Math.max(x0, 0) });
    }
    for (const sw of s.sweeps || []) {
      const g = sw.g, xe = this._x(g.extreme_ts), y = this._y(g.price), ye = this._y(g.extreme);
      if (xe == null || y == null || ye == null || this._isTrigger(sw.id)) continue;
      const xs = this._x(g.start);
      if (xs != null) this._seg(ctx, Math.max(xs, 0), xe + half, y, C, 2);
      const bx = Math.round(xe + half + 6) + 0.5;
      ctx.strokeStyle = C; ctx.lineWidth = 2;
      ctx.beginPath(); ctx.moveTo(bx - 5, y); ctx.lineTo(bx, y); ctx.lineTo(bx, ye); ctx.lineTo(bx - 5, ye); ctx.stroke();
      ctx.lineWidth = 1;
      const below = g.extreme < g.price;
      const text = `S #${g.lid} ${g.tf} · ${g.how || "?"} · ${fmtPx(g.price, tick)} → ${fmtPx(g.extreme, tick)}`
        + (g.magnitude_atr != null ? ` · ${g.magnitude_atr.toFixed(1)} ATR` : "") + ` · ${sw.role}`;
      const tw = ctx.measureText(text).width + 12;
      const r = this._label(ctx, text, Math.min(bx + 4, W - tw - 4), ye + (below ? 12 : -12), C, "left", true);
      this._hit(sw.id, xe - 4, Math.min(y, ye, r[1]), Math.max(bx + 2, r[2]), Math.max(y, ye, r[3]));
    }
    for (const bx of s.boxes || []) {
      const f = bx.fvg, x0 = this._x(f.ts), ya = this._y(f.near), yb = this._y(f.far);
      if (x0 == null || ya == null || yb == null) continue;
      const top = Math.min(ya, yb), h = Math.max(1, Math.abs(ya - yb)), x1 = Math.max(xb, x0 + 2 * half);
      ctx.fillStyle = C + "2a"; ctx.fillRect(x0, top, x1 - x0, h);
      ctx.strokeStyle = C; ctx.lineWidth = 2;
      ctx.strokeRect(Math.round(x0) + 0.5, Math.round(top) + 0.5, Math.round(x1 - x0), Math.round(h));
      ctx.lineWidth = 1;
      const text = `${bx.role}${f.id != null ? " #" + f.id : ""} ${f.tf || ""} ${fmtPx(f.near, tick)}-${fmtPx(f.far, tick)}`;
      this._label(ctx, text, Math.max(x0, 4), Math.max(top - 10, 8), C, "left", true);
    }
    // Prices: a dotted line from a little left of the step bar to the edge.
    const px0 = Math.max(0, xb - 160);
    for (const p of s.prices || []) {
      const y = this._y(p.price);
      if (y == null || y < -10 || y > size.height + 10) continue;
      this._seg(ctx, px0, W, y, C, 1, [1, 3]);
      right.push({ y, text: `${p.key} ${fmtPx(p.price, tick)}` });
    }
    // Right-edge labels top to bottom, at least 14px apart.
    right.sort((a, b) => a.y - b.y);
    let last = -Infinity;
    for (const l of right) {
      const ly = Math.max(l.y - 8, last + 14);
      last = ly;
      const r = this._label(ctx, l.text, W - 4, ly, C, "right", true);
      if (l.id) this._hit(l.id, Math.min(l.x0, r[0]), Math.min(l.y - 4, r[1]), W, Math.max(l.y + 4, r[3]));
    }
    // Corner chip: the step and what it touches.
    const parts = [
      ...(s.levels || []).map((l) => `L#${l.g.lid} ${l.role}`),
      ...(s.sweeps || []).map((x) => `S#${x.g.lid} ${x.role}`),
      ...(s.boxes || []).map((x) => x.role),
      ...(s.bands || []).map((x) => x.role),
      ...(s.prices || []).map((x) => x.key),
    ];
    const chip = `step ${s.node || "?"}${parts.length ? " · " + parts.join(" · ") : " · no chart objects"}`;
    this._label(ctx, chip.length > 140 ? chip.slice(0, 139) + "…" : chip, 8, 14, C, "left", true);
  }

  // The steps a script named with step(id, ...), for any strategy: those of
  // the selection, of the diagram's current record, and of every trade open
  // at the clock, each up to the clock. Drawn by steps.js, as on the trade
  // page.
  _namedSteps(ctx, size) {
    const st = this.state;
    if (!st.steps || !st.steps.size || typeof stepShapes !== "function") return;
    const clock = this.clock, runs = new Set();
    const add = (id) => { if (id && st.steps.has(id)) runs.add(id); };
    add(this.selectedId);
    for (const id of this.chainIds || []) add(id);
    if (this.step) add(this.step.run);
    for (const t of st.trades.values()) {
      if (t.placed_b != null && t.placed_b <= clock && (t.closed_b == null || t.closed_b > clock)) add(t.id);
    }
    if (!runs.size) return;
    const xc = this._x(clock), W = xc != null ? Math.min(size.width, xc + this._half()) : size.width;
    const labels = [];
    const push = (text, x, y, color) => {
      const w = ctx.measureText(text).width + 8;
      const x0 = Math.max(2, Math.min(x, size.width - w - 2));
      labels.push({ text, x0, x1: x0 + w, y: Math.max(9, Math.min(y, size.height - 9)), color });
    };
    let ly = 32;
    for (const id of runs) {
      const t = st.trades.get(id);
      const shapes = stepShapes(st.steps.get(id).filter((s) => s.b <= clock),
        { t0: t ? t.placed_b : null, t1: t && t.closed_b != null && t.closed_b <= clock ? t.closed_b : null });
      drawStepShapes(ctx, { W, push, t0: t ? t.placed_b : clock, fmt: (p) => fmtPx(p, this.tick),
        x: (ts) => this._x(ts), y: (p) => this._y(p) }, shapes);
      ly = drawStepList(ctx, shapes, 8, ly) + 4;
    }
    for (const l of spreadLabels(labels)) stepLabelBox(ctx, l.text, l.x0, l.y, l.color);
    ctx.textAlign = "left";
  }

  // A filled tag: dark text on the colour, so it reads over lines, candles
  // and the outlined labels of every other layer.
  _tag(ctx, text, x, y, color) {
    ctx.save();
    ctx.font = OV.fontBold || OV.font;
    const w = ctx.measureText(text).width + 12;
    ctx.fillStyle = color; ctx.fillRect(x, y - 9, w, 18);
    ctx.fillStyle = OV.bg; ctx.textAlign = "left"; ctx.fillText(text, x + 6, y);
    ctx.restore();
    return [x, y - 9, x + w, y + 9];
  }

  // The sweep behind the selected entry trigger (dev, opportunity or trade),
  // on top of every other object and drawn whichever step the diagram is on:
  // the swept level as a heavy line from its pivot bar (dot) to the bar the
  // sweep finished on, dashed on to the clock; the bars beyond it shaded down
  // (or up) to the sweep's extreme; and two filled tags, one naming the level
  // and its price, one the extreme, the depth and how the sweep ended.
  // `light`: another trade's sweep, not the selection's: thinner, fainter,
  // ends with the sweep (no dash to the clock) and carries only a short tag.
  _triggerDraw(ctx, size, geom, light) {
    const g = geom || this.trigger;
    if (!g || g.price == null) return;
    const W = size.width, half = this._half(), tick = this.tick;
    const C = this._setupColor(light ? g.trade : this.selectedId, OV.trigger);
    const y = this._y(g.price);
    if (y == null) return;
    // A finished sweep ends with its finishing candle: the display candle
    // holding that candle's last second. Records of a higher timeframe are
    // stamped at the candle's close, which is the next candle's open.
    let endT = g.end != null ? g.end : this.clock;
    if (g.close != null && g.close <= this.clock + this.tfSec) { const tl = g.close - 1; endT = tl - (((tl % this.tfSec) + this.tfSec) % this.tfSec); }
    const xs = this._x(g.start), xEnd = this._x(endT), xc = this._x(this.clock);
    if (xs == null || xEnd == null) return;
    const xp = g.lts != null ? this._x(g.lts) : xs;
    const x0 = Math.max(xp != null ? xp : xs, -2), x1 = Math.min(xEnd + half, W);
    const ye = g.extreme != null ? this._y(g.extreme) : null;
    const below = g.extreme != null ? g.extreme < g.price : g.dir === "bull";
    if (light) {
      if (ye != null) {
        const zx0 = Math.max(xs - half, 0), zx1 = Math.min(x1, W);
        ctx.fillStyle = C + "1a"; ctx.fillRect(zx0, Math.min(y, ye), Math.max(1, zx1 - zx0), Math.abs(ye - y));
        this._seg(ctx, zx0, zx1, ye, C + "99", 1);
      }
      this._seg(ctx, x0, x1, y, C + "cc", 2);
      if (xp != null && xp >= 0) { ctx.fillStyle = C; ctx.beginPath(); ctx.arc(xp, y, 3, 0, 2 * Math.PI); ctx.fill(); }
      const t = `swept ${below ? "SSL" : "BSL"} #${g.lid} · ${fmtPx(g.price, tick)}`;
      // The label ends where the sweep does, next to the trade it fed.
      const tw = ctx.measureText(t).width, tx = Math.min(Math.max(x1 - tw, x0, 4), W - tw - 4);
      ctx.fillStyle = C; ctx.fillText(t, tx, y + (below ? -9 : 9));
      this._hit(g.level, Math.min(x0, tx), y - 12, Math.max(x1, tx + tw), y + 12);
      if (ye != null) this._hit(g.id, xs - half, Math.min(y, ye), x1, Math.max(y, ye));
      return;
    }
    // Beyond the level: the sweep's bars, shaded to the extreme.
    if (ye != null) {
      const zx0 = Math.max(xs - half, 0), zx1 = Math.min(x1, W);
      ctx.fillStyle = C + "33"; ctx.fillRect(zx0, Math.min(y, ye), Math.max(1, zx1 - zx0), Math.abs(ye - y));
      this._seg(ctx, zx0, zx1, ye, C, 2);
    }
    // The level: heavy to the end of the sweep, dashed on to the clock.
    this._seg(ctx, x0, x1, y, C, 3);
    if (xc != null && xc + half > x1) this._seg(ctx, x1, Math.min(xc + half, W), y, C, 1, [3, 3]);
    if (xp != null && xp >= 0) {
      ctx.fillStyle = C; ctx.beginPath(); ctx.arc(xp, y, 4.5, 0, 2 * Math.PI); ctx.fill();
      ctx.strokeStyle = OV.bg; ctx.lineWidth = 1; ctx.stroke();
    }
    // Tags: the level's on the side away from the sweep, the extreme's beyond it.
    const side = below ? "SELL-SIDE" : "BUY-SIDE";
    const lt = `SWEPT ${side} LEVEL #${g.lid} · ${g.source || "level"}${g.sig != null ? " sig " + g.sig : ""} · ${fmtPx(g.price, tick)}`;
    ctx.save(); ctx.font = OV.fontBold || OV.font;
    const lw = ctx.measureText(lt).width + 12;
    const et = g.extreme == null ? null
      : `SWEEP ${below ? "LOW" : "HIGH"} ${fmtPx(g.extreme, tick)} · ${Math.abs(g.extreme - g.price).toFixed(tickDecimals(tick))} past`
        + (g.magnitude_atr != null ? ` · ${g.magnitude_atr.toFixed(1)} ATR` : "") + ` · ${g.how || "developing"}`;
    const ew = et ? ctx.measureText(et).width + 12 : 0;
    ctx.restore();
    const clampX = (x, w) => Math.min(Math.max(x, 4), Math.max(4, W - w - 4));
    const r1 = this._tag(ctx, lt, clampX(x0, lw), y + (below ? -14 : 14), C);
    this._hit(g.level, Math.min(x0, r1[0]), Math.min(y - 4, r1[1]), Math.max(x1, r1[2]), Math.max(y + 4, r1[3]));
    if (et && ye != null) {
      const r2 = this._tag(ctx, et, clampX(xs - half, ew), ye + (below ? 14 : -14), C);
      this._hit(g.id, Math.min(xs - half, r2[0]), Math.min(y, ye, r2[1]), Math.max(x1, r2[2]), Math.max(y, ye, r2[3]));
    }
  }

  // The structure level a scripted setup broke (the swing that launched the run
  // into the sweep), as of the clock: a line at its price from the swing's
  // bar (dot), dashed to the clock while unbroken, solid to the break bar
  // once a close went through it, that bar marked with a tick to its close.
  // Never right of the clock bar. The tag (price) only on hover or when a
  // click pinned it, left of the dot so it covers no candles after it.
  _mssDraw(ctx, size, m) {
    if (!m || m.price == null || m.swing_ts == null) return;
    const W = size.width, half = this._half(), C = OV.mss, tick = this.tick;
    const y = this._y(m.price), xs = this._x(m.swing_ts), xclk = this._x(this.clock);
    if (y == null || xs == null || xclk == null) return;
    const right = Math.min(xclk + half, W);
    const broken = m.break_ts != null && m.break_ts <= this.clock;
    const xbk = broken ? this._x(m.break_ts) : null;
    const xe = broken && xbk != null ? Math.min(xbk + half, right) : right;
    const x0 = Math.max(xs, -2), x1 = Math.min(xe, W);
    if (x1 < 0 || x0 > right) return;
    this._seg(ctx, x0, x1, y, C, broken ? 3 : 2, broken ? null : [6, 4]);
    if (xs >= 0 && xs <= right) {
      ctx.fillStyle = C; ctx.beginPath(); ctx.arc(xs, y, 4, 0, 2 * Math.PI); ctx.fill();
      ctx.strokeStyle = OV.bg; ctx.lineWidth = 1; ctx.stroke();
    }
    const down = m.dir ? m.dir === "bear" : (m.close != null && m.close < m.price);
    if (broken && xbk != null && xbk >= 0 && xbk <= right) {
      const yc = m.close != null ? this._y(m.close) : null;
      const yt = yc != null ? yc : y + (down ? 14 : -14);
      ctx.strokeStyle = C; ctx.lineWidth = 2;
      ctx.beginPath(); ctx.moveTo(Math.round(xbk) + 0.5, y); ctx.lineTo(Math.round(xbk) + 0.5, yt); ctx.stroke();
      ctx.fillStyle = C; ctx.beginPath();
      const s = down ? 1 : -1;
      const aw = Math.min(5, half);   // inside the break bar, never past the clock bar
      ctx.moveTo(xbk - aw, yt - 6 * s); ctx.lineTo(xbk + aw, yt - 6 * s); ctx.lineTo(xbk, yt + 1 * s); ctx.closePath(); ctx.fill();
      ctx.lineWidth = 1;
    }
    const hid = MSS_HIT + m.dev;
    this._hit(hid, x0, y - 5, x1, y + 5);
    if (this.hoverId !== hid && this.mssPinned !== hid) return;
    const text = `MSS ${fmtPx(m.price, tick)}${broken ? " broken" : ""}`;
    ctx.save(); ctx.font = OV.fontBold || OV.font;
    const tw = ctx.measureText(text).width + 12;
    ctx.restore();
    // Left of the dot, on the line, where the run into the sweep came from;
    // with no room there, under the line for a bear setup (over it for a
    // bull one), starting at the dot.
    let tx = xs - 10 - tw, ty = y;
    if (tx < 4) { tx = Math.max(4, Math.min(xs, right - tw)); ty = y + (down ? 16 : -16); }
    const r = this._tag(ctx, text, tx, ty, C);
    this._hit(hid, r[0], r[1], r[2], r[3]);
  }

  _highlight(ctx, size) {
    const h = this.highlight;
    if (!h) return;
    ctx.strokeStyle = OV.shu; ctx.lineWidth = 1;
    if (h.price != null) {
      const y = this._y(h.price);
      if (y != null) { this._seg(ctx, 0, size.width, y, OV.shu, 1, [2, 2]); this._label(ctx, fmtPx(h.price, this.tick), size.width - 4, y - 7, OV.shu); }
    }
    if (h.t != null) {
      const x = this._x(h.t);
      if (x != null) { ctx.setLineDash([2, 2]); ctx.beginPath(); ctx.moveTo(Math.round(x) + 0.5, 0); ctx.lineTo(Math.round(x) + 0.5, size.height); ctx.stroke(); ctx.setLineDash([]); }
    }
  }
}

// Series markers for the replay clock. `timeOf(b)` maps a base bar onto the
// display candle that contains it (markers must sit on a series time).
function buildReplayMarkers(state, clock, timeOf, hot = new Set(), opts = {}) {
  const out = [];
  if (!state) return out;
  const show = opts.show || (() => true);
  const push = (b, m) => { if (b != null && b <= clock && show(m.id)) out.push({ time: timeOf(b), ...m }); };
  for (const s of opts.tradesOnly ? [] : state.sweeps.values()) {
    const bull = s.dir === "bull";
    const ignored = s.script === "ignored";
    // Only a sweep the script took on gets words; the rest are shapes. The
    // reason an ignored sweep was ignored is in its tooltip and its run.
    const tracked = s.script === "tracked";
    const text = tracked ? `sweep ${s.magnitude_atr != null ? s.magnitude_atr.toFixed(1) : "?"} ATR` : undefined;
    if (ignored) continue; // drawn by the primitive as a dot at the extreme
    push(s.extreme_ts != null ? s.extreme_ts : s.b, {
      id: s.id, position: bull ? "belowBar" : "aboveBar", shape: bull ? "arrowUp" : "arrowDown",
      color: hot.has(s.id) ? OV.shu : OV.sweep, size: tracked || hot.has(s.id) ? 1 : 0.8,
      text: hot.has(s.id) ? `S #${s.lid} ${s.tf}` : text });
  }
  for (const d of opts.tradesOnly ? [] : state.devs.values()) {
    if (!d.trigger) continue;
    const bull = d.dir === "bull";
    push(d.trigger.b, { id: d.opp || d.id, position: bull ? "belowBar" : "aboveBar", shape: "circle",
      color: OV.model[d.trigger.model] || OV.ink, text: `${d.trigger.model} trig` });
  }
  for (const t of state.trades.values()) {
    const bull = t.direction === "bull" || t.direction === "long";
    if (t.filled_b != null) push(t.filled_b, { id: t.id, position: bull ? "belowBar" : "aboveBar", shape: bull ? "arrowUp" : "arrowDown", color: OV.ink, text: "fill" });
    if (t.closed_b != null && t.reason !== "cancelled") {
      const win = t.result === "win";
      push(t.closed_b, { id: t.id, position: bull ? "aboveBar" : "belowBar", shape: "square",
        color: win ? OV.win : OV.loss, text: `${t.reason} ${t.r_pnl != null ? (t.r_pnl >= 0 ? "+" : "") + t.r_pnl.toFixed(1) + "R" : ""}`.trim() });
    }
  }
  for (const w of opts.tradesOnly ? [] : state.watches.values()) {
    if (w.fire) push(w.fire.b, { id: w.id, position: "belowBar", shape: "circle", color: OV.dim, text: "re-entry" });
  }
  out.sort((a, b) => a.time - b.time);
  return out;
}

if (typeof module === "object" && module.exports) module.exports = { SETUP_COLORS, setupPalette, setupKeyOf, MSS_HIT, ReplayOverlay, buildReplayMarkers, levelTier, gateValue, fmtPx, tickDecimals, OV };
