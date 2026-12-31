// ════════════════════════════════════════════════════════════════════════════
// steps.js: a trade and the steps its strategy saved with it, on a chart.
//
// A strategy script names the steps of a setup with the engine's
// step(id, name, values) and the engine writes them on the trade in the
// backtest sidecar (backtest-engine README, "Steps"). This file draws them
// from the trade record alone and knows no strategy: a step is a label plus
// any of `level`, `zone`, `line`, `mark`, with times `t`, `from`, `to`.
//
// One lightweight-charts 4.1.3 series primitive (series.attachPrimitive) in
// the look of the /replay step layer: heavy coloured segments, outlined
// monospace labels, boxes for zones. Entry, stop and target are drawn the
// same way, from the trade itself.
//
// The functions above the class are pure, so the node test drives them.
// ════════════════════════════════════════════════════════════════════════════
"use strict";

const STP = {
  ink: "#ebe9e2", dim: "#8b8a82", bg: "#0b0b0d",
  entry: "#58a6ff", win: "#37d67a", loss: "#ff5d52",
  // One colour per step, in order; the seventh step reuses the first.
  steps: ["#4dd0e1", "#ff6ec7", "#ffd84d", "#c792ea", "#ff9d52", "#7ee787"],
  font: '10px ui-monospace, "SF Mono", "Cascadia Code", "JetBrains Mono", Menlo, Consolas, monospace',
};

const _num = (x) => (typeof x === "number" && isFinite(x) ? x : null);

// The steps of a trade as things to draw, in time order (call order on a
// tie), numbered from 1. `trade` is {t0, t1}: entry and exit epoch (t1 null
// while open). A level or zone runs from `from` (default its `t`) to `to`
// (default the trade's exit; null = the right edge). A step with no shape
// keeps its place in the list and draws nothing.
function stepShapes(steps, trade) {
  const tr = trade || {};
  const rows = [];
  (Array.isArray(steps) ? steps : []).forEach((s, i) => {
    if (!s || typeof s !== "object" || Array.isArray(s)) return;
    const t = _num(s.t);
    const name = typeof s.name === "string" && s.name ? s.name : `step ${i + 1}`;
    const row = { i, name, label: typeof s.label === "string" && s.label ? s.label : name, t };
    const from = _num(s.from) != null ? _num(s.from) : t;
    const to = _num(s.to) != null ? _num(s.to) : _num(tr.t1);
    if (_num(s.level) != null) row.level = { price: s.level, from, to };
    if (Array.isArray(s.zone) && _num(s.zone[0]) != null && _num(s.zone[1]) != null) {
      row.zone = { lo: Math.min(s.zone[0], s.zone[1]), hi: Math.max(s.zone[0], s.zone[1]), from, to };
    }
    if (Array.isArray(s.line) && s.line.length === 4 && s.line.every((v) => _num(v) != null)) {
      row.line = { t0: s.line[0], p0: s.line[1], t1: s.line[2], p1: s.line[3] };
    }
    if (_num(s.mark) != null && t != null) row.mark = { price: s.mark, t };
    rows.push(row);
  });
  const when = (r) => (r.t != null ? r.t : Infinity);
  rows.sort((a, b) => when(a) - when(b) || a.i - b.i);
  rows.forEach((r, k) => { r.n = k + 1; r.color = STP.steps[k % STP.steps.length]; delete r.i; });
  return rows;
}

// Every price a step draws at.
function stepPrices(shape) {
  const out = [];
  if (shape.level) out.push(shape.level.price);
  if (shape.zone) out.push(shape.zone.lo, shape.zone.hi);
  if (shape.line) out.push(shape.line.p0, shape.line.p1);
  if (shape.mark) out.push(shape.mark.price);
  return out;
}

// Entry, stop and target (and the exit, when it is none of them) as labelled
// levels. `trade` is {entry, stop, tp, exit}; the stop and the target carry
// their distance in R, and an exit that landed on one (within 2% of the
// risk: a stop fills a tick or two through) is named on it rather than
// drawn twice.
function tradeLevels(trade) {
  const t = trade || {}, out = [];
  const entry = _num(t.entry), stop = _num(t.stop), tp = _num(t.tp), exit = _num(t.exit);
  const risk = entry != null && stop != null ? Math.abs(entry - stop) : 0;
  const same = (a, b) => a != null && b != null
    && Math.abs(a - b) <= Math.max(1e-6 * Math.max(1, Math.abs(a)), 0.02 * risk);
  const onStop = same(exit, stop), onTp = !onStop && same(exit, tp);
  if (entry != null) out.push({ key: "entry", price: entry, color: STP.entry, text: "entry" });
  if (stop != null) out.push({ key: "stop", price: stop, color: STP.loss, text: onStop ? "stop · exit" : "stop" });
  if (tp != null) {
    const r = risk > 0 ? ` · ${(Math.abs(tp - entry) / risk).toFixed(1)}R` : "";
    out.push({ key: "tp", price: tp, color: STP.win, text: (onTp ? "target · exit" : "target") + r });
  }
  if (exit != null && !onStop && !onTp) out.push({ key: "exit", price: exit, color: STP.ink, text: "exit" });
  return out;
}

// The price range the chart must show: entry, stop and target, plus every
// step price no farther from the entry than `reach` times the trade's own
// span, so a draw a long way off does not flatten the candles. Null when the
// trade has no prices.
function stepsPriceRange(shapes, trade, reach = 3) {
  const t = trade || {};
  const own = [t.entry, t.stop, t.tp, t.exit].map(_num).filter((p) => p != null);
  if (!own.length) return null;
  const anchor = _num(t.entry) != null ? t.entry : own[0];
  const span = Math.max(...own.map((p) => Math.abs(p - anchor)));
  let lo = Math.min(...own), hi = Math.max(...own);
  for (const s of shapes || []) {
    for (const p of stepPrices(s)) {
      if (span > 0 && Math.abs(p - anchor) > reach * span) continue;
      if (p < lo) lo = p;
      if (p > hi) hi = p;
    }
  }
  return { lo, hi };
}

// The earliest time a step refers to, no earlier than `capSec` before the
// entry: where the chart's first load should start. Null without steps.
function stepsStart(shapes, entryEpoch, capSec = 12 * 3600) {
  let first = null;
  for (const s of shapes || []) {
    const ts = [s.t, s.level && s.level.from, s.zone && s.zone.from, s.line && s.line.t0, s.mark && s.mark.t];
    for (const x of ts) if (_num(x) != null && (first == null || x < first)) first = x;
  }
  if (first == null) return null;
  return entryEpoch != null ? Math.max(first, entryEpoch - capSec) : first;
}

// Move labels apart: each is {x0, x1, y}; a label that overlaps one already
// placed (within `gap` px vertically and sharing x) moves down. In place.
function spreadLabels(labels, gap = 15) {
  const placed = [];
  for (const l of labels.slice().sort((a, b) => a.y - b.y)) {
    let moved = true, guard = 0;
    while (moved && guard++ < 50) {
      moved = false;
      for (const p of placed) {
        if (l.x0 < p.x1 && p.x0 < l.x1 && Math.abs(l.y - p.y) < gap) { l.y = p.y + gap; moved = true; }
      }
    }
    placed.push(l);
  }
  return labels;
}

// Draw step shapes on a canvas. `env` maps the chart: x(t) and y(price)
// return a coordinate or null, fmt(price) writes a price, W is the width,
// t0 the time a shape without a `from` starts at, and push(text, x, y,
// color) collects the labels for the caller to place. Shared by the trade
// page (TradeStepsOverlay) and the /replay overlay, so a step looks the same
// in both.
function drawStepShapes(ctx, env, shapes) {
  const { W, push } = env;
  const _x = (t) => env.x(t), _y = (p) => env.y(p), fmt = env.fmt;
  const seg = (x0, y0, x1, y1, color, width) => {
    ctx.strokeStyle = color; ctx.lineWidth = width; ctx.setLineDash([]);
    ctx.beginPath(); ctx.moveTo(Math.round(x0), Math.round(y0) + 0.5); ctx.lineTo(Math.round(x1), Math.round(y1) + 0.5); ctx.stroke();
  };
  for (const s of shapes) {
    const C = s.color, tag = `${s.n} ${s.label}`;
    let named = false;
    if (s.zone) {
      const x0 = _x(s.zone.from != null ? s.zone.from : env.t0);
      const x1 = s.zone.to != null ? _x(s.zone.to) : W;
      const ya = _y(s.zone.lo), yb = _y(s.zone.hi);
      if (x0 != null && x1 != null && ya != null && yb != null) {
        const top = Math.min(ya, yb), h = Math.max(1, Math.abs(ya - yb)), w = Math.max(4, x1 - x0);
        ctx.fillStyle = C + "2a"; ctx.fillRect(x0, top, w, h);
        ctx.strokeStyle = C; ctx.lineWidth = 2;
        ctx.strokeRect(Math.round(x0) + 0.5, Math.round(top) + 0.5, Math.round(w), Math.round(h));
        push(`${tag} ${fmt(s.zone.lo)}-${fmt(s.zone.hi)}`, x0, top - 10, C);
        named = true;
      }
    }
    if (s.level) {
      const x0 = _x(s.level.from != null ? s.level.from : env.t0);
      const x1 = s.level.to != null ? _x(s.level.to) : W;
      const y = _y(s.level.price);
      if (x0 != null && x1 != null && y != null) {
        seg(Math.max(x0, -2), y, Math.min(Math.max(x1, x0 + 4), W), y, C, 2);
        push(`${tag} ${fmt(s.level.price)}`, x0, y - 10, C);
        named = true;
      }
    }
    if (s.line) {
      const x0 = _x(s.line.t0), x1 = _x(s.line.t1), y0 = _y(s.line.p0), y1 = _y(s.line.p1);
      if (x0 != null && x1 != null && y0 != null && y1 != null) {
        seg(x0, y0, x1, y1, C, 2);
        if (!named) { push(tag, x0, y0 - 10, C); named = true; }
      }
    }
    if (s.mark) {
      const x = _x(s.mark.t), y = _y(s.mark.price);
      if (x != null && y != null) {
        const yl = s.level ? _y(s.level.price) : null;
        if (yl != null) {
          // From the level to the mark: how far price went through it.
          const bx = Math.round(x) + 0.5;
          ctx.strokeStyle = C; ctx.lineWidth = 2;
          ctx.beginPath(); ctx.moveTo(bx - 5, yl); ctx.lineTo(bx, yl); ctx.lineTo(bx, y); ctx.lineTo(bx - 5, y); ctx.stroke();
          ctx.lineWidth = 1;
          push(`${s.n} → ${fmt(s.mark.price)}`, x + 6, y + (y > yl ? 10 : -10), C);
        } else {
          ctx.fillStyle = C;
          ctx.beginPath(); ctx.moveTo(x, y - 5); ctx.lineTo(x + 5, y); ctx.lineTo(x, y + 5); ctx.lineTo(x - 5, y); ctx.closePath(); ctx.fill();
          push(named ? `${s.n} ${fmt(s.mark.price)}` : `${tag} ${fmt(s.mark.price)}`, x + 8, y, C);
          named = true;
        }
      }
    }
  }
}

// An outlined label, left edge at x.
function stepLabelBox(ctx, text, x, y, color) {
  const w = ctx.measureText(text).width + 8;
  ctx.fillStyle = STP.bg; ctx.fillRect(x, y - 7, w, 14);
  ctx.strokeStyle = color; ctx.lineWidth = 1; ctx.strokeRect(Math.round(x) + 0.5, Math.round(y - 7) + 0.5, Math.round(w) - 1, 13);
  ctx.fillStyle = color; ctx.textAlign = "left"; ctx.fillText(text, x + 4, y);
}

// The step list, one outlined line per step from (x, y) down: every step,
// drawn or not.
function drawStepList(ctx, shapes, x, y) {
  for (const s of shapes) {
    stepLabelBox(ctx, s.label === s.name ? `${s.n} ${s.name}` : `${s.n} ${s.name}: ${s.label}`, x, y, s.color);
    y += 16;
  }
  return y;
}

class _StepsRenderer {
  constructor(ov) { this.ov = ov; }
  draw(target) {
    target.useMediaCoordinateSpace(({ context, mediaSize }) => this.ov._draw(context, mediaSize));
  }
}

class _StepsPaneView {
  constructor(ov) { this.ov = ov; this._r = new _StepsRenderer(ov); }
  zOrder() { return "top"; }
  renderer() { return this._r; }
}

class TradeStepsOverlay {
  constructor() {
    this.chart = null; this.series = null; this._requestUpdate = null;
    this.bars = [];            // candles in the series, time ascending
    this.trade = null;         // {entry, stop, tp, exit, t0, t1}
    this.shapes = [];          // stepShapes()
    this.fmt = (p) => String(p);
    this._view = new _StepsPaneView(this);
  }

  // ── ISeriesPrimitive (4.1.3) ─────────────────────────────────────────────
  attached({ chart, series, requestUpdate }) { this.chart = chart; this.series = series; this._requestUpdate = requestUpdate; }
  detached() { this.chart = null; this.series = null; this._requestUpdate = null; }
  updateAllViews() {}
  paneViews() { return [this._view]; }

  // ── inputs ───────────────────────────────────────────────────────────────
  set(trade, steps) {
    this.trade = trade || null;
    this.shapes = trade ? stepShapes(steps, trade) : [];
    this.update();
  }
  setBars(bars) { this.bars = bars || []; this.update(); }
  clear() { this.trade = null; this.shapes = []; this.update(); }
  update() { if (this._requestUpdate) this._requestUpdate(); }

  // ── coordinates ──────────────────────────────────────────────────────────
  _tf() {
    const b = this.bars;
    return b.length > 1 ? Math.max(1, b[1].time - b[0].time) : 60;
  }
  // Epoch -> x through the bar index, extrapolating one bar per period
  // outside the loaded bars (as the replay overlay does).
  _x(t) {
    const bars = this.bars;
    if (!this.chart || !bars.length || t == null) return null;
    const tf = this._tf(), n = bars.length - 1;
    let logical;
    if (t <= bars[0].time) logical = (t - bars[0].time) / tf;
    else if (t >= bars[n].time) logical = n + (t - bars[n].time) / tf;
    else {
      let lo = 0, hi = n;
      while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (bars[mid].time <= t) lo = mid; else hi = mid - 1; }
      logical = lo + (t - bars[lo].time) / (bars[Math.min(lo + 1, n)].time - bars[lo].time || tf);
    }
    return this.chart.timeScale().logicalToCoordinate(logical);
  }
  _y(p) { return p == null || !this.series ? null : this.series.priceToCoordinate(p); }

  // ── drawing ──────────────────────────────────────────────────────────────
  _seg(ctx, x0, y0, x1, y1, color, width, dash) {
    ctx.strokeStyle = color; ctx.lineWidth = width; ctx.setLineDash(dash || []);
    ctx.beginPath(); ctx.moveTo(Math.round(x0), Math.round(y0) + 0.5); ctx.lineTo(Math.round(x1), Math.round(y1) + 0.5); ctx.stroke();
    ctx.setLineDash([]);
  }
  _draw(ctx, size) {
    const tr = this.trade;
    if (!tr || !this.bars.length) return;
    const W = size.width, H = size.height;
    ctx.save();
    ctx.font = STP.font; ctx.textBaseline = "middle";
    const xa = this._x(tr.t0), xe = tr.t1 != null ? this._x(tr.t1) : W;
    const labels = [];   // {text, x0, x1, y, color, align}
    const push = (text, x, y, color, align) => {
      // A price off the top or bottom of the chart keeps its label at that
      // edge, with an arrow.
      if (y < 0 || y > H) text = `${y < 0 ? "↑" : "↓"} ${text}`;
      const w = ctx.measureText(text).width + 8;
      const x0 = align === "right" ? x - w : Math.max(2, Math.min(x, W - w - 2));
      labels.push({ text, x0, x1: x0 + w, y: Math.max(9, Math.min(y, H - 9)), color });
    };

    // Entry to stop and entry to target, shaded over the life of the trade.
    const lv = tradeLevels(tr);
    const ye = this._y(tr.entry);
    if (xa != null && xe != null && ye != null) {
      for (const [p, c] of [[tr.stop, STP.loss], [tr.tp, STP.win]]) {
        const y = this._y(p);
        if (y == null) continue;
        ctx.fillStyle = c + "14";
        ctx.fillRect(xa, Math.min(y, ye), Math.max(1, xe - xa), Math.abs(y - ye));
      }
    }

    // Steps, first to last, so a later step draws over an earlier one.
    drawStepShapes(ctx, { W, push, t0: tr.t0, fmt: this.fmt, x: (t) => this._x(t), y: (p) => this._y(p) }, this.shapes);

    // Entry, stop, target: a line over the trade, dotted on to the edge,
    // named at the right.
    for (const l of lv) {
      const y = this._y(l.price);
      if (y == null) continue;
      if (xa != null && xe != null) this._seg(ctx, xa, y, Math.max(xe, xa + 4), y, l.color, 2, l.key === "entry" ? [5, 3] : null);
      const from = xa != null && xe != null ? Math.max(xe, xa + 4) : 0;
      this._seg(ctx, from, y, W, y, l.color, 1, [1, 3]);
      push(`${l.text} ${this.fmt(l.price)}`, W - 4, y, l.color, "right");
    }

    for (const l of spreadLabels(labels)) stepLabelBox(ctx, l.text, l.x0, l.y, l.color);
    drawStepList(ctx, this.shapes, 8, 14);
    ctx.restore();
  }
}

if (typeof module !== "undefined" && module.exports) {
  module.exports = { stepShapes, stepPrices, tradeLevels, stepsPriceRange, stepsStart, spreadLabels, drawStepShapes, drawStepList, stepLabelBox, TradeStepsOverlay };
}
