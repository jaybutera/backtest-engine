// ════════════════════════════════════════════════════════════════════════════
// diagram.js: a strategy's decision diagram IS its own page
// (<strategies>/<strategy>/debugger/diagram.html), loaded same-origin in an
// iframe and driven in place: the selected decision run is painted onto its
// own <g data-node-id> and <path data-edge-id> elements, its edge pills get
// the real values, and the value card is injected into its document under
// the current node. Nothing is redrawn; what the user reads standalone is
// what the debugger lights up. Pure helpers (nodeOf, bfsPath, computeRunPath)
// have no DOM access and are exported for the node test.
// ════════════════════════════════════════════════════════════════════════════
"use strict";

const SVGNS = "http://www.w3.org/2000/svg";

function nodeOf(rec, nodeMap) {
  if (rec.n) return rec.n;
  const kn = nodeMap && nodeMap.kind_nodes && nodeMap.kind_nodes[rec.k];
  if (!kn) return null;
  if (typeof kn === "string") return kn;
  if (kn.by_source) return kn.by_source[(rec.v && rec.v.source) || ""] || kn.by_source[""] || null;
  return null;
}

function edgeIndex(candidate) {
  const out = new Map(), byId = new Map();
  for (const e of candidate.edges) {
    if (!out.has(e.from)) out.set(e.from, []);
    out.get(e.from).push(e);
    byId.set(e.id, e);
  }
  return { out, byId };
}

// Shortest edge path a -> b over candidate edges (implied nodes between two
// traced nodes, e.g. sweep -> handoff -> coolq). Returns edges or null.
function bfsPath(idx, a, b, maxDepth = 8) {
  if (a === b) return [];
  const prev = new Map([[a, null]]);
  let frontier = [a];
  for (let d = 0; d < maxDepth && frontier.length; d++) {
    const next = [];
    for (const n of frontier) {
      for (const e of idx.out.get(n) || []) {
        if (prev.has(e.to)) continue;
        prev.set(e.to, e);
        if (e.to === b) {
          const path = [];
          let cur = e;
          while (cur) { path.unshift(cur); cur = prev.get(cur.from); }
          return path;
        }
        next.push(e.to);
      }
    }
    frontier = next;
  }
  return null;
}

function num(x, d = 2) { return typeof x === "number" && isFinite(x) ? x.toFixed(d) : x == null ? "-" : String(x); }

// "{risk} ATR" with the record's values filled in: numbers to two decimals,
// "{hour!}" as written. The templates come from the strategy's node_map.json.
function fillTemplate(template, v) {
  return template.replace(/\{(\w+)(!?)\}/g, (_, k, raw) => (raw ? String(v[k]) : num(v[k])));
}

// The real value a taken edge's pill shows beside its yes/no.
function pillValue(rec, nodeMap) {
  const v = rec.v || {};
  const own = nodeMap && nodeMap.pills && nodeMap.pills[rec.n];
  if (own) return fillTemplate(own, v);
  switch (rec.n) {
    case "crossq": return v.atr ? `${num(Math.abs(v.extreme - v.level) / v.atr)} ATR` : "";
    case "doneq": return v.how === "back_in" ? "back in" : `${v.count} bars`;
    case "coolq": return rec.o === "ignored" ? `${v.cooldown_left} left` : "free";
    case "dupq": return v.deeper ? "deeper" : "";
    case "merge": return v.dist != null ? `dist ${num(v.dist)}` : "";
    case "targetq": return v.target ? `${num(v.target.rr, 1)}R` : "";
    case "minq": return num(v.score);
    default: break;
  }
  const c = rec.cmp && rec.cmp[0];
  return c && typeof c.lv === "number" ? `${c.l} ${num(c.lv)}` : "";
}

function reasonOf(rec, nodeMap) {
  const v = rec.v || {};
  const own = nodeMap && nodeMap.reasons && nodeMap.reasons[rec.n];
  if (own && rec.k === "adm.gate") return fillTemplate(own, v);
  if (rec.n === "coolq" || rec.k === "tr.cool") return `cooldown ${v.cooldown_left} bars`;
  if (rec.k === "trk.try" && v.risk != null && v.min_risk != null && rec.o === "risk") return `risk ${num(v.risk)} < ${num(v.min_risk)}`;
  return v.reason || v.inv || rec.o || "";
}

// The lit path of one run on one bar. Returns
//   nodes: Map id -> {state: pass|implied|end|take, reason, recIdx}
//   edges: Map edgeId -> pill text ("" for implied edges)
function computeRunPath(recs, candidate, nodeMap, idx) {
  idx = idx || edgeIndex(candidate);
  const nodes = new Map(), edges = new Map();
  const oe = (nodeMap && nodeMap.outcome_edges) || {};
  const outDeg = (id) => (idx.out.get(id) || []).length;
  const set = (id, st) => {
    const cur = nodes.get(id);
    const rank = { implied: 0, pass: 1, take: 2, end: 2 };
    if (!cur || rank[st.state] >= rank[cur.state] || st.force) nodes.set(id, { ...(cur || {}), ...st });
  };
  let prevEnd = null; // where the previous record left the run (its outcome edge target, or its node)
  recs.forEach((rec, i) => {
    const n = nodeOf(rec, nodeMap);
    if (!n) return;
    if (prevEnd && prevEnd !== n && !n.startsWith("x_") && !prevEnd.startsWith("x_")) {
      const path = bfsPath(idx, prevEnd, n);
      if (path) {
        for (const e of path) { if (!edges.has(e.id)) edges.set(e.id, ""); }
        for (const e of path.slice(0, -1)) set(e.to, { state: "implied" });
      }
    }
    set(n, { state: "pass", recIdx: i });
    prevEnd = n;
    const map = oe[n];
    if (map && rec.o != null && Object.prototype.hasOwnProperty.call(map, rec.o)) {
      const eid = map[rec.o];
      const waits = (nodeMap.wait_outcomes || []).includes(rec.o);
      if (eid === null && waits) {
        // Still waiting: the run continues on a later bar from this node.
        set(n, { state: "pass", recIdx: i, waiting: true });
      } else if (eid === null) {
        set(n, { state: "end", reason: reasonOf(rec, nodeMap), recIdx: i });
      } else {
        const e = idx.byId.get(eid);
        if (e) {
          const val = pillValue(rec, nodeMap);
          edges.set(eid, `${e.label || rec.o}${val ? " · " + val : ""}`);
          // An error edge into a node with no way out is where the run ended.
          if (e.role === "error" && outDeg(e.to) === 0) set(e.to, { state: "end", reason: reasonOf(rec, nodeMap), recIdx: i });
          prevEnd = e.to;
        }
      }
    }
    if (n === "take" || (rec.k === "adm.result" && rec.v && rec.v.decision === "take")) set("take", { state: "take", recIdx: i });
    // An exit is the end of a trade, not a refusal: a winner reads like
    // take(), a loser stays passed (its stop edge into the reclaim lane shows
    // what happens next).
    if (rec.k === "book.closed") set(n, { state: rec.v && rec.v.result === "win" ? "take" : "pass", recIdx: i, reason: null, force: true });
  });
  return { nodes, edges };
}


// State styles injected into the archify document. They only add to its
// theme: a run dims what it did not touch, thickens what it did, fills the
// node where it ended (amber) or took (green), and outlines the cursor.
const RP_STYLE = `
.rp-has-run g[data-node-id]:not(.rp-on) { opacity: .22; }
.rp-has-run path[data-edge-id]:not(.rp-taken):not(.rp-ghost) { opacity: .12; }
.rp-has-run g[data-edge-id]:not(.rp-taken) { opacity: .12; }
g[data-node-id].rp-on { opacity: 1; }
g[data-node-id].rp-pass rect:nth-of-type(2) { stroke: #f5fbff !important; stroke-width: 2.2 !important; }
g[data-node-id].rp-implied rect:nth-of-type(2) { stroke: #9eb0c7 !important; stroke-width: 1.6 !important; stroke-dasharray: 4 3; }
g[data-node-id].rp-end rect:nth-of-type(2) { fill: #f2b544 !important; stroke: #ffd98a !important; stroke-width: 2.2 !important; }
g[data-node-id].rp-take rect:nth-of-type(2) { fill: #34d399 !important; stroke: #a7f3d0 !important; stroke-width: 2.2 !important; }
g[data-node-id].rp-cur rect:nth-of-type(2) { stroke: #ff6b57 !important; stroke-width: 3 !important; filter: drop-shadow(0 0 6px rgba(255,107,87,.55)); }
g[data-node-id].rp-end text, g[data-node-id].rp-take text { fill: #07101e !important; }
g[data-node-id].rp-end .semantic-sigil, g[data-node-id].rp-take .semantic-sigil { stroke: #07101e; }
path[data-edge-id].rp-taken { stroke: #f5fbff !important; stroke-width: 2.6 !important; opacity: 1 !important; filter: drop-shadow(0 0 4px rgba(245,251,255,.45)); }
path[data-edge-id].rp-ghost { stroke: #7890ad !important; stroke-width: 2 !important; stroke-dasharray: 3 3; opacity: .55 !important; }
g[data-edge-id].rp-taken { opacity: 1 !important; }
g[data-edge-id].rp-taken rect { stroke: #f5fbff; stroke-width: 1; fill: #07101e; }
g[data-edge-id].rp-taken text { fill: #f5fbff !important; font-weight: 700; }
.rp-badge { font: 700 11px ui-monospace, Menlo, Consolas, monospace; pointer-events: none; }
.rp-reason { font: 600 8.5px ui-monospace, Menlo, Consolas, monospace; fill: #07101e; pointer-events: none; }
.rp-card {
  position: absolute; z-index: 60; width: 300px; max-height: 320px; overflow-y: auto; box-sizing: border-box;
  background: rgba(6, 14, 28, .97); color: #f5fbff; border: 1px solid #2c4564; box-shadow: 0 10px 28px rgba(0,0,0,.55);
  padding: 8px 10px; font: 11px/16px ui-monospace, "SF Mono", Menlo, Consolas, monospace; font-variant-numeric: tabular-nums;
  border-radius: 6px;
}
.rp-card .fd-card-t { font-weight: 700; font-size: 11px; letter-spacing: .06em; }
.rp-card .fd-card-s { color: #7890ad; font-size: 9px; margin-bottom: 6px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.rp-card .fd-row { display: grid; grid-template-columns: 1fr auto; column-gap: 8px; }
.rp-card .fd-row .k { color: #9eb0c7; }
.rp-card .fd-row .v { text-align: right; }
.rp-card .fd-row .f { grid-column: 1 / -1; color: #52667f; font-size: 9px; text-align: right; margin-top: -3px; }
.rp-card .fd-row.verdict.ok .v { color: #5eead4; font-weight: 700; }
.rp-card .fd-row.verdict.no .v { color: #fda4af; font-weight: 700; }
.rp-card .fd-row.outcome.end .v { color: #fcd34d; font-weight: 700; }
.rp-card .fd-row.outcome.take .v { color: #5eead4; font-weight: 700; }
.rp-card .fd-row.outcome.loss .v { color: #fda4af; }
.rp-card .fd-rule { border-top: 1px solid #1d3350; margin: 6px 0 4px; }
.rp-card .fd-knobs { color: #52667f; font-size: 9px; margin-top: 6px; }
.rp-card a { color: #67e8f9; text-decoration: none; cursor: pointer; }
.rp-card a:hover { text-decoration: underline; }
.rp-card .d { color: #52667f; }
`;

class FlowDiagram {
  // host: the pane. data: {geometry, candidate, details, node_map, html_url?}.
  // The archify page is loaded into an iframe; until it has loaded, setRun()
  // just remembers the selection and paints it on load.
  constructor(host, data, cb = {}) {
    this.host = host; this.data = data; this.cb = cb;
    this.idx = edgeIndex(data.candidate);
    this.selection = null;
    this.ready = false;
    this.doc = null; this.svg = null; this.card = null;
    this.nodeEls = new Map(); this.edgeEls = new Map(); this.pillEls = new Map();
    this.pillText = new Map(); // edge id -> original pill label
    this.offIds = Object.keys(data.node_map.off_diagram || {});
    this._build();
  }

  _build() {
    this.host.innerHTML = "";
    this.host.classList.add("fd-host");
    const frame = document.createElement("iframe");
    frame.className = "fd-frame";
    const strategy = (this.data && this.data.strategy) || "";
    frame.title = `${strategy} decision diagram`;
    // The page reads its theme from the URL and its motion setting from
    // localStorage, which this same-origin parent shares; the style preset
    // refuses to change in embed mode, so it is set on the document on load.
    try { localStorage.setItem("archify-theme", "dark"); localStorage.setItem("archify-motion", "live"); } catch (e) { /* storage blocked */ }
    frame.src = this.data.html_url || `/replay/diagram.html?strategy=${encodeURIComponent(strategy)}&embed=1&theme=dark`;
    frame.addEventListener("load", () => this._onLoad());
    this.host.appendChild(frame);
    this.frame = frame;
    // Decision points the diagram does not draw yet: a strip under the frame.
    const strip = document.createElement("div");
    strip.className = "fd-off";
    strip.hidden = !this.offIds.length;
    strip.innerHTML = this.offIds.map((id) =>
      `<button type="button" class="fd-off-chip" data-id="${id}" title="${(this.data.node_map.off_diagram[id] || "").replace(/"/g, "&quot;")}">${id}</button>`).join("");
    strip.addEventListener("click", (ev) => {
      const b = ev.target.closest("[data-id]");
      if (b && this.cb.onNodeClick) this.cb.onNodeClick(b.dataset.id);
    });
    this.host.appendChild(strip);
    this.strip = strip;
    // Card for an off-diagram cursor lives in the parent, under the strip.
    this.offCard = document.createElement("div");
    this.offCard.className = "fd-card fd-off-card";
    this.offCard.hidden = true;
    this.offCard.addEventListener("click", (ev) => this._cardClick(ev));
    this.host.appendChild(this.offCard);
  }

  _onLoad() {
    let doc;
    try { doc = this.frame.contentDocument; } catch (e) { doc = null; }
    if (!doc) return;
    this.doc = doc;
    this.svg = doc.querySelector("svg[viewBox]");
    if (!this.svg) return;
    const html = doc.documentElement;
    html.setAttribute("data-theme", "dark");
    html.setAttribute("data-preset", "signal-flow");
    this.svg.setAttribute("data-preset", "signal-flow");
    this.svg.setAttribute("data-theme", "dark");
    if (!html.getAttribute("data-motion")) html.setAttribute("data-motion", "live");
    const st = doc.createElement("style");
    st.textContent = RP_STYLE;
    doc.head.appendChild(st);
    this.nodeEls.clear(); this.edgeEls.clear(); this.pillEls.clear();
    for (const g of this.svg.querySelectorAll("g[data-node-id]")) this.nodeEls.set(g.dataset.nodeId, g);
    for (const p of this.svg.querySelectorAll("path[data-edge-id]")) this.edgeEls.set(p.dataset.edgeId, p);
    for (const g of this.svg.querySelectorAll("g[data-edge-id]")) {
      const t = g.querySelector("text"), r = g.querySelector("rect");
      if (!t || !r) continue;
      this.pillEls.set(g.dataset.edgeId, { g, t, r, w0: parseFloat(r.getAttribute("width")) || 30, x0: parseFloat(r.getAttribute("x")) || 0 });
      this.pillText.set(g.dataset.edgeId, t.textContent);
    }
    // Our clicks first: a node on the selected run moves the cursor there and
    // the page's own focus mode stays out of it; any other node is archify's.
    doc.addEventListener("click", (ev) => {
      const g = ev.target.closest && ev.target.closest("g[data-node-id]");
      if (!g) return;
      const id = g.dataset.nodeId;
      if (this.path && this.path.nodes.has(id) && this.cb.onNodeClick) {
        ev.stopPropagation(); ev.preventDefault();
        this.cb.onNodeClick(id);
      }
    }, true);
    this.card = doc.createElement("div");
    this.card.className = "rp-card";
    this.card.hidden = true;
    this.card.addEventListener("click", (ev) => this._cardClick(ev));
    doc.body.appendChild(this.card);
    this.ready = true;
    if (this.selection) { this.setRun(this.selection); this.scrollToCurrent(); }
  }

  _cardClick(ev) {
    const a = ev.target.closest("[data-focus]");
    if (a && this.cb.onFocus) { ev.preventDefault(); this.cb.onFocus(JSON.parse(a.dataset.focus)); }
  }

  resize() { /* the page lays itself out inside the frame */ }

  _clear() {
    if (!this.ready) return;
    this.svg.classList.remove("rp-has-run");
    for (const g of this.nodeEls.values()) {
      g.classList.remove("rp-on", "rp-pass", "rp-implied", "rp-end", "rp-take", "rp-cur");
      for (const b of g.querySelectorAll(".rp-badge, .rp-reason, .rp-reason-bg")) b.remove();
    }
    for (const p of this.edgeEls.values()) p.classList.remove("rp-taken", "rp-ghost");
    for (const [id, pe] of this.pillEls) {
      pe.g.classList.remove("rp-taken");
      pe.t.textContent = this.pillText.get(id);
      pe.r.setAttribute("width", pe.w0); pe.r.setAttribute("x", pe.x0);
    }
    for (const c of this.strip.querySelectorAll(".fd-off-chip")) c.className = "fd-off-chip";
    if (this.card) this.card.hidden = true;
    this.offCard.hidden = true;
  }

  // sel: {recs: records of the selected run on this bar, cursor, others: [recs...]}
  setRun(sel) {
    this.selection = sel;
    if (!this.ready) return;
    this._clear();
    this.path = null;
    if (!sel || !sel.recs || !sel.recs.length) return;
    this.svg.classList.add("rp-has-run");
    for (const o of sel.others || []) {
      const gp = computeRunPath(o, this.data.candidate, this.data.node_map, this.idx);
      for (const eid of gp.edges.keys()) { const p = this.edgeEls.get(eid); if (p) p.classList.add("rp-ghost"); }
    }
    const path = computeRunPath(sel.recs, this.data.candidate, this.data.node_map, this.idx);
    for (const [id, st] of path.nodes) {
      const g = this.nodeEls.get(id);
      if (!g) { const c = this.strip.querySelector(`[data-id="${id}"]`); if (c) c.classList.add("on", st.state); continue; }
      g.classList.add("rp-on", `rp-${st.state}`);
      if (st.state === "implied") continue;
      const r = g.querySelector("rect");
      const x = parseFloat(r.getAttribute("x")), y = parseFloat(r.getAttribute("y"));
      const w = parseFloat(r.getAttribute("width")), h = parseFloat(r.getAttribute("height"));
      const badge = this.doc.createElementNS(SVGNS, "text");
      badge.setAttribute("class", "rp-badge"); badge.setAttribute("x", x + w - 6); badge.setAttribute("y", y + 13);
      badge.setAttribute("text-anchor", "end");
      badge.setAttribute("fill", st.state === "end" || st.state === "take" ? "#07101e" : "#5eead4");
      badge.textContent = st.state === "end" ? "✕" : "✓";
      g.appendChild(badge);
      if (st.state === "end" && st.reason) {
        const bg = this.doc.createElementNS(SVGNS, "rect");
        bg.setAttribute("class", "rp-reason-bg"); bg.setAttribute("x", x + 4); bg.setAttribute("y", y + h - 15);
        bg.setAttribute("width", w - 8); bg.setAttribute("height", 12); bg.setAttribute("rx", 3); bg.setAttribute("fill", "rgba(255,255,255,.7)");
        g.appendChild(bg);
        const t = this.doc.createElementNS(SVGNS, "text");
        t.setAttribute("class", "rp-reason"); t.setAttribute("x", x + w / 2); t.setAttribute("y", y + h - 6); t.setAttribute("text-anchor", "middle");
        t.textContent = st.reason.length > Math.floor(w / 5.4) ? st.reason.slice(0, Math.floor(w / 5.4) - 1) + "…" : st.reason;
        g.appendChild(t);
      }
    }
    for (const [eid, text] of path.edges) {
      const p = this.edgeEls.get(eid);
      if (p) { p.classList.remove("rp-ghost"); p.classList.add("rp-taken"); }
      const pe = this.pillEls.get(eid);
      if (pe) {
        pe.g.classList.add("rp-taken");
        if (text) {
          pe.t.textContent = text;
          const w = Math.max(pe.w0, text.length * 4.9 + 10);
          const cx = pe.x0 + pe.w0 / 2;
          pe.r.setAttribute("width", w); pe.r.setAttribute("x", cx - w / 2);
        }
      }
    }
    this.path = path;
    this._placeCursor();
  }

  _currentNode() {
    const sel = this.selection;
    if (!sel || !sel.recs || !sel.recs.length) return null;
    const rec = sel.recs[Math.max(0, Math.min(sel.cursor || 0, sel.recs.length - 1))];
    return { rec, id: nodeOf(rec, this.data.node_map) };
  }

  _placeCursor() {
    const cur = this._currentNode();
    if (!cur) return;
    for (const g of this.nodeEls.values()) g.classList.remove("rp-cur");
    for (const c of this.strip.querySelectorAll(".fd-off-chip")) c.classList.remove("cur");
    const g = this.nodeEls.get(cur.id);
    if (g) {
      g.classList.add("rp-cur");
      this.offCard.hidden = true;
      this._renderCard(this.card, cur.rec, cur.id, g.dataset.nodeLabel);
      this._placeCard();
    } else {
      const chip = this.strip.querySelector(`[data-id="${cur.id}"]`);
      if (chip) chip.classList.add("cur");
      if (this.card) this.card.hidden = true;
      this._renderCard(this.offCard, cur.rec, cur.id, this.data.node_map.off_diagram[cur.id] || cur.id);
    }
  }

  // The card sits under the current node in the archify document, in page
  // coordinates; above it when the node is in the bottom of the drawing.
  _placeCard() {
    const cur = this._currentNode();
    const g = cur && this.nodeEls.get(cur.id);
    if (!g || !this.card) return;
    const win = this.doc.defaultView;
    const r = g.getBoundingClientRect();
    const sx = win.scrollX || this.doc.documentElement.scrollLeft, sy = win.scrollY || this.doc.documentElement.scrollTop;
    const cardH = this.card.offsetHeight || 260;
    const pageW = this.doc.documentElement.scrollWidth;
    const left = Math.max(4, Math.min(r.left + sx, pageW - 308));
    let top = r.bottom + sy + 6;
    const pageH = this.doc.documentElement.scrollHeight;
    if (top + cardH > pageH - 8 && r.top + sy - cardH - 6 > 0) top = r.top + sy - cardH - 6;
    this.card.style.left = `${left}px`;
    this.card.style.top = `${top}px`;
  }

  scrollToCurrent() {
    const cur = this._currentNode();
    if (!cur || !this.ready) return;
    const g = this.nodeEls.get(cur.id);
    if (!g) { this.strip.scrollIntoView && this.offCard.scrollIntoView({ block: "nearest" }); return; }
    // Centre the node horizontally, keep it in the upper part vertically so
    // the card under it is in view too. Jump, do not animate.
    const win = this.doc.defaultView;
    const r = g.getBoundingClientRect();
    const sx = win.scrollX || 0, sy = win.scrollY || 0;
    win.scrollTo(Math.max(0, r.left + sx + r.width / 2 - win.innerWidth / 2), Math.max(0, r.top + sy - win.innerHeight * 0.22));
    this._placeCard();
  }

  _renderCard(el, rec, nodeId, label) {
    const det = (this.data.details.nodes || {})[nodeId];
    const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
    const focusAttr = (obj) => ` data-focus='${esc(JSON.stringify(obj)).replace(/'/g, "&#39;")}'`;
    const fmtVal = (k, v) => {
      if (v == null) return '<span class="d">-</span>';
      if (typeof v === "number") {
        if (/(_ts|^ts|^lts|^t)$/.test(k) && v > 1e9) return `<a${focusAttr({ ts: v })}>${esc(this.cb.fmtTs ? this.cb.fmtTs(v) : v)}</a>`;
        if (/^(lid|level_id|target_lid|in_lid)$/.test(k)) return `<a${focusAttr({ lid: v })}>#${v}</a>`;
        if (/^(price|level|level_price|extreme|extreme_price|entry|stop|tp|target|near|far|ce|line|c1_stop|mid|range_high|range_low|in_price|min_tp|ssl|bsl|fill|stop_line|ext|ext_before|close|low|high|tp_line)$/.test(k))
          return `<a${focusAttr({ price: v })}>${esc(num(v))}</a>`;
        return esc(Number.isInteger(v) ? v : num(v));
      }
      if (typeof v === "string" && /^(D|O|S|L|W)\S+/.test(v) && /(_id|^rival|^dev)$/.test(k)) return `<a${focusAttr({ run: v })}>${esc(v)}</a>`;
      if (typeof v === "object") return `<span class="d">${esc(JSON.stringify(v))}</span>`;
      return esc(v);
    };
    const rows = [];
    const title = (label || nodeId || rec.k).toUpperCase();
    rows.push(`<div class="fd-card-t">${esc(title)}</div>`);
    rows.push(`<div class="fd-card-s">${esc(rec.k)} · ${esc(rec.tf || "")} · ${esc(rec.ph || "")} · <a${focusAttr({ run: rec.run })}>${esc(rec.run || "-")}</a></div>`);
    const cmp = rec.cmp || [];
    for (const c of cmp) {
      rows.push(`<div class="fd-row"><span class="k">${esc(c.l)}</span><span class="v">${fmtVal(c.l, c.lv)}</span></div>`);
      rows.push(`<div class="fd-row"><span class="k">${esc(c.op)}</span><span class="v">${fmtVal(c.r, c.rv)}</span><span class="f">= ${esc(c.r)}</span></div>`);
      const diff = typeof c.lv === "number" && typeof c.rv === "number" ? num(c.lv - c.rv) : "";
      rows.push(`<div class="fd-row verdict ${c.ok ? "ok" : "no"}"><span class="k">verdict</span><span class="v">${c.ok ? "✓ yes" : "✕ no"}</span><span class="f">${esc(diff)}</span></div>`);
    }
    if (rec.o != null) {
      const ended = (this.path && this.path.nodes.get(nodeId) || {}).state === "end";
      const take = nodeId === "take" || (rec.k === "book.closed" && rec.v && rec.v.result === "win");
      const lossy = rec.k === "rc.arm" || (rec.k === "book.closed" && rec.o === "stop");
      const cls = take ? "take" : ended ? "end" : lossy ? "loss" : "ok";
      rows.push(`<div class="fd-row outcome ${cls}"><span class="k">outcome</span><span class="v">${esc(rec.o)}</span><span class="f">${esc(ended ? reasonOf(rec, this.data.node_map) : "")}</span></div>`);
    }
    const v = rec.v || {};
    const keys = Object.keys(v);
    if (keys.length) {
      rows.push('<div class="fd-rule"></div>');
      for (const k of keys) {
        const val = v[k];
        if (val && typeof val === "object" && !Array.isArray(val)) {
          for (const [k2, v2] of Object.entries(val)) rows.push(`<div class="fd-row kv"><span class="k">${esc(k)}.${esc(k2)}</span><span class="v">${fmtVal(k2, v2)}</span></div>`);
        } else rows.push(`<div class="fd-row kv"><span class="k">${esc(k)}</span><span class="v">${fmtVal(k, val)}</span></div>`);
      }
    }
    if (det && det.knobs && det.knobs.length) rows.push(`<div class="fd-knobs">${det.knobs.slice(0, 3).map(esc).join(" · ")}</div>`);
    el.innerHTML = rows.join("");
    el.hidden = false;
  }
}

if (typeof module === "object" && module.exports) module.exports = { FlowDiagram, nodeOf, bfsPath, computeRunPath, edgeIndex, pillValue, reasonOf };
