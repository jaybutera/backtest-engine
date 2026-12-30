// The run every backtest page is about, and the list to pick it from.
//
// Overview (/durability), Equity and Trades are three views of one run, named
// by ?run=<id> ("current" = the one the viz ran last). A page opened without it
// shows the newest. ?project= names the project whose runs are listed and
// followed ("all" = every one); without it that is "established", the runs of
// what is on master. Loaded in <head>; a page calls
//   VizRuns.use(on)      backtest mode on or off: shows the list, retargets the tabs
//   await VizRuns.pick() the run to load
//   VizRuns.live         whether this viz has live accounts at all; without them
//                        no page offers the Live side
const VizRuns = (() => {
  const live = /*__HAS_LIVE__*/true;
  document.documentElement.classList.toggle("no-live", !live);
  const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
  const qs = new URLSearchParams(location.search);
  const page = {"/durability": "overview", "/equity": "equity"}[location.pathname] || "trades";
  const PATHS = {overview: "/durability", equity: "/equity", trades: "/"};
  // ?bt= names the viz's own run; ?id= is what /durability links used to carry.
  let id = qs.get("run") || (page === "overview" && qs.get("id")) || (qs.get("bt") ? "current" : "");
  let following = !id;  // opened without a run: the newest
  const project = qs.get("project") || "established";
  let on = false, data = null, loading = null, onChange = null, drawn = "", stamp = "";
  // Trades has its own list, so the runs start folded there and open over it;
  // elsewhere the choice is remembered.
  let folded = page === "trades" || localStorage.getItem("viz.runs.folded") === "1";
  // The strategy filter belongs to the project it was set in.
  const filterKey = "viz.runs.strategy." + project;
  let strategy = sessionStorage.getItem(filterKey) || "";

  const name = (r) => (r.preset || "backtest").replace(/\.toml$/, "").replace(/^([^/]+)\/\1(?=$|_)/, "$1");
  const sgn = (x, d) => (x >= 0 ? "+" : "") + x.toFixed(d);
  const range = (r) => `${(r.from || "start").slice(0, 7)} → ${(r.to || "end").slice(0, 7)}`;
  const strategyOf = (r) => r.strategy || (r.preset || "").split("/")[0];
  const mine = (r) => !strategy || strategyOf(r) === strategy;
  const listUrl = (p, run) => "/api/runs?" + new URLSearchParams({...(p === "all" ? {} : {project: p}), ...(run ? {run} : {})});
  // The newest run of the list; the viz's own unsaved one only when there is no other.
  const newestOf = (runs) => runs.find((r) => r.id !== "current") || runs[0];
  function href(p, run, proj = project) {
    const q = new URLSearchParams();
    if (p !== "overview" && qs.get("trader")) q.set("trader", qs.get("trader"));
    if (run) q.set("run", run);
    if (proj !== "established") q.set("project", proj);
    return PATHS[p] + (q.toString() ? "?" + q : "");
  }

  async function load() {
    if (!loading) loading = fetch(listUrl(project, id)).then((r) => r.ok ? r.json() : null).catch(() => null)
      .then((d) => { if (d) data = d; }).finally(() => { loading = null; });
    await loading;
    const newest = data && newestOf(data.runs.filter(mine));
    if (following && newest && (!id || onChange)) id = newest.id;
    const now = id + "|" + ((data && data.runs.find((r) => r.id === id)) || {}).last_run;
    if (now !== stamp) { stamp = now; if (onChange) onChange(); }
    draw();
  }

  function tabs() {
    document.querySelectorAll(".topbar .pages a[data-page]").forEach((a) => {
      const p = a.dataset.page;
      if (!a.dataset.live) a.dataset.live = a.getAttribute("href");
      a.hidden = p === "overview" && !on;
      a.setAttribute("href", on ? href(p, id || "current") : a.dataset.live);
    });
  }

  function draw() {
    tabs();
    const rail = document.getElementById("runs"), bar = document.getElementById("runbar");
    if (!rail) return;
    rail.hidden = bar.hidden = !on;
    document.body.classList.toggle("runs-on", on);
    document.body.classList.toggle("run-saved", on && !!id && id !== "current");
    if (!on || !data) return;
    const run = data.runs.find((r) => r.id === id) || (data.picked && data.picked.id === id ? data.picked : null);
    const html = JSON.stringify([data, id, strategy]);
    if (html === drawn) return;
    drawn = html;
    bar.innerHTML = run
      ? `<b>${run.star ? "★ " : ""}${esc(name(run))}</b><span>${esc(run.from || "start")} → ${esc(run.to || "end")}</span>`
        + `<span>${esc((run.fill || "").replace(/\.toml$/, ""))}</span><span>${id === "current" ? "run in the viz" : esc(id)}</span><i title="${esc(run.note)}">${esc(run.note)}</i>`
      : `<span>${id ? `run ${esc(id)} is not in the store` : "no runs yet"}</span>`;
    const all = [...new Set([...data.runs, ...data.jobs].map(strategyOf).concat(strategy).filter(Boolean))].sort();
    const busy = (p) => p.running + p.queued ? ` · ${p.running + p.queued} in the queue` : "";
    const projects = data.projects.filter((p) => p.name !== "established" && (p.name === project || !p.closed && (p.jobs || p.name !== "unsaved-edits")));
    if (!["established", "all"].includes(project) && !projects.some((p) => p.name === project)) projects.unshift({name: project, running: 0, queued: 0});
    const option = (value, label, title = "") => `<option value="${esc(value)}" title="${esc(title)}"${value === project ? " selected" : ""}>${esc(label)}</option>`;
    const jobs = data.jobs.filter(mine).map((j) =>
      `<a class="item job ${j.state}" ${j.state === "queued" || !j.id ? "" : `href="/api/runs/job/${j.id}" target="_blank"`} title="${esc([j.id && `job ${j.id}`, project === "all" && j.project, j.branch, ...j.args, j.note].filter(Boolean).join("  "))}">`
      + `<span class="r1"><em>${esc(name(j))}</em><s>${j.state === "running" ? `running ${j.seconds}s` : j.state}</s></span></a>`);
    const runs = data.runs.filter(mine).slice(0, 300).map((r) =>
      `<a class="item${r.id === id ? " on" : ""}" href="${esc(href(page, r.id))}" title="${esc([r.id === "current" ? "run in the viz" : r.id, project === "all" && r.project, r.branch, r.note].filter(Boolean).join("  "))}">`
      + `<span class="r1"><em>${r.star ? "★ " : ""}${esc(name(r))}</em>`
      + (r.expectancy == null ? "<s></s>" : `<s class="${r.expectancy > 0 ? "pos" : "neg"}">${sgn(r.expectancy, 3)}R</s>`) + "</span>"
      + `<span class="r2"><span>${range(r)}</span><span>${r.id === "current" ? "viz · " : ""}${(r.last_run || "").slice(5, 16).replace("T", " ")}</span></span></a>`);
    const top = rail.querySelector(".list") ? rail.querySelector(".list").scrollTop : +(sessionStorage.getItem("viz.runs.scroll") || 0);
    if (document.activeElement && ["runs-strategy", "runs-project"].includes(document.activeElement.id)) { drawn = ""; return; }
    rail.innerHTML = `<button type="button" class="strip" title="Show the runs" aria-label="Show the runs"><b>› Runs</b>${data.jobs.filter((j) => j.state !== "failed").length ? `<span>${data.jobs.filter((j) => j.state !== "failed").length} in the queue</span>` : ""}</button>`
      + `<div class="full"><div class="bar"><select id="runs-project" aria-label="Project">${option("established", "established")}${projects.map((p) => option(p.name, p.name + busy(p), p.note)).join("")}${option("all", "All projects")}</select></div>`
      + `<div class="bar"><select id="runs-strategy" aria-label="Strategy"><option value="">All strategies</option>${all.map((s) => `<option${s === strategy ? " selected" : ""}>${esc(s)}</option>`).join("")}</select>`
      + `<a class="new" href="${esc(href("trades", id || "current"))}" title="Set up a run">+ New</a><button type="button" class="fold" title="Collapse the runs" aria-label="Collapse the runs">‹</button></div>`
      + (data.jobs_error ? `<div class="down">${esc(data.jobs_error)}</div>` : "")
      + `<div class="list">${jobs.join("")}${runs.join("") || '<div class="none">No runs</div>'}</div></div>`;
    rail.querySelector(".list").scrollTop = top;
  }

  // Another project is another page load, on its newest run. Overview opens
  // without one, so it follows; so does a project with no result yet.
  async function go(next) {
    const d = page === "overview" ? null : await fetch(listUrl(next)).then((r) => r.ok ? r.json() : null).catch(() => null);
    const first = d && newestOf(d.runs);
    sessionStorage.removeItem("viz.runs.scroll");
    location.href = href(first ? page : "overview", first ? first.id : "", next);
  }

  // The list and the run's name go in when the page's markup exists.
  document.addEventListener("DOMContentLoaded", () => {
    const host = document.querySelector("[data-runs-host]"), bar = document.createElement("div"), rail = document.createElement("aside");
    bar.id = "runbar"; rail.id = "runs"; bar.hidden = rail.hidden = true;
    rail.setAttribute("aria-label", "Runs");
    if (page === "trades") rail.classList.add("over");
    const fold = (v) => {
      folded = v;
      rail.classList.toggle("folded", v);
      if (page !== "trades") localStorage.setItem("viz.runs.folded", v ? "1" : "");
      window.dispatchEvent(new Event("resize"));  // the charts take the new width
    };
    rail.classList.toggle("folded", folded);
    document.querySelector(".topbar").after(bar);
    host.prepend(rail);
    document.body.classList.toggle("run-form", sessionStorage.getItem("viz.form") === "1");
    rail.addEventListener("change", (e) => {
      if (e.target.id === "runs-project") return go(e.target.value);
      strategy = e.target.value;
      sessionStorage.setItem(filterKey, strategy);
      e.target.blur(); draw();
      if (following && onChange) load();
    });
    rail.addEventListener("click", (e) => {
      if (e.target.closest(".new")) {
        // The setup form lives on Trades; here it opens or closes, elsewhere the link goes there.
        const open = page !== "trades" || !document.body.classList.contains("run-form");
        sessionStorage.setItem("viz.form", open ? "1" : "");
        document.body.classList.toggle("run-form", open);
        if (page === "trades") { e.preventDefault(); fold(true); }
        return;
      }
      if (e.target.closest(".strip")) return fold(false);
      if (e.target.closest(".fold")) return fold(true);
      const list = rail.querySelector(".list");
      if (e.target.closest("a.item") && list) sessionStorage.setItem("viz.runs.scroll", list.scrollTop);
    });
    document.addEventListener("click", (e) => { if (page === "trades" && !folded && !rail.contains(e.target) && e.target.isConnected) fold(true); });
    draw();
  });
  setInterval(() => { if (on && !document.hidden) load(); }, 4000);
  document.addEventListener("visibilitychange", () => { if (on && !document.hidden) load(); });

  return {
    live,
    get id() { return id; },
    get saved() { return on && !!id && id !== "current"; },
    get stamp() { return stamp; },  // changes when the picked run is redone
    named: !!id,
    project,
    get projectParam() { return project === "established" ? "" : project; },  // for a page's own links
    use(v) { on = v; draw(); if (on) load(); },
    async pick() { if (!id) await load(); if (!id) id = "current"; draw(); return id; },
    // The viz has just run something: that is the run on screen now.
    select(next) { id = next; following = false; drawn = ""; load(); },
    // Follow the newest run while the page stays open (Overview).
    follow(fn) { onChange = fn; },
    get following() { return following; },
  };
})();
