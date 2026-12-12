//! Strategies written in [Rhai](https://rhai.rs): the whole strategy, not a
//! verdict, lives in a script.
//!
//! # What a script can do
//!
//! A script implements the same three things a native [`Strategy`] does,
//! with the same information: it sees every completed candle of its asset
//! on every configured timeframe, keeps whatever state it likes between
//! bars, emits opportunities, decides their geometry, and manages the book
//! after each bar. The engine supplies data access (candle history per
//! timeframe, other assets' series, the clock), generic helpers (ATR,
//! extremes, fees, time zones, TOML), the order API (limit entries via
//! opportunities, market entries, stop and target changes, closes,
//! cancels), and, for scripts that want it, the native scanner services of
//! [`crate::liquidity`]. Everything that decides what to trade is the
//! script's.
//!
//! # Script shape: per bar
//!
//! ```rhai
//! fn init(cfg) {            // optional: build the state map. cfg carries
//!     #{ bars: 0 }          // asset, params, engine, timeframes, history.
//! }
//! fn on_candle(c) {          // `this` is the state map; returns an array
//!     this.bars += 1;        // of opportunities (often empty).
//!     let h = hist(c.tf);    // candle history for this timeframe, newest
//!     if h.len < 20 { return []; }   // first: h.close(0) is `c.close`.
//!     []
//! }
//! fn admit(o, ctx) {         // optional: geometry or a skip reason.
//!     take(o.entry, o.stop, o.entry + ctx.rr_target * (o.entry - o.stop))
//! }
//! fn on_bar_close(c, book) { // optional: manage the book after the bar.
//!     for t in book.closed() { if t.stop_exit { /* … */ } }
//! }
//! ```
//!
//! # Script shape: on events, with the native scanner
//!
//! A script that would otherwise rescan its own levels and gaps on every
//! bar puts a [`Scanner`] in its state under `scan` and replaces
//! `on_candle` with event hooks. The engine then steps the scanner on every
//! candle itself and calls the script only when there is something to
//! decide:
//!
//! ```rhai
//! fn init(cfg) {
//!     #{ scan: scanner(#{ primitives: #{ … }, significance: #{ … }, levels: #{ … },
//!                        sweep: #{ … }, fvg: #{ … }, sessions: #{ … }, draw: #{ … } }),
//!        watching: [] }
//! }
//! fn on_bar(c, atr, sweeps, breaks) {   // bars with a sweep or a structure
//!     for sw in sweeps { … }             // break, plus bars the script asked
//!     let f = this.scan.fvg_first(c.tf, "bull", false, since, 0.0, -inf(), inf(), px, atr * 0.5);
//!     this.scan.wake(c.tf, this.watching.len() > 0);   // keep being called
//!     [ #{ entry: …, stop: … } ]          // candidates for emit()
//! }
//! fn emit(c, atr, cand) {               // after the draw map rebuild:
//!     let o = opp("sweep_fvg", c.tf, "bull", c.ts);   // score and emit, or ()
//!     o.entry = cand.entry; o
//! }
//! fn on_day(c, prev) { … }              // optional: each completed UTC day
//! ```
//!
//! The order within one candle is: scanner step (history, ATR, day
//! tracker and sessions on base bars, swings / gaps / breaks, levels, equal levels, gap
//! lifecycle, sweeps) → `on_day` → `on_bar` → draw map rebuild when due →
//! `emit` per candidate → registry maintenance (retest refresh, decay,
//! pruning). `on_bar` runs when the bar carries a sweep or a break, or the
//! script has `wake`d that timeframe (`"*"` for all). With a scanner,
//! `on_bar_close` runs only on bars that closed a trade, or on every bar
//! while `wake_book(true)` stands. A candidate that is already an `opp(…)`
//! value is emitted as is, so a script without `emit` returns opportunities
//! from `on_bar` directly.
//!
//! Scanner queries: `significance(src, tf, touch)`, `add_level(price, side,
//! src, tf, ts, touch, atr)`, `level(id)`, `is_live(id, tf)`,
//! `levels_beyond(side, price, min_sig[, tf])`, `nearest_above(price[, tf])` /
//! `nearest_below(price[, tf])`, `find_target(dir, entry, stop, min_rr,
//! min_sig[, tf])`, `fvg(id)`, `fvg_status(id)`, `fvgs_since(tf, dir,
//! inverted, since_ts)`, `fvg_first(tf, dir, inverted, since_ts, min_gap,
//! zone_lo, zone_hi, clear_from, min_clear)`, `draw_map()`, `draw_bias()`,
//! `day()`, `day_high()` / `day_low()`, `last_atr()`, `candle_count()`,
//! `stats()`.
//!
//! Levels live in one list per candle timeframe plus a session list (see
//! [`Scanner`] for the rules). A level query reads one timeframe's view: that
//! timeframe's list, every longer timeframe's, and the session list, minus
//! the levels that timeframe has already swept. The optional trailing `tf`
//! names the view; without it the query reads the base timeframe's view,
//! which holds every list. `add_level` puts the level in `tf`'s list (the
//! session list for a session source), born at the close of the bar being
//! processed, and returns the id to hold, which is a longer-timeframe level's
//! when that level already covers the price. Level ids are unique across
//! lists. `level(id)` carries `list`, `born`, `status` (`active`, `spent`,
//! `expired`, `absorbed`) and `swept_on` (the timeframes that have swept it)
//! beside the level's own fields. A sweep map carries `tf`, the timeframe of
//! the bars that swept, and `level_tf` / `level_list`: a level is swept at
//! most once per timeframe that reads it, and each of those is its own sweep.
//! Setting `BACKTEST_RHAI_STATS=1` prints per-hook call counts and time per
//! asset at the end of a run.
//!
//! The state map is bound to `this` in every hook, so a script mutates it
//! in place (`this.levels.push(x)`) rather than passing it around; Rhai
//! passes function arguments by value, so a helper that needs to mutate a
//! sub-object is written as a method and called on it
//! (`this.registry.add(lvl)` with `fn add(lvl) { this.levels.push(lvl) }`).
//!
//! # Warmup invariance: rebuilding the scanner from scratch
//!
//! A backtest's start date is an arbitrary choice, and for a strategy that
//! accumulates detector state it is load-bearing: two runs that differ only in
//! when they started take different trades, forever, and no single run is
//! citable. Age horizons do not fix this. They bound how OLD a surviving
//! level or gap may be; they do not make the surviving SET a function of
//! recent data. A level born 80 days ago that accumulated touches and absorbed
//! cluster neighbours sits inside a 90-day age bound and is still
//! unreconstructible by a run that started 30 days ago.
//!
//! `rebuild_from_scratch_days` under `[strategy]` closes that gap. The engine
//! keeps a trailing tape of the raw candles it fed the script, and every
//! `rebuild_interval_hours` it discards the native scanner's derived state and
//! re-derives it by replaying that tape into a fresh [`Scanner`]
//! ([`Scanner::rebuild_from`]). From the first rebuild on, the state is a pure
//! function of (trailing window, config), so two runs warmed past
//! `days + interval` hold identical state and take identical trades.
//!
//! Both knobs default to off, and a knob-off run replays byte-identically.
//!
//! The cadence runs on wall-clock buckets and on base bars only. Wall-clock so
//! the rebuild's own phase is warmup-invariant — a cadence counted in bars
//! would leave two runs a half-interval out of step. Base bars only because an
//! HTF composite carries its PERIOD-START timestamp, so the bar stream is not
//! monotonic across timeframes and bucketing on every candle fires several
//! rebuilds on one boundary, from several different tapes.
//!
//! A script that holds native ids across bars should define `on_rebuild(ts)`.
//! Native ids are positional — a gap's id is its index in the store — so a
//! rebuilt scanner renumbers them and a carried id silently points at a
//! different gap. `wake` / `wake_book` are carried across the swap by the
//! engine, so no timeframe is parked by a rebuild.
//!
//! Set `BACKTEST_REBUILD_TRACE=1` to print each rebuild with its tape size.
//!
//! # Script shape: at window boundaries
//!
//! A strategy that decides once per bar of its own timeframe puts one or
//! more `window(secs, anchor, keep)` aggregators in its state and defines
//! `on_bar_close` alone. The engine steps every window natively on each
//! base candle and calls the script only on candles that rolled a window,
//! closed a trade, or while a window's `wake(true)` stands:
//!
//! ```rhai
//! fn init(cfg) { #{ w: window(1800, 0, 2), in_pos: false } }
//! fn on_bar_close(c, book) {
//!     for t in book.closed() { this.in_pos = false; }
//!     if !this.w.rolled { return; }          // c is the first candle of a window
//!     let b = this.w.closed;                 // the bar it closed, or ()
//!     …                                      // decide on closed bars only, then
//!     book.market_entry(#{ id: "x" + this.w.start, signal_type: "s", direction: "bull",
//!                          stop: sl, tp: tp, at: "open" });   // fill at c.open
//! }
//! ```
//!
//! `market_entry` with `at: "open"` is a market-on-open fill, raced against
//! the same bar; the default `at: "close"` fills at the close and is raced
//! from the next bar.
//!
//! # Selecting a script
//!
//! A strategy file names the factory and the script:
//!
//! ```toml
//! factory = "rhai"
//! engine = "my_strategy_config.toml"   # optional, handed to the script
//! [strategy]
//! script = "my_strategy.rhai"           # relative to the strategy file
//! script_history = 500                  # bars of history kept per timeframe
//! [script]                              # free-form, reaches init(cfg) as
//! lookback = 20                         # cfg.script, unvalidated
//! ```
//!
//! Higher timeframes come from `--timeframe` on the command line (the
//! script sees each as it closes, on the same `on_candle` stream, with
//! `c.tf` telling them apart).
//!
//! # Honesty
//!
//! Cross-asset reads go through [`MarketData`], whose windows are clamped
//! to the bar being processed, so a script cannot read the future of a
//! sibling series. Its own history is a ring of completed bars. Management
//! actions take effect on the next bar, as for native strategies.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use chrono::{Datelike, NaiveDateTime, TimeZone, Timelike};
use rhai::{Array, CallFnOptions, Dynamic, Engine, EvalAltResult, ImmutableString, Map, Scope, AST};

use crate::fees::{self, EntryFeeSide};
use crate::knob;
use crate::liquidity::{self, BarEvents, Scanner, ScannerCfg, Side};
use crate::models::{
    asset_name, sig_type_id, sig_type_name, tf_id, tf_name, Candle, Direction, Opportunity,
    PaperTrade,
};
use crate::params::{Knob, Value};
use crate::strategy::{
    AdmitContext, Book, BuildContext, Decision, SharedSeries, SkipReason, Strategy,
    StrategyFactory, TakeParams,
};
use crate::trace::{Phase, TraceHandle, TraceSink};
use serde_json::{json, Value as JsonValue};

/// The knobs the Rhai factory adds to `[strategy]`.
pub static RHAI_KNOBS: &[Knob] = &[
    knob!(
        "script",
        Str,
        Value::Str(String::new()),
        "Path of the Rhai strategy script, relative to the strategy file's directory (or the working directory)."
    ),
    knob!(
        "script_history",
        U32,
        Value::U32(500),
        "Completed bars of history kept per timeframe for the script's `hist()` calls."
    ),
    knob!(
        "rebuild_from_scratch_days",
        F64,
        Value::F64(0.0),
        "Trailing window of raw candles, in days, that a periodic rebuild replays into a fresh native scanner. Makes detector state a pure function of (trailing window, config), so two warmup depths converge. 0 = off."
    ),
    knob!(
        "rebuild_interval_hours",
        F64,
        Value::F64(168.0),
        "Cadence of the rebuild, in hours, on wall-clock buckets so its phase is warmup-invariant. Ignored when `rebuild_from_scratch_days` is 0."
    ),
];

/// Builds [`RhaiStrategy`] from a preset. Registered under the name `"rhai"`.
pub struct RhaiFactory;

impl StrategyFactory for RhaiFactory {
    fn name(&self) -> &str {
        "rhai"
    }

    fn knobs(&self) -> &'static [Knob] {
        RHAI_KNOBS
    }

    fn build(&self, ctx: &BuildContext<'_>) -> Box<dyn Strategy> {
        let script = ctx.params.get_str("script");
        if script.is_empty() {
            eprintln!("error: factory \"rhai\" needs `script = \"...\"` under [strategy]");
            std::process::exit(1);
        }
        let path = resolve_relative(&script, ctx.strategy_file);
        let engine_path = ctx
            .engine
            .map(|e| resolve_relative(e, ctx.strategy_file));
        match RhaiStrategy::new_full(
            &path,
            ctx.asset,
            ctx.params,
            engine_path.as_deref(),
            ctx.timeframes,
            ctx.params.get_u32("script_history") as usize,
            ctx.market.series.clone(),
            ctx.script,
            ctx.trace.clone(),
            ctx.account.clone(),
        ) {
            Ok(s) => Box::new(s),
            Err(e) => {
                eprintln!("error: rhai script {}: {e}", path.display());
                std::process::exit(1);
            }
        }
    }
}

/// Resolve `p` against the strategy file's directory when it is relative
/// and exists there; otherwise as given (relative to the working directory).
fn resolve_relative(p: &str, strategy_file: Option<&Path>) -> PathBuf {
    let raw = PathBuf::from(p);
    if raw.is_absolute() {
        return raw;
    }
    if let Some(dir) = strategy_file.and_then(|f| f.parent()) {
        let cand = dir.join(&raw);
        if cand.exists() {
            return cand;
        }
    }
    raw
}

// ─── Timeframe names without the global intern lock ─────────────────────────
// `tf_id` / `tf_name` take a process-wide mutex that every asset thread
// contends for; scripts read `c.tf` and pass timeframe names on every bar,
// so each thread keeps its own copy of the (tiny, append-only) table.

thread_local! {
    static TF_NAMES: RefCell<Vec<Option<ImmutableString>>> = const { RefCell::new(Vec::new()) };
    static TF_IDS: RefCell<HashMap<ImmutableString, u16>> = RefCell::new(HashMap::new());
}

fn tf_str(id: u16) -> ImmutableString {
    TF_NAMES.with(|t| {
        let mut t = t.borrow_mut();
        let i = id as usize;
        if i >= t.len() {
            t.resize(i + 1, None);
        }
        if let Some(s) = &t[i] {
            return s.clone();
        }
        let s: ImmutableString = tf_name(id).to_string().into();
        t[i] = Some(s.clone());
        s
    })
}

fn tf_of(name: &str) -> u16 {
    TF_IDS.with(|t| {
        let mut t = t.borrow_mut();
        if let Some(&id) = t.get(name) {
            return id;
        }
        let id = tf_id(name);
        t.insert(name.into(), id);
        id
    })
}

// ─── Data types handed to scripts ───────────────────────────────────────────

/// A ring of completed candles for one timeframe, newest last. Scripts index
/// it from the newest bar: `close(0)` is the current bar, `close(1)` the one
/// before.
#[derive(Clone)]
pub struct Series(Rc<RefCell<VecDeque<Candle>>>);

impl Series {
    fn new(cap: usize) -> Self {
        Series(Rc::new(RefCell::new(VecDeque::with_capacity(cap + 1))))
    }
    fn from_slice(c: &[Candle]) -> Self {
        Series(Rc::new(RefCell::new(c.iter().cloned().collect())))
    }
    fn push(&self, c: &Candle, cap: usize) {
        let mut b = self.0.borrow_mut();
        b.push_back(c.clone());
        while b.len() > cap {
            b.pop_front();
        }
    }
    fn len(&self) -> i64 {
        self.0.borrow().len() as i64
    }
    fn get(&self, i: i64) -> Option<Candle> {
        let b = self.0.borrow();
        if i < 0 || i as usize >= b.len() {
            return None;
        }
        Some(b[b.len() - 1 - i as usize].clone())
    }
    fn field(&self, i: i64, f: fn(&Candle) -> f64) -> Result<f64, Box<EvalAltResult>> {
        let b = self.0.borrow();
        if i < 0 || i as usize >= b.len() {
            return Err(format!("series index {i} out of range (len {})", b.len()).into());
        }
        Ok(f(&b[b.len() - 1 - i as usize]))
    }
    /// Plain ATR over the last `period` bars with the previous bar's close in
    /// the true range, `period` capped at `len - 1`; 0 with under two bars.
    fn atr(&self, period: i64) -> f64 {
        let b = self.0.borrow();
        let n = (period.max(0) as usize).min(b.len().saturating_sub(1));
        if n < 1 {
            return 0.0;
        }
        let start = b.len() - n;
        let mut sum = 0.0;
        for i in start..b.len() {
            let h = b[i].high;
            let l = b[i].low;
            let pc = b[i - 1].close;
            let tr = (h - l).max((h - pc).abs()).max((l - pc).abs());
            sum += tr;
        }
        sum / n as f64
    }
    /// Highest high over the last `n` bars (including the current one).
    fn highest(&self, n: i64) -> f64 {
        let b = self.0.borrow();
        let n = (n.max(0) as usize).min(b.len());
        b.iter()
            .rev()
            .take(n)
            .map(|c| c.high)
            .fold(f64::NEG_INFINITY, f64::max)
    }
    fn lowest(&self, n: i64) -> f64 {
        let b = self.0.borrow();
        let n = (n.max(0) as usize).min(b.len());
        b.iter()
            .rev()
            .take(n)
            .map(|c| c.low)
            .fold(f64::INFINITY, f64::min)
    }
    /// Highest high over bars `from..=to` counted from the newest (0).
    fn highest_range(&self, from: i64, to: i64) -> f64 {
        let b = self.0.borrow();
        let mut m = f64::NEG_INFINITY;
        for i in from.max(0)..=to {
            if (i as usize) < b.len() {
                m = m.max(b[b.len() - 1 - i as usize].high);
            }
        }
        m
    }
    fn lowest_range(&self, from: i64, to: i64) -> f64 {
        let b = self.0.borrow();
        let mut m = f64::INFINITY;
        for i in from.max(0)..=to {
            if (i as usize) < b.len() {
                m = m.min(b[b.len() - 1 - i as usize].low);
            }
        }
        m
    }
    fn sma_close(&self, n: i64) -> f64 {
        let b = self.0.borrow();
        let n = (n.max(0) as usize).min(b.len());
        if n == 0 {
            return 0.0;
        }
        b.iter().rev().take(n).map(|c| c.close).sum::<f64>() / n as f64
    }
}

/// Another asset's series (or this asset's), read through windows that
/// never extend past the bar currently being processed. The series may be
/// growing (a streaming driver appends bars); the clamp to `now` makes a
/// growing series and a preloaded one indistinguishable to a script.
#[derive(Clone)]
pub struct MarketSeries {
    candles: SharedSeries,
    now: Rc<Cell<i64>>,
}

impl MarketSeries {
    /// Run `f` over the candles with timestamps in `(lo, hi]`, `hi` clamped
    /// to the current bar. The read lock is held only for the call.
    fn with_slice<T>(&self, lo: i64, hi: i64, f: impl FnOnce(&[Candle]) -> T) -> T {
        let hi = hi.min(self.now.get());
        let g = self.candles.read();
        let start = g.partition_point(|c| c.timestamp.and_utc().timestamp() <= lo);
        let end = g.partition_point(|c| c.timestamp.and_utc().timestamp() <= hi);
        if start >= end {
            f(&[])
        } else {
            f(&g[start..end])
        }
    }
    fn count(&self, lo: i64, hi: i64) -> i64 {
        self.with_slice(lo, hi, |s| s.len() as i64)
    }
    fn lowest_low(&self, lo: i64, hi: i64) -> Dynamic {
        self.with_slice(lo, hi, |s| {
            if s.is_empty() {
                return Dynamic::UNIT;
            }
            Dynamic::from_float(s.iter().map(|c| c.low).fold(f64::INFINITY, f64::min))
        })
    }
    fn highest_high(&self, lo: i64, hi: i64) -> Dynamic {
        self.with_slice(lo, hi, |s| {
            if s.is_empty() {
                return Dynamic::UNIT;
            }
            Dynamic::from_float(
                s.iter()
                    .map(|c| c.high)
                    .fold(f64::NEG_INFINITY, f64::max),
            )
        })
    }
    fn window(&self, lo: i64, hi: i64) -> Series {
        self.with_slice(lo, hi, Series::from_slice)
    }
}

/// A wall-clock reading of a timestamp in some zone.
#[derive(Clone)]
pub struct Dt(NaiveDateTime);

fn secs_to_ndt(ts: i64) -> NaiveDateTime {
    chrono::DateTime::from_timestamp(ts, 0)
        .map(|d| d.naive_utc())
        .unwrap_or(NaiveDateTime::MIN)
}

fn ndt_secs(t: NaiveDateTime) -> i64 {
    t.and_utc().timestamp()
}

/// An opportunity under construction in a script: the engine's
/// [`Opportunity`] plus a free-form `meta` map the script's own `admit`
/// reads back.
#[derive(Clone)]
pub struct ScriptOpp {
    pub inner: Opportunity,
    pub meta: Map,
}

fn dir_from_str(s: &str) -> Result<Direction, Box<EvalAltResult>> {
    match s {
        "bull" | "long" | "buy" => Ok(Direction::Bull),
        "bear" | "short" | "sell" => Ok(Direction::Bear),
        other => Err(format!("direction must be \"bull\" or \"bear\", got {other:?}").into()),
    }
}

fn dir_str(d: Direction) -> ImmutableString {
    match d {
        Direction::Bull => "bull".into(),
        Direction::Bear => "bear".into(),
    }
}

fn opt_f64(v: Option<f64>) -> Dynamic {
    match v {
        Some(x) => Dynamic::from_float(x),
        None => Dynamic::UNIT,
    }
}

/// The book during `on_bar_close`, valid only for the duration of the call.
#[derive(Clone)]
pub struct ScriptBook {
    ptr: Rc<Cell<*mut Book<'static>>>,
}

impl ScriptBook {
    fn with<R>(&self, f: impl FnOnce(&mut Book<'_>) -> R) -> Result<R, Box<EvalAltResult>> {
        let p = self.ptr.get();
        if p.is_null() {
            return Err("book used outside on_bar_close".into());
        }
        // SAFETY: the pointer is set for exactly the synchronous duration of
        // one on_bar_close call and nulled before the Book it points at is
        // dropped; the strategy runs on one thread.
        let book: &mut Book<'_> = unsafe { &mut *p };
        Ok(f(book))
    }
}

fn trade_map(t: &PaperTrade, stop_exit: Option<bool>) -> Map {
    let mut m = Map::new();
    m.insert("id".into(), t.opportunity_id.clone().into());
    m.insert("signal_type".into(), sig_type_name(t.signal_type).to_string().into());
    m.insert("asset".into(), asset_name(t.asset).to_string().into());
    m.insert("tf".into(), tf_name(t.timeframe).to_string().into());
    m.insert("direction".into(), dir_str(t.direction).into());
    m.insert("entry".into(), t.entry.into());
    m.insert("stop".into(), t.stop.into());
    m.insert("tp".into(), t.tp.into());
    m.insert("fill".into(), t.fill.into());
    m.insert("contracts".into(), (t.contracts as i64).into());
    m.insert("micro".into(), t.micro.into());
    m.insert("score".into(), t.score.into());
    m.insert("opened_at".into(), ndt_secs(t.opened_at).into());
    m.insert(
        "filled_at".into(),
        t.filled_at.map(|x| Dynamic::from(ndt_secs(x))).unwrap_or(Dynamic::UNIT),
    );
    m.insert(
        "closed_at".into(),
        t.closed_at.map(|x| Dynamic::from(ndt_secs(x))).unwrap_or(Dynamic::UNIT),
    );
    m.insert("result".into(), t.result.as_str().into());
    m.insert("r_pnl".into(), t.r_pnl.into());
    m.insert("fee_r".into(), t.fee_r.into());
    if let Some(se) = stop_exit {
        m.insert("stop_exit".into(), se.into());
    }
    m
}

fn map_get_f64(m: &Map, k: &str) -> Result<f64, Box<EvalAltResult>> {
    let v = m
        .get(k)
        .ok_or_else(|| Box::<EvalAltResult>::from(format!("missing field {k:?}")))?;
    if let Some(f) = v.clone().try_cast::<f64>() {
        return Ok(f);
    }
    if let Some(i) = v.clone().try_cast::<i64>() {
        return Ok(i as f64);
    }
    Err(format!("field {k:?} must be a number").into())
}

/// The optional size keys of a take or a market entry: `contracts` (a whole
/// number) and `micro` (a bool). Absent keys fall to the account's rule.
fn map_get_size(m: &Map) -> Result<crate::account::OrderSize, Box<EvalAltResult>> {
    let contracts = match m.get("contracts") {
        None => None,
        Some(v) if v.is_unit() => None,
        Some(v) => match v.clone().try_cast::<i64>() {
            Some(n) if n >= 0 => Some(n as u32),
            _ => return Err("`contracts` must be a whole number, 0 or more".into()),
        },
    };
    let micro = match m.get("micro") {
        None => None,
        Some(v) if v.is_unit() => None,
        Some(v) => match v.clone().try_cast::<bool>() {
            Some(b) => Some(b),
            None => return Err("`micro` must be true or false".into()),
        },
    };
    Ok(crate::account::OrderSize { contracts, micro })
}

fn map_get_str(m: &Map, k: &str) -> Result<String, Box<EvalAltResult>> {
    m.get(k)
        .and_then(|v| v.clone().into_immutable_string().ok())
        .map(|s| s.to_string())
        .ok_or_else(|| format!("missing string field {k:?}").into())
}

/// Convert a TOML document into nested Rhai maps/arrays.
fn toml_to_dynamic(v: &toml::Value) -> Dynamic {
    match v {
        toml::Value::String(s) => s.clone().into(),
        toml::Value::Integer(i) => (*i).into(),
        toml::Value::Float(f) => (*f).into(),
        toml::Value::Boolean(b) => (*b).into(),
        toml::Value::Datetime(d) => d.to_string().into(),
        toml::Value::Array(a) => Dynamic::from_array(a.iter().map(toml_to_dynamic).collect()),
        toml::Value::Table(t) => {
            let mut m = Map::new();
            for (k, v) in t {
                m.insert(k.as_str().into(), toml_to_dynamic(v));
            }
            Dynamic::from_map(m)
        }
    }
}

fn value_to_dynamic(v: &Value) -> Dynamic {
    match v {
        Value::Bool(b) => (*b).into(),
        Value::F64(f) => (*f).into(),
        Value::U32(u) => (*u as i64).into(),
        Value::I64(i) => (*i).into(),
        Value::Str(s) => s.clone().into(),
        Value::VecStr(v) => Dynamic::from_array(v.iter().map(|s| s.clone().into()).collect()),
        Value::VecU32(v) => Dynamic::from_array(v.iter().map(|u| (*u as i64).into()).collect()),
    }
}

// ─── The strategy ───────────────────────────────────────────────────────────

/// A strategy whose behavior is a Rhai script. See the module docs.
pub struct RhaiStrategy {
    engine: Engine,
    ast: AST,
    scope: Scope<'static>,
    state: RefCell<Dynamic>,
    hist: Rc<RefCell<HashMap<u16, Series>>>,
    history: usize,
    now: Rc<Cell<i64>>,
    book_ptr: Rc<Cell<*mut Book<'static>>>,
    /// Script-side metadata for emitted opportunities, by id, until admitted.
    meta: RefCell<HashMap<String, Map>>,
    /// What the script's `step(id, name, values)` recorded, by opportunity
    /// id, until the next completed bar hands it to the trader.
    steps: Rc<RefCell<HashMap<String, Vec<JsonValue>>>>,
    has_admit: bool,
    has_on_candle: bool,
    has_bar_close: bool,
    has_on_bar: bool,
    has_emit: bool,
    has_on_day: bool,
    /// Whether the script defines `on_rebuild(ts)`, called after the native
    /// scanner is rebuilt so the script can drop native ids it was holding.
    has_on_rebuild: bool,
    /// The native scanner the script put in its state under `scan`, if any.
    scan: Option<ScanHandle>,
    /// Trailing raw-candle tape the periodic rebuild replays, in ARRIVAL
    /// order (the order `on_candle` saw them: a 1m bar, then the HTF
    /// composites that bar completed). Empty and never appended to when the
    /// rebuild is off, so knob-off runs pay nothing for it.
    tape: RefCell<VecDeque<Candle>>,
    /// Trailing window the rebuild replays, in seconds. 0 = rebuild off.
    rebuild_window_secs: i64,
    /// Cadence of the rebuild, in seconds.
    rebuild_interval_secs: i64,
    /// Wall-clock bucket of the last rebuild. `None` until the first candle;
    /// the first bucket turn is consumed to seed it, so no run ever rebuilds
    /// from a partial tape.
    rebuild_bucket: Cell<i64>,
    /// Timestamp of the first candle this strategy ever saw. The rebuild is
    /// held off until a full window has accrued.
    first_ts: Cell<i64>,
    /// Native window aggregators found in the state (top-level values), in
    /// key order. Stepped on every base candle before the script runs.
    windows: Vec<WinHandle>,
    /// Whether any window rolled on the candle being processed; gates
    /// `on_bar_close` for window-driven scripts.
    rolled: Cell<bool>,
    asset: String,
    /// Per-hook call counts and time, reported on drop when
    /// `BACKTEST_RHAI_STATS` is set.
    stats: RefCell<HashMap<&'static str, (u64, std::time::Duration)>>,
    stats_on: bool,
    /// Decision-trace sink when the run is traced (`--trace`). Shared with
    /// the native scanner and the `trace()` host function.
    trace: Option<TraceHandle>,
    /// Whether the script defines `on_trace_snapshot(ts)`, called after each
    /// engine snapshot while tracing.
    has_on_trace_snapshot: bool,
}

impl Drop for RhaiStrategy {
    fn drop(&mut self) {
        if !self.stats_on {
            return;
        }
        let st = self.stats.borrow();
        let mut rows: Vec<_> = st.iter().collect();
        rows.sort_by(|a, b| b.1 .1.cmp(&a.1 .1));
        for (name, (n, t)) in rows {
            eprintln!(
                "rhai stats {}: {:<14} {:>9} calls {:>8.3} s {:>7.1} us/call",
                self.asset,
                name,
                n,
                t.as_secs_f64(),
                if *n > 0 { t.as_secs_f64() * 1e6 / *n as f64 } else { 0.0 }
            );
        }
    }
}

impl RhaiStrategy {
    /// Compile `path` and run its top level plus `init`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: &Path,
        asset: &str,
        params: &crate::params::Params,
        engine_path: Option<&Path>,
        timeframes: &[String],
        history: usize,
        market: HashMap<String, SharedSeries>,
        script_table: &toml::value::Table,
    ) -> Result<Self, Box<EvalAltResult>> {
        Self::new_traced(
            path,
            asset,
            params,
            engine_path,
            timeframes,
            history,
            market,
            script_table,
            None,
        )
    }

    /// [`Self::new`] with a decision-trace sink (None = untraced).
    #[allow(clippy::too_many_arguments)]
    pub fn new_traced(
        path: &Path,
        asset: &str,
        params: &crate::params::Params,
        engine_path: Option<&Path>,
        timeframes: &[String],
        history: usize,
        market: HashMap<String, SharedSeries>,
        script_table: &toml::value::Table,
        trace: Option<TraceHandle>,
    ) -> Result<Self, Box<EvalAltResult>> {
        Self::new_full(
            path,
            asset,
            params,
            engine_path,
            timeframes,
            history,
            market,
            script_table,
            trace,
            None,
        )
    }

    /// [`Self::new_traced`] with the futures account the run trades through
    /// (None = no account: `account()` is `()` and `contracts_for` is zero).
    #[allow(clippy::too_many_arguments)]
    pub fn new_full(
        path: &Path,
        asset: &str,
        params: &crate::params::Params,
        engine_path: Option<&Path>,
        timeframes: &[String],
        history: usize,
        market: HashMap<String, SharedSeries>,
        script_table: &toml::value::Table,
        trace: Option<TraceHandle>,
        account: Option<std::sync::Arc<crate::account::Account>>,
    ) -> Result<Self, Box<EvalAltResult>> {
        let mut engine = Engine::new();
        engine.set_optimization_level(rhai::OptimizationLevel::Full);
        engine.on_print(|s| eprintln!("{s}"));
        engine.on_debug(|s, src, pos| eprintln!("{s} @ {src:?} {pos:?}"));

        let hist: Rc<RefCell<HashMap<u16, Series>>> = Rc::new(RefCell::new(HashMap::new()));
        let now = Rc::new(Cell::new(i64::MIN));
        let book_ptr: Rc<Cell<*mut Book<'static>>> = Rc::new(Cell::new(std::ptr::null_mut()));
        let asset_for_opp = asset.to_string();

        register_api(&mut engine);

        // The account, for a script that sizes its own orders.
        //   account()                    #{ size, risk_usd, products, has_micro } or ()
        //   contracts_for(risk_points)   #{ contracts, micro } by the account's rule
        //   contracts_for(risk_points, "full" | "micro")   contracts of that product
        // `contracts` is 0 when the stop is too wide for one contract, or
        // when the run has no account or this asset is not a contract in it.
        {
            let aid = crate::models::asset_id(asset);
            let acc = account.clone().filter(|a| a.has(aid));
            let a1 = acc.clone();
            engine.register_fn("account", move || -> Dynamic {
                match &a1 {
                    None => Dynamic::UNIT,
                    Some(a) => {
                        let mut m = Map::new();
                        m.insert("size".into(), a.size.into());
                        m.insert("risk_usd".into(), a.risk_usd.into());
                        m.insert("products".into(), a.products.as_str().into());
                        m.insert("has_micro".into(), a.spec(aid, true).is_some().into());
                        Dynamic::from_map(m)
                    }
                }
            });
            let a2 = acc.clone();
            engine.register_fn("contracts_for", move |risk_points: f64| -> Map {
                let (n, micro) = a2
                    .as_ref()
                    .and_then(|a| a.size(aid, risk_points, Default::default()).ok())
                    .unwrap_or((0, false));
                let mut m = Map::new();
                m.insert("contracts".into(), (n as i64).into());
                m.insert("micro".into(), micro.into());
                m
            });
            let a3 = acc;
            engine.register_fn(
                "contracts_for",
                move |risk_points: f64, product: &str| -> Result<i64, Box<EvalAltResult>> {
                    let micro = match product {
                        "full" => false,
                        "micro" => true,
                        other => {
                            return Err(format!(
                                "contracts_for: product must be \"full\" or \"micro\", got {other:?}"
                            )
                            .into())
                        }
                    };
                    Ok(a3
                        .as_ref()
                        .map(|a| a.budget_contracts(aid, risk_points, micro) as i64)
                        .unwrap_or(0))
                },
            );
        }

        // hist(tf): this asset's ring for a timeframe.
        {
            let hist = hist.clone();
            let cap = history;
            engine.register_fn("hist", move |tf: &str| -> Series {
                let id = tf_of(tf);
                hist.borrow_mut()
                    .entry(id)
                    .or_insert_with(|| Series::new(cap))
                    .clone()
            });
        }
        // market(asset): any loaded series, windowed to the present.
        {
            let now_m = now.clone();
            let market = market.clone();
            engine.register_fn(
                "market",
                move |asset: &str| -> Result<MarketSeries, Box<EvalAltResult>> {
                    match market.get(asset) {
                        Some(c) => Ok(MarketSeries {
                            candles: c.clone(),
                            now: now_m.clone(),
                        }),
                        None => Err(format!("market({asset:?}): no such loaded asset").into()),
                    }
                },
            );
            let now2 = now.clone();
            engine.register_fn("now", move || -> i64 { now2.get() });
        }
        // tracing() / trace(kind, node, run, values): the decision trace.
        // Registered whether or not the run is traced, so a script calls them
        // unconditionally; untraced, tracing() is false and trace() returns
        // at once.
        {
            let tr = trace.clone();
            engine.register_fn("tracing", move || -> bool {
                tr.as_ref().is_some_and(|t| t.script_tracing())
            });
            let tr = trace.clone();
            engine.register_fn(
                "trace",
                move |kind: &str, node: &str, run: Dynamic, values: Map| {
                    if let Some(t) = tr.as_ref() {
                        if t.on() {
                            script_trace(t, kind, node, &run, values);
                        }
                    }
                },
            );
        }
        // step(id, name, values): one named step of the setup behind the
        // opportunity (or market entry) `id`. The steps of an id that becomes
        // a trade are written with that trade in the JSON sidecar, in call
        // order, each as `values` plus `name` and the bar time `t`; a traced
        // run also records each as a `step` record on run `O{id}`. The engine
        // does not read `values`: what a step draws is the viewer's business
        // (see README, "Steps").
        let steps: Rc<RefCell<HashMap<String, Vec<JsonValue>>>> =
            Rc::new(RefCell::new(HashMap::new()));
        {
            let st = steps.clone();
            let tr = trace.clone();
            let now3 = now.clone();
            // Volatile: the script engine otherwise runs a call whose
            // arguments are all constants once, at compile time.
            let reg = rhai::FuncRegistration::new("step").with_volatility(true);
            reg.register_into_engine(&mut engine, move |id: &str, name: &str, values: Map| {
                let mut v = dyn_to_json(&Dynamic::from_map(values));
                if let Some(t) = tr.as_ref() {
                    if t.on() {
                        t.record("step", name, &format!("O{id}"), None, None, v.clone(), None);
                    }
                }
                if let Some(o) = v.as_object_mut() {
                    o.insert("name".into(), name.into());
                    o.entry("t").or_insert_with(|| now3.get().into());
                }
                st.borrow_mut().entry(id.to_string()).or_default().push(v);
            });
        }
        // opp(signal_type, tf, direction, ts): a new opportunity for this asset.
        {
            let a = asset_for_opp.clone();
            engine.register_fn(
                "opp",
                move |signal_type: &str,
                      tf: &str,
                      direction: &str,
                      ts: i64|
                      -> Result<ScriptOpp, Box<EvalAltResult>> {
                    let d = dir_from_str(direction)?;
                    Ok(ScriptOpp {
                        inner: Opportunity::new(signal_type, &a, tf, d, secs_to_ndt(ts)),
                        meta: Map::new(),
                    })
                },
            );
        }

        // The script is an input of the run, and so is any module it imports:
        // those resolve beside it, so every script in its directory is noted.
        crate::cache::note_file(path);
        if let Some(dir) = path.parent() {
            let dir = if dir.as_os_str().is_empty() { Path::new(".") } else { dir };
            if let Ok(rd) = std::fs::read_dir(dir) {
                for e in rd.flatten() {
                    let p = e.path();
                    if p.extension().is_some_and(|x| x == "rhai") {
                        crate::cache::note_file(&p);
                    }
                }
            }
        }
        let ast = engine.compile_file(path.to_path_buf())?;
        let mut scope = Scope::new();
        let _ = engine.eval_ast_with_scope::<Dynamic>(&mut scope, &ast)?;

        let has_fn = |n: &str| ast.iter_functions().any(|f| f.name == n);
        let has_init = has_fn("init");
        let has_admit = has_fn("admit");
        let has_bar_close = has_fn("on_bar_close");
        let has_on_bar = has_fn("on_bar");
        let has_emit = has_fn("emit");
        let has_on_day = has_fn("on_day");
        let has_on_candle = has_fn("on_candle");
        let has_on_rebuild = has_fn("on_rebuild");
        let has_on_trace_snapshot = has_fn("on_trace_snapshot");
        if !has_on_candle && !has_on_bar && !has_bar_close {
            return Err(
                "script defines none of `on_candle(c)`, `on_bar(c, atr, sweeps, breaks)` \
                 or `on_bar_close(c, book)`"
                    .into(),
            );
        }

        // The configuration the script starts from.
        let mut cfg = Map::new();
        cfg.insert("asset".into(), asset.to_string().into());
        let mut pm = Map::new();
        for k in crate::params::all_knobs() {
            pm.insert(k.name.into(), value_to_dynamic(&params.get(k.name)));
        }
        cfg.insert("params".into(), Dynamic::from_map(pm));
        cfg.insert(
            "engine".into(),
            engine_path
                .map(|p| Dynamic::from(p.to_string_lossy().to_string()))
                .unwrap_or(Dynamic::UNIT),
        );
        cfg.insert(
            "timeframes".into(),
            Dynamic::from_array(timeframes.iter().map(|t| t.clone().into()).collect()),
        );
        cfg.insert("history".into(), (history as i64).into());
        cfg.insert("trace".into(), trace.is_some().into());
        cfg.insert(
            "script".into(),
            toml_to_dynamic(&toml::Value::Table(script_table.clone())),
        );

        let state: Dynamic = if has_init {
            engine.call_fn_with_options::<Dynamic>(
                CallFnOptions::new().eval_ast(false),
                &mut scope,
                &ast,
                "init",
                (Dynamic::from_map(cfg),),
            )?
        } else {
            Dynamic::from_map(Map::new())
        };

        let scan = state
            .read_lock::<Map>()
            .and_then(|m| m.get("scan").and_then(|v| v.clone().try_cast::<ScanHandle>()));
        let windows: Vec<WinHandle> = state
            .read_lock::<Map>()
            .map(|m| {
                m.values()
                    .filter_map(|v| v.clone().try_cast::<WinHandle>())
                    .collect()
            })
            .unwrap_or_default();
        if scan.is_none() && has_on_bar && !has_on_candle {
            return Err("script defines `on_bar` but its state has no `scan` scanner".into());
        }
        if let (Some(sc), Some(t)) = (&scan, &trace) {
            sc.0.borrow_mut().set_trace(Some(t.clone()));
        }

        // Rebuild-from-scratch horizons. The window is floored at 32 days so a
        // rebuilt session tracker's MONTH accumulator (pmh/pml are the high and
        // low since the last month roll) always sees a full calendar month;
        // rebuilding it from a shorter tape would emit wrong pmh/pml levels at
        // the next period boundary. The rebuild only ever runs with a scanner
        // to rebuild, so the knob is inert for scripts without one.
        let rebuild_days = params.get_f64("rebuild_from_scratch_days");
        let (rebuild_window_secs, rebuild_interval_secs) = if rebuild_days > 0.0 && scan.is_some() {
            (
                (rebuild_days.max(32.0) * 86_400.0) as i64,
                (params.get_f64("rebuild_interval_hours").max(1.0) * 3_600.0) as i64,
            )
        } else {
            (0, 0)
        };

        Ok(Self {
            engine,
            ast,
            scope,
            state: RefCell::new(state),
            hist,
            history,
            now,
            book_ptr,
            meta: RefCell::new(HashMap::new()),
            steps,
            has_admit,
            has_on_candle,
            has_bar_close,
            has_on_bar,
            has_emit,
            has_on_day,
            has_on_rebuild,
            scan,
            tape: RefCell::new(VecDeque::new()),
            rebuild_window_secs,
            rebuild_interval_secs,
            rebuild_bucket: Cell::new(i64::MIN),
            first_ts: Cell::new(i64::MIN),
            windows,
            rolled: Cell::new(false),
            asset: asset.to_string(),
            stats: RefCell::new(HashMap::new()),
            stats_on: std::env::var_os("BACKTEST_RHAI_STATS").is_some(),
            trace,
            has_on_trace_snapshot,
        })
    }

    fn call(
        &self,
        name: &'static str,
        args: impl rhai::FuncArgs,
    ) -> Result<Dynamic, Box<EvalAltResult>> {
        if self.stats_on {
            let t0 = std::time::Instant::now();
            let r = self.call_inner(name, args);
            let mut st = self.stats.borrow_mut();
            let e = st.entry(name).or_insert((0, std::time::Duration::ZERO));
            e.0 += 1;
            e.1 += t0.elapsed();
            return r;
        }
        self.call_inner(name, args)
    }

    fn call_inner(
        &self,
        name: &str,
        args: impl rhai::FuncArgs,
    ) -> Result<Dynamic, Box<EvalAltResult>> {
        let name = name.split('(').next().unwrap_or(name);
        let mut state = self.state.borrow_mut();
        let mut scope = Scope::new();
        // The scope is rebuilt per call: the script's persistent state lives
        // in `this`, and top-level constants were folded in at compile time.
        let _ = &self.scope;
        self.engine.call_fn_with_options::<Dynamic>(
            CallFnOptions::new()
                .eval_ast(false)
                .bind_this_ptr(&mut state),
            &mut scope,
            &self.ast,
            name,
            args,
        )
    }

    fn fail(&self, hook: &str, e: Box<EvalAltResult>) -> ! {
        eprintln!("error: rhai {}: {hook}: {e}", self.asset);
        std::process::exit(1)
    }
}

impl RhaiStrategy {
    /// Turn a hook's return value into opportunities: `()` or an array of
    /// `opp(...)` values.
    fn collect_opps(&self, out: Dynamic, hook: &str) -> Vec<Opportunity> {
        let mut opps = Vec::new();
        if out.is_unit() {
            return opps;
        }
        let arr: Array = match out.try_cast::<Array>() {
            Some(a) => a,
            None => self.fail(hook, "must return an array of opportunities (or ())".into()),
        };
        for item in arr {
            match item.try_cast::<ScriptOpp>() {
                Some(o) => {
                    if !o.meta.is_empty() {
                        self.meta.borrow_mut().insert(o.inner.id.clone(), o.meta);
                    }
                    opps.push(o.inner);
                }
                None => self.fail(hook, "array item is not an opportunity".into()),
            }
        }
        opps
    }

    /// Append a candle to the trailing replay tape and drop what has aged out
    /// of the rebuild window. No-op, and no allocation, when the rebuild is off.
    fn tape_push(&self, candle: &Candle, ts: i64) {
        if self.rebuild_window_secs == 0 {
            return;
        }
        // Seeded from a base bar for the same reason the rebuild bucket is:
        // an HTF composite's period-start stamp can predate the base bar it
        // arrived with, and the age-of-run test below must not read a stamp
        // from before the run began.
        if self.first_ts.get() == i64::MIN && candle.timeframe == crate::models::base_tf_id() {
            self.first_ts.set(ts);
        }
        let mut tape = self.tape.borrow_mut();
        tape.push_back(candle.clone());
        let cutoff = ts - self.rebuild_window_secs;
        while tape.front().is_some_and(|c| ndt_secs(c.timestamp) < cutoff) {
            tape.pop_front();
        }
    }

    /// Rebuild the native scanner from the trailing tape when a wall-clock
    /// bucket turns.
    ///
    /// Anchoring the cadence to wall-clock buckets rather than a bar counter is
    /// what makes the rebuild's own phase warmup-invariant: two runs that
    /// started on different days still rebuild on the same instants, so they
    /// cannot end up a half-interval out of step with each other.
    ///
    /// The first bucket turn is consumed to seed the bucket, and the rebuild is
    /// held off until a full window has accrued, so no run ever trades real
    /// warmup state for a partial rebuild.
    ///
    /// It runs last in the bar, after the script's hooks and the scanner's own
    /// maintenance, so it never alters the bar it fires on.
    fn maybe_rebuild(&self, scan: &ScanHandle, candle: &Candle) {
        if self.rebuild_window_secs == 0 {
            return;
        }
        // Base bars only. An HTF composite carries its PERIOD-START stamp, so
        // the bar stream is not monotonic across timeframes: a 4h bar stamped
        // 23:55 arrives after the 1m bar stamped 00:00 and would turn the
        // bucket backwards, firing a second and third rebuild on the same
        // boundary. Only the base timeframe advances monotonically.
        if candle.timeframe != crate::models::base_tf_id() {
            return;
        }
        let ts = ndt_secs(candle.timestamp);
        let bucket = ts.div_euclid(self.rebuild_interval_secs);
        let prev = self.rebuild_bucket.get();
        if bucket <= prev {
            return;
        }
        self.rebuild_bucket.set(bucket);
        if prev == i64::MIN || ts - self.first_ts.get() < self.rebuild_window_secs {
            return;
        }
        // `make_contiguous` rather than `as_slices().0`: a VecDeque that has
        // wrapped would otherwise hand the replay only its first segment, and
        // silently rebuild from a truncated tape.
        let mut tape = self.tape.borrow_mut();
        let window = tape.make_contiguous();
        if std::env::var_os("BACKTEST_REBUILD_TRACE").is_some() {
            eprintln!(
                "rebuild {} at {} bucket {} tape {} bars (first {})",
                self.asset,
                secs_to_ndt(ts),
                bucket,
                window.len(),
                window.first().map(|c| c.timestamp.to_string()).unwrap_or_default()
            );
        }
        let tape_bars = window.len();
        let (levels_before, epoch_from) = match &self.trace {
            Some(t) => (scan.0.borrow().sizes().1, t.epoch()),
            None => (0, 0),
        };
        scan.0.borrow_mut().rebuild_from(window);
        drop(tape);
        // The script holds native ids across bars — a developing track keeps
        // the `fvg_id` it is waiting on and asks `fvg_status(id)` for it on
        // later bars. Native ids are positional (an FVG's id is its index in
        // the store), so a rebuilt scanner renumbers them and a carried id
        // would silently point at a different gap. Give the script the chance
        // to drop what it holds.
        if self.has_on_rebuild {
            if let Err(e) = self.call("on_rebuild", (ts,)) {
                self.fail("on_rebuild", e);
            }
        }
        if let Some(t) = &self.trace {
            if t.on() {
                t.set_phase(Phase::Rebuild);
                t.record(
                    "lv.rebuild",
                    "",
                    "",
                    None,
                    None,
                    json!({
                        "epoch_from": epoch_from, "epoch_to": t.epoch(), "tape_bars": tape_bars,
                        "levels_before": levels_before, "levels_after": scan.0.borrow().sizes().1,
                    }),
                    None,
                );
                self.write_snapshots(t, ts);
            }
        }
    }

    /// `snap.levels` and `snap.dev` from the scanner, then the script's
    /// optional `on_trace_snapshot(ts)` for its own `snap.script` records.
    fn write_snapshots(&self, t: &TraceSink, ts: i64) {
        let prev = t.phase();
        t.set_phase(Phase::Snap);
        if let Some(scan) = &self.scan {
            scan.0.borrow().trace_snapshot(t);
        }
        if self.has_on_trace_snapshot {
            if let Err(e) = self.call("on_trace_snapshot", (ts,)) {
                self.fail("on_trace_snapshot", e);
            }
        }
        t.set_phase(prev);
    }

    /// One bar through the native scanner and the script's event hooks.
    /// Returns what `emit` (or `on_bar`, for scripts without `emit`) produced.
    fn drive_scanner(&self, candle: &Candle, scan: &ScanHandle) -> Dynamic {
        let ev: BarEvents = scan.0.borrow_mut().process(candle);
        if let (Some(t), Some(d)) = (&self.trace, &ev.day_closed) {
            if t.on() {
                t.record(
                    "cx.day",
                    "card",
                    "CX.day",
                    None,
                    None,
                    json!({"day_ms": d.day_ms, "open": d.open, "high": d.high, "low": d.low, "close": d.close}),
                    None,
                );
            }
        }
        if let (Some(day), true) = (ev.day_closed, self.has_on_day) {
            if let Err(e) = self.call("on_day", (candle.clone(), day_map(&day))) {
                self.fail("on_day", e);
            }
        }
        let awake = {
            let s = scan.0.borrow();
            !ev.sweeps.is_empty()
                || !ev.breaks.is_empty()
                || s.wake.contains(&candle.timeframe)
                || s.wake.contains(&u16::MAX)
        };
        if let Some(t) = &self.trace {
            if t.on() {
                self.trace_bar_events(t, candle, &ev, awake);
            }
        }
        let mut cands: Array = Array::new();
        if awake && self.has_on_bar {
            let sweeps: Array = ev.sweeps.iter().map(|s| Dynamic::from_map(sweep_map(s))).collect();
            let breaks: Array = ev.breaks.iter().map(|b| Dynamic::from_map(break_map(b))).collect();
            let hook: &'static str = if ev.sweeps.is_empty() && ev.breaks.is_empty() {
                "on_bar(wake)"
            } else {
                "on_bar"
            };
            match self.call(hook, (candle.clone(), ev.atr, sweeps, breaks)) {
                Ok(v) => {
                    if !v.is_unit() {
                        match v.try_cast::<Array>() {
                            Some(a) => cands = a,
                            None => self.fail("on_bar", "must return an array (or ())".into()),
                        }
                    }
                }
                Err(e) => self.fail("on_bar", e),
            }
        }
        scan.0.borrow_mut().rebuild_draw(candle, &ev);
        let mut out: Array = Array::new();
        if let Some(t) = &self.trace {
            t.set_phase(Phase::Emit);
        }
        for cand in cands {
            if cand.is::<ScriptOpp>() || !self.has_emit {
                out.push(cand);
                continue;
            }
            match self.call("emit", (candle.clone(), ev.atr, cand)) {
                Ok(v) => {
                    if !v.is_unit() {
                        out.push(v);
                    }
                }
                Err(e) => self.fail("emit", e),
            }
        }
        if let Some(t) = &self.trace {
            t.set_phase(Phase::Bar);
        }
        scan.0.borrow_mut().after_hooks(candle, ev.atr);
        // Last in the bar: the rebuild never alters the bar it fires on.
        self.maybe_rebuild(scan, candle);
        Dynamic::from_array(out)
    }

    /// `st.break` for every structure break on this bar, and a `hook` record
    /// when `on_bar` is about to run: always on event bars, and on wake-only
    /// bars under `full` detail.
    fn trace_bar_events(&self, t: &TraceSink, candle: &Candle, ev: &BarEvents, awake: bool) {
        for b in &ev.breaks {
            t.record(
                "st.break",
                "x_break",
                "",
                None,
                None,
                json!({"tf": t.tf_name(b.tf), "ts": b.ts, "level": b.level, "dir": dir_str(b.dir).as_str()}),
                None,
            );
        }
        let events = !ev.sweeps.is_empty() || !ev.breaks.is_empty();
        if awake && self.has_on_bar && (events || t.full()) {
            let sweeps: Vec<i64> = ev.sweeps.iter().map(|s| s.level_id).collect();
            t.record(
                "hook",
                "bar",
                "",
                None,
                None,
                json!({
                    "o": candle.open, "h": candle.high, "l": candle.low, "c": candle.close,
                    "atr": ev.atr, "sweeps": sweeps, "breaks": ev.breaks.len(), "wake": !events,
                }),
                None,
            );
        }
    }

    /// `adm.result`: what `admit` decided, including the engine's own
    /// invalid-geometry override of a script `take`.
    fn trace_admit(&self, t: &TraceSink, opp: &Opportunity, d: &Decision, engine_override: bool) {
        let (node, o, reason, entry, stop, tp) = match d {
            Decision::Take(tp) => ("take", "take", JsonValue::Null, Some(tp.entry), Some(tp.stop), Some(tp.tp)),
            Decision::Skip(r) => (
                "x_admit_result",
                "skip",
                json!(r.as_str()),
                opp.entry,
                opp.stop,
                opp.target,
            ),
        };
        t.record(
            "adm.result",
            node,
            &format!("O{}", opp.id),
            None,
            Some(o),
            json!({
                "decision": o, "reason": reason, "entry": entry, "stop": stop, "tp": tp,
                "engine_override": if engine_override { json!("invalid_geometry") } else { JsonValue::Null },
            }),
            None,
        );
    }
}

/// The body of the script's `trace(kind, node, run, values)` call: lift
/// `o`, `p` and `cmp` out of `values` into the envelope, format a sweep-map
/// run id, and write the record.
fn script_trace(t: &TraceSink, kind: &str, node: &str, run: &Dynamic, mut values: Map) {
    let o = values.remove("o").map(|d| dyn_to_string(&d));
    let p = values.remove("p").map(|d| run_id(t, &d));
    let cmp = values.remove("cmp").map(|d| dyn_to_json(&d));
    let v = dyn_to_json(&Dynamic::from_map(values));
    let run = run_id(t, run);
    t.record(kind, node, &run, p.as_deref(), o.as_deref(), v, cmp);
}

fn dyn_to_json(d: &Dynamic) -> JsonValue {
    match serde_json::to_value(d) {
        Ok(v) => v,
        Err(e) => json!({ "_error": e.to_string() }),
    }
}

fn dyn_to_string(d: &Dynamic) -> String {
    match d.clone().into_immutable_string() {
        Ok(s) => s.to_string(),
        Err(_) => d.to_string(),
    }
}

/// A run id from a script value: a string as given, `()` as "", a map as a
/// sweep run `S{epoch}.{level_id}.{tf}.{start_ts}`, with the current
/// candle's timeframe and 0 for a missing `level_id` or `start_ts`.
fn run_id(t: &TraceSink, d: &Dynamic) -> String {
    if d.is_unit() {
        return String::new();
    }
    if let Some(m) = d.read_lock::<Map>() {
        let int = |k: &str| -> i64 {
            m.get(k)
                .map(|x| x.as_int().or_else(|_| x.as_float().map(|f| f as i64)).unwrap_or(0))
                .unwrap_or(0)
        };
        return t.sweep_run(int("level_id"), &t.tf_name(t.tf()), int("start_ts"));
    }
    dyn_to_string(d)
}

impl Strategy for RhaiStrategy {
    fn on_candle(&mut self, candle: &Candle) -> Vec<Opportunity> {
        if !candle.complete {
            return Vec::new();
        }
        let ts = ndt_secs(candle.timestamp);
        if ts > self.now.get() {
            self.now.set(ts);
        }
        if let Some(t) = &self.trace {
            t.set_bar(candle);
            if candle.timeframe == crate::models::base_tf_id() && t.on() && t.snapshot_due() {
                t.mark_snapshot();
                self.write_snapshots(t, ts);
            }
        }
        {
            let mut h = self.hist.borrow_mut();
            let cap = self.history;
            h.entry(candle.timeframe)
                .or_insert_with(|| Series::new(cap))
                .push(candle, cap);
        }
        if candle.timeframe == crate::models::base_tf_id() {
            let mut rolled = false;
            for w in &self.windows {
                rolled |= w.0.borrow_mut().step(candle);
            }
            self.rolled.set(rolled);
        }
        self.tape_push(candle, ts);
        let out: Dynamic = match self.scan.clone() {
            Some(scan) => self.drive_scanner(candle, &scan),
            // A script of only `on_bar_close` (market orders, no limit
            // opportunities) is not called per candle at all.
            None if !self.has_on_candle => return Vec::new(),
            None => match self.call("on_candle", (candle.clone(),)) {
                Ok(v) => v,
                Err(e) => self.fail("on_candle", e),
            },
        };
        self.collect_opps(out, "on_candle")
    }

    fn admit(&self, opp: &Opportunity, ctx: &AdmitContext<'_>) -> Decision {
        let Some(t) = &self.trace else {
            return self.admit_decide(opp, ctx).0;
        };
        t.set_phase(Phase::Admit);
        let (d, engine_override) = self.admit_decide(opp, ctx);
        if t.on() {
            self.trace_admit(t, opp, &d, engine_override);
        }
        d
    }

    fn on_bar_close(&mut self, candle: &Candle, book: &mut Book<'_>) {
        self.hand_over_steps(book);
        self.bar_close(candle, book);
        // A market entry made in the hook names its steps in the same call.
        self.hand_over_steps(book);
    }
}

impl RhaiStrategy {
    fn hand_over_steps(&self, book: &mut Book<'_>) {
        let mut st = self.steps.borrow_mut();
        if st.is_empty() {
            return;
        }
        for (id, steps) in st.drain() {
            book.add_steps(&id, steps);
        }
    }

    /// The admission decision, and whether the engine overrode a script
    /// `take` as invalid geometry.
    fn admit_decide(&self, opp: &Opportunity, ctx: &AdmitContext<'_>) -> (Decision, bool) {
        if !self.has_admit {
            return (crate::strategy::default_admit(opp, ctx), false);
        }
        let meta = self.meta.borrow_mut().remove(&opp.id).unwrap_or_default();
        let so = ScriptOpp {
            inner: opp.clone(),
            meta,
        };
        let mut c = Map::new();
        c.insert("min_score".into(), ctx.min_score.into());
        c.insert("rr_target".into(), ctx.rr_target.into());
        let mut pm = Map::new();
        for k in crate::params::all_knobs() {
            pm.insert(k.name.into(), value_to_dynamic(&ctx.params.get(k.name)));
        }
        c.insert("params".into(), Dynamic::from_map(pm));
        c.insert(
            "recent".into(),
            Dynamic::from(Series::from_slice(ctx.recent_candles.unwrap_or(&[]))),
        );
        let out: Dynamic = match self.call("admit", (so, Dynamic::from_map(c))) {
            Ok(v) => v,
            Err(e) => self.fail("admit", e),
        };
        let Some(m) = out.try_cast::<Map>() else {
            self.fail("admit", "must return take(entry, stop, tp) or skip(reason)".into())
        };
        if let Some(r) = m.get("skip") {
            let reason = r
                .clone()
                .into_immutable_string()
                .map(|s| s.to_string())
                .unwrap_or_else(|_| "skip".to_string());
            return (
                Decision::Skip(match reason.as_str() {
                    "below_min_score" => SkipReason::BelowMinScore,
                    "no_entry_stop" => SkipReason::NoEntryStop,
                    "non_positive_risk" => SkipReason::NonPositiveRisk,
                    "invalid_geometry" => SkipReason::InvalidGeometry,
                    _ => SkipReason::Custom(reason),
                }),
                false,
            );
        }
        let take = (|| -> Result<TakeParams, Box<EvalAltResult>> {
            Ok(TakeParams {
                entry: map_get_f64(&m, "entry")?,
                stop: map_get_f64(&m, "stop")?,
                tp: map_get_f64(&m, "tp")?,
                size: map_get_size(&m)?,
            })
        })();
        match take {
            Ok(t) => {
                if !t.is_valid(opp.direction) {
                    (Decision::Skip(SkipReason::InvalidGeometry), true)
                } else {
                    (Decision::Take(t), false)
                }
            }
            Err(e) => self.fail("admit", e),
        }
    }

    fn bar_close(&mut self, candle: &Candle, book: &mut Book<'_>) {
        if !self.has_bar_close {
            return;
        }
        if let Some(scan) = &self.scan {
            // Event-driven: only when something closed, or the script asked
            // to be woken on every bar.
            if !scan.0.borrow().wake_book && book.closed().is_empty() {
                return;
            }
        } else if !self.windows.is_empty() {
            // Window-driven: only when a window rolled on this bar, something
            // closed, or a window asked for every bar.
            let awake = self.rolled.get()
                || self.windows.iter().any(|w| w.0.borrow().wake)
                || !book.closed().is_empty();
            if !awake {
                return;
            }
        }
        // Erase the borrow's lifetime for the duration of the call; see
        // ScriptBook::with for the invariant.
        let raw: *mut Book<'_> = book;
        let raw: *mut Book<'static> = raw.cast();
        self.book_ptr.set(raw);
        let sb = ScriptBook {
            ptr: self.book_ptr.clone(),
        };
        if let Some(t) = &self.trace {
            t.set_phase(Phase::Close);
        }
        let r = self.call("on_bar_close", (candle.clone(), sb));
        self.book_ptr.set(std::ptr::null_mut());
        if let Err(e) = r {
            self.fail("on_bar_close", e);
        }
    }
}

/// Register every type and helper a script can use.
fn register_api(engine: &mut Engine) {
    // ── Candle ──────────────────────────────────────────────────────────────
    engine
        .register_type_with_name::<Candle>("Candle")
        .register_get("open", |c: &mut Candle| c.open)
        .register_get("high", |c: &mut Candle| c.high)
        .register_get("low", |c: &mut Candle| c.low)
        .register_get("close", |c: &mut Candle| c.close)
        .register_get("volume", |c: &mut Candle| c.volume)
        .register_get("o", |c: &mut Candle| c.open)
        .register_get("h", |c: &mut Candle| c.high)
        .register_get("l", |c: &mut Candle| c.low)
        .register_get("c", |c: &mut Candle| c.close)
        .register_get("ts", |c: &mut Candle| ndt_secs(c.timestamp))
        .register_get("complete", |c: &mut Candle| c.complete)
        .register_get("tf", |c: &mut Candle| -> ImmutableString { tf_str(c.timeframe) })
        .register_get("asset", |c: &mut Candle| -> ImmutableString {
            asset_name(c.asset).to_string().into()
        })
        .register_get("is_bullish", |c: &mut Candle| c.close > c.open)
        .register_get("body_high", |c: &mut Candle| c.open.max(c.close))
        .register_get("body_low", |c: &mut Candle| c.open.min(c.close));

    // ── Series ──────────────────────────────────────────────────────────────
    engine
        .register_type_with_name::<Series>("Series")
        .register_get("len", |s: &mut Series| s.len())
        .register_fn("at", |s: &mut Series, i: i64| -> Dynamic {
            s.get(i).map(Dynamic::from).unwrap_or(Dynamic::UNIT)
        })
        .register_fn("open", |s: &mut Series, i: i64| s.field(i, |c| c.open))
        .register_fn("high", |s: &mut Series, i: i64| s.field(i, |c| c.high))
        .register_fn("low", |s: &mut Series, i: i64| s.field(i, |c| c.low))
        .register_fn("close", |s: &mut Series, i: i64| s.field(i, |c| c.close))
        .register_fn("volume", |s: &mut Series, i: i64| s.field(i, |c| c.volume))
        .register_fn("ts", |s: &mut Series, i: i64| {
            s.field(i, |c| ndt_secs(c.timestamp) as f64).map(|f| f as i64)
        })
        .register_fn("atr", |s: &mut Series, period: i64| s.atr(period))
        .register_fn("highest", |s: &mut Series, n: i64| s.highest(n))
        .register_fn("lowest", |s: &mut Series, n: i64| s.lowest(n))
        .register_fn("highest_range", |s: &mut Series, a: i64, b: i64| {
            s.highest_range(a, b)
        })
        .register_fn("lowest_range", |s: &mut Series, a: i64, b: i64| {
            s.lowest_range(a, b)
        })
        .register_fn("sma", |s: &mut Series, n: i64| s.sma_close(n));

    // ── MarketSeries ────────────────────────────────────────────────────────
    engine
        .register_type_with_name::<MarketSeries>("MarketSeries")
        .register_fn("count", |m: &mut MarketSeries, lo: i64, hi: i64| m.count(lo, hi))
        .register_fn("lowest_low", |m: &mut MarketSeries, lo: i64, hi: i64| {
            m.lowest_low(lo, hi)
        })
        .register_fn("highest_high", |m: &mut MarketSeries, lo: i64, hi: i64| {
            m.highest_high(lo, hi)
        })
        .register_fn("window", |m: &mut MarketSeries, lo: i64, hi: i64| {
            m.window(lo, hi)
        });

    // ── Time ────────────────────────────────────────────────────────────────
    engine
        .register_type_with_name::<Dt>("Dt")
        .register_get("year", |d: &mut Dt| d.0.year() as i64)
        .register_get("month", |d: &mut Dt| d.0.month() as i64)
        .register_get("day", |d: &mut Dt| d.0.day() as i64)
        .register_get("hour", |d: &mut Dt| d.0.hour() as i64)
        .register_get("minute", |d: &mut Dt| d.0.minute() as i64)
        .register_get("second", |d: &mut Dt| d.0.second() as i64)
        .register_get("weekday", |d: &mut Dt| {
            d.0.weekday().num_days_from_monday() as i64
        })
        .register_get("iso_week", |d: &mut Dt| d.0.iso_week().week() as i64)
        .register_get("date", |d: &mut Dt| -> ImmutableString {
            d.0.format("%Y-%m-%d").to_string().into()
        })
        .register_get("ts", |d: &mut Dt| ndt_secs(d.0))
        .register_fn("to_string", |d: &mut Dt| d.0.format("%Y-%m-%dT%H:%M:%S").to_string());
    engine.register_fn("dt_utc", |ts: i64| Dt(secs_to_ndt(ts)));
    engine.register_fn("dt_offset", |ts: i64, offset_secs: i64| {
        Dt(secs_to_ndt(ts) + chrono::Duration::seconds(offset_secs))
    });
    engine.register_fn(
        "dt_tz",
        |ts: i64, tz: &str| -> Result<Dt, Box<EvalAltResult>> {
            let z: chrono_tz::Tz = tz
                .parse()
                .map_err(|_| Box::<EvalAltResult>::from(format!("unknown time zone {tz:?}")))?;
            Ok(Dt(z.from_utc_datetime(&secs_to_ndt(ts)).naive_local()))
        },
    );

    // ── Opportunity ─────────────────────────────────────────────────────────
    engine
        .register_type_with_name::<ScriptOpp>("Opp")
        .register_get("id", |o: &mut ScriptOpp| -> ImmutableString { o.inner.id.clone().into() })
        .register_set("id", |o: &mut ScriptOpp, v: &str| o.inner.id = v.to_string())
        .register_get("signal_type", |o: &mut ScriptOpp| -> ImmutableString {
            sig_type_name(o.inner.signal_type).to_string().into()
        })
        .register_get("asset", |o: &mut ScriptOpp| -> ImmutableString {
            asset_name(o.inner.asset).to_string().into()
        })
        .register_get("tf", |o: &mut ScriptOpp| -> ImmutableString {
            tf_name(o.inner.timeframe).to_string().into()
        })
        .register_get("direction", |o: &mut ScriptOpp| dir_str(o.inner.direction))
        .register_get("ts", |o: &mut ScriptOpp| ndt_secs(o.inner.created_at))
        .register_get("score", |o: &mut ScriptOpp| o.inner.score)
        .register_set("score", |o: &mut ScriptOpp, v: f64| o.inner.score = v)
        .register_get("entry", |o: &mut ScriptOpp| opt_f64(o.inner.entry))
        .register_set("entry", |o: &mut ScriptOpp, v: f64| o.inner.entry = Some(v))
        .register_get("stop", |o: &mut ScriptOpp| opt_f64(o.inner.stop))
        .register_set("stop", |o: &mut ScriptOpp, v: f64| o.inner.stop = Some(v))
        .register_get("target", |o: &mut ScriptOpp| opt_f64(o.inner.target))
        .register_set("target", |o: &mut ScriptOpp, v: f64| o.inner.target = Some(v))
        .register_get("developing", |o: &mut ScriptOpp| o.inner.developing)
        .register_set("developing", |o: &mut ScriptOpp, v: bool| o.inner.developing = v)
        .register_get("meta", |o: &mut ScriptOpp| o.meta.clone())
        .register_set("meta", |o: &mut ScriptOpp, m: Map| o.meta = m);

    // ── Decisions ───────────────────────────────────────────────────────────
    engine.register_fn("take", |entry: f64, stop: f64, tp: f64| -> Map {
        let mut m = Map::new();
        m.insert("entry".into(), entry.into());
        m.insert("stop".into(), stop.into());
        m.insert("tp".into(), tp.into());
        m
    });
    engine.register_fn("skip", |reason: &str| -> Map {
        let mut m = Map::new();
        m.insert("skip".into(), reason.to_string().into());
        m
    });

    // ── Book ────────────────────────────────────────────────────────────────
    engine
        .register_type_with_name::<ScriptBook>("Book")
        .register_fn("closed", |b: &mut ScriptBook| -> Result<Array, Box<EvalAltResult>> {
            b.with(|bk| {
                bk.closed()
                    .iter()
                    .map(|c| Dynamic::from_map(trade_map(&c.trade, Some(c.stop_exit))))
                    .collect()
            })
        })
        .register_fn("open", |b: &mut ScriptBook| -> Result<Array, Box<EvalAltResult>> {
            b.with(|bk| {
                bk.open()
                    .iter()
                    .map(|t| {
                        let mut m = trade_map(t, None);
                        m.insert("effective_stop".into(), bk.effective_stop(t).into());
                        // Contracts still open: fewer than `contracts` once
                        // an opposite fill has netted against the trade.
                        m.insert("open_contracts".into(), (bk.open_contracts(t) as i64).into());
                        // Unrealized R at this bar's close, over the planned risk.
                        let risk = (t.entry - t.stop).abs();
                        let close = bk.candle().close;
                        let r_open = if risk > 0.0 {
                            match t.direction {
                                Direction::Bull => (close - t.fill) / risk,
                                Direction::Bear => (t.fill - close) / risk,
                            }
                        } else {
                            0.0
                        };
                        m.insert("r_open".into(), r_open.into());
                        Dynamic::from_map(m)
                    })
                    .collect()
            })
        })
        .register_fn("pending", |b: &mut ScriptBook| -> Result<Array, Box<EvalAltResult>> {
            b.with(|bk| bk.pending_ids().into_iter().map(Dynamic::from).collect())
        })
        .register_fn("has_open", |b: &mut ScriptBook| b.with(|bk| bk.has_open()))
        // The account's net position in this asset: contracts, positive long,
        // negative short. position() is the asset's own contract,
        // position("micro") its micro.
        .register_fn("position", |b: &mut ScriptBook| b.with(|bk| bk.position(false)))
        .register_fn(
            "position",
            |b: &mut ScriptBook, product: &str| -> Result<i64, Box<EvalAltResult>> {
                let micro = match product {
                    "full" => false,
                    "micro" => true,
                    other => {
                        return Err(
                            format!("position: product must be \"full\" or \"micro\", got {other:?}").into(),
                        )
                    }
                };
                b.with(|bk| bk.position(micro))
            },
        )
        .register_fn(
            "market_entry",
            |b: &mut ScriptBook, spec: Map| -> Result<bool, Box<EvalAltResult>> {
                let id = map_get_str(&spec, "id")?;
                let st = map_get_str(&spec, "signal_type")?;
                let dir = dir_from_str(&map_get_str(&spec, "direction")?)?;
                let stop = map_get_f64(&spec, "stop")?;
                let tp = map_get_f64(&spec, "tp")?;
                let score = map_get_f64(&spec, "score").unwrap_or(0.0);
                let at_open = match spec.get("at").map(|v| v.to_string()).as_deref() {
                    None | Some("close") => false,
                    Some("open") => true,
                    Some(other) => {
                        return Err(format!(
                            "market_entry: `at` must be \"close\" or \"open\", got {other:?}"
                        )
                        .into())
                    }
                };
                let size = map_get_size(&spec)?;
                b.with(|bk| {
                    bk.market_entry_sized(&id, sig_type_id(&st), dir, stop, tp, score, at_open, size)
                })
            },
        )
        .register_fn("set_stop", |b: &mut ScriptBook, id: &str, px: f64| {
            b.with(|bk| bk.set_stop(id, px))
        })
        .register_fn("set_tp", |b: &mut ScriptBook, id: &str, px: f64| {
            b.with(|bk| bk.set_tp(id, px))
        })
        .register_fn("close", |b: &mut ScriptBook, id: &str| b.with(|bk| bk.close(id)))
        .register_fn("cancel", |b: &mut ScriptBook, id: &str| {
            b.with(|bk| bk.cancel(id))
        });

    // ── Fees, config, logging ───────────────────────────────────────────────
    engine.register_fn("fee_in_r", |asset: &str, entry: f64, stop: f64| {
        fees::fee_in_r(crate::models::asset_id(asset), entry, stop)
    });
    engine.register_fn("fee_in_r_taker", |asset: &str, entry: f64, stop: f64| {
        fees::fee_in_r_side(
            crate::models::asset_id(asset),
            entry,
            stop,
            EntryFeeSide::Taker,
        )
    });
    engine.register_fn(
        "toml_load",
        |path: &str| -> Result<Dynamic, Box<EvalAltResult>> {
            let text = std::fs::read_to_string(path)
                .map_err(|e| Box::<EvalAltResult>::from(format!("toml_load({path:?}): {e}")))?;
            crate::cache::note_read(Path::new(path), text.as_bytes());
            let v: toml::Value = text
                .parse()
                .map_err(|e| Box::<EvalAltResult>::from(format!("toml_load({path:?}): {e}")))?;
            Ok(toml_to_dynamic(&v))
        },
    );
    engine.register_fn("log", |s: &str| eprintln!("{s}"));
    engine.register_fn("to_int_trunc", |f: f64| f as i64);
    engine.register_fn("fmin", |a: f64, b: f64| a.min(b));
    engine.register_fn("fmax", |a: f64, b: f64| a.max(b));
    // Round through single precision: for reproducing an f32 accumulator.
    engine.register_fn("f32", |x: f64| (x as f32) as f64);
    engine.register_fn("inf", || f64::INFINITY);
    engine.register_fn("nan", || f64::NAN);

    register_scanner_api(engine);
    register_window_api(engine);
}

// ─── Native window aggregators ───────────────────────────────────────────────

/// One closed or forming bar of a [`Window`].
#[derive(Clone, Copy, Debug)]
pub struct WinBar {
    pub ts: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

/// A script-owned timeframe aggregator the engine steps natively on every
/// base candle: bars are grouped by `(ts + anchor) div dur`, a bar's `ts` is
/// its window start, and a candle in a new group closes the forming bar and
/// starts the next. Closed bars are kept in a ring of `keep` entries and read
/// MQL-style, shift 1 being the last closed bar. A script that puts one or
/// more of these in its state (any top-level key) is called in
/// `on_bar_close` only on candles that rolled a window, closed a trade, or
/// while `wake(true)` stands, so a strategy that acts at bar boundaries pays
/// the interpreter only there.
pub struct Window {
    dur: i64,
    anchor: i64,
    keep: usize,
    cur_group: i64,
    forming: Option<WinBar>,
    bars: VecDeque<WinBar>,
    /// Closed bars ever, including those the ring dropped.
    total: usize,
    /// The candle just stepped started a new window.
    rolled: bool,
    /// Window start of the candle just stepped.
    start: i64,
    /// The bar the last step closed, if any.
    closed: Option<WinBar>,
    wake: bool,
}

impl Window {
    pub fn new(dur: i64, anchor: i64, keep: usize) -> Self {
        Window {
            dur,
            anchor,
            keep: keep.max(1),
            cur_group: i64::MIN,
            forming: None,
            bars: VecDeque::with_capacity(keep.max(1)),
            total: 0,
            rolled: false,
            start: 0,
            closed: None,
            wake: false,
        }
    }

    fn push_closed(&mut self, b: WinBar) {
        if self.bars.len() == self.keep {
            self.bars.pop_front();
        }
        self.bars.push_back(b);
        self.total += 1;
    }

    /// Feed one base candle. Returns whether it started a new window.
    pub fn step(&mut self, c: &Candle) -> bool {
        let ts = ndt_secs(c.timestamp);
        let g = (ts + self.anchor).div_euclid(self.dur);
        self.closed = None;
        if g != self.cur_group {
            if let Some(b) = self.forming.take() {
                self.push_closed(b);
                self.closed = Some(b);
            }
            self.cur_group = g;
            self.start = g * self.dur - self.anchor;
            self.forming = Some(WinBar {
                ts: self.start,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
            });
            self.rolled = true;
        } else {
            // A forming bar finalized by the clock takes nothing newer.
            if let Some(f) = self.forming.as_mut() {
                if c.high > f.high {
                    f.high = c.high;
                }
                if c.low < f.low {
                    f.low = c.low;
                }
                f.close = c.close;
            }
            self.rolled = false;
        }
        self.rolled
    }

    /// Window end (exclusive) of the forming bar.
    pub fn forming_end(&self) -> Option<i64> {
        self.forming.map(|_| (self.cur_group + 1) * self.dur - self.anchor)
    }

    /// Close the forming bar by the clock: if its window ended at or before
    /// `t`, push it as closed without waiting for a newer candle. Returns
    /// whether a bar was closed.
    pub fn finalize_through(&mut self, t: i64) -> bool {
        match self.forming_end() {
            Some(end) if end <= t => {
                let b = self.forming.take().expect("forming when its end is known");
                self.push_closed(b);
                true
            }
            _ => false,
        }
    }

    /// Closed bar at `shift` (1 = last closed). None beyond the ring.
    pub fn bar(&self, shift: usize) -> Option<&WinBar> {
        if shift == 0 || shift > self.bars.len() {
            return None;
        }
        self.bars.get(self.bars.len() - shift)
    }

    /// Is the bar at `shift` a pivot high of `strength` (strictly above the
    /// `strength` bars on each side)? False where a neighbour is missing.
    pub fn pivot_high(&self, shift: usize, strength: usize) -> bool {
        let Some(h) = self.bar(shift).map(|b| b.high) else {
            return false;
        };
        for k in 1..=strength {
            if shift <= k {
                return false;
            }
            let (Some(l), Some(r)) = (self.bar(shift - k), self.bar(shift + k)) else {
                return false;
            };
            if h <= l.high || h <= r.high {
                return false;
            }
        }
        true
    }

    /// Mirror of [`Window::pivot_high`].
    pub fn pivot_low(&self, shift: usize, strength: usize) -> bool {
        let Some(lo) = self.bar(shift).map(|b| b.low) else {
            return false;
        };
        for k in 1..=strength {
            if shift <= k {
                return false;
            }
            let (Some(l), Some(r)) = (self.bar(shift - k), self.bar(shift + k)) else {
                return false;
            };
            if lo >= l.low || lo >= r.low {
                return false;
            }
        }
        true
    }

    /// The two most recent pivot highs and the two most recent pivot lows,
    /// scanning shifts `strength + 1 .. scan - strength` from the newest bar
    /// out, stopping once both pairs are found. Returns
    /// `(last_high, prev_high, last_low, prev_low)` with 0.0 for a slot not
    /// found, as the MQL swing scan does.
    pub fn recent_pivots(&self, strength: usize, scan: usize) -> (f64, f64, f64, f64) {
        let (mut lh, mut ph, mut ll, mut pl) = (0.0, 0.0, 0.0, 0.0);
        if scan <= strength {
            return (lh, ph, ll, pl);
        }
        for i in (strength + 1)..(scan - strength) {
            if lh == 0.0 && self.pivot_high(i, strength) {
                lh = self.bar(i).map(|b| b.high).unwrap_or(0.0);
            } else if lh != 0.0 && ph == 0.0 && self.pivot_high(i, strength) {
                ph = self.bar(i).map(|b| b.high).unwrap_or(0.0);
            }
            if ll == 0.0 && self.pivot_low(i, strength) {
                ll = self.bar(i).map(|b| b.low).unwrap_or(0.0);
            } else if ll != 0.0 && pl == 0.0 && self.pivot_low(i, strength) {
                pl = self.bar(i).map(|b| b.low).unwrap_or(0.0);
            }
            if ph != 0.0 && pl != 0.0 {
                break;
            }
        }
        (lh, ph, ll, pl)
    }

    /// The nearest pivot (high if `highs`, else low) at shifts `from ..
    /// to` (exclusive), as `(shift, price)`.
    pub fn first_pivot(&self, highs: bool, strength: usize, from: usize, to: usize) -> Option<(usize, f64)> {
        for i in from..to {
            let hit = if highs {
                self.pivot_high(i, strength)
            } else {
                self.pivot_low(i, strength)
            };
            if hit {
                let b = self.bar(i)?;
                return Some((i, if highs { b.high } else { b.low }));
            }
        }
        None
    }
}

/// A script's handle on a [`Window`]. Cloning the handle shares the window.
#[derive(Clone)]
pub struct WinHandle(pub Rc<RefCell<Window>>);

fn winbar_map(b: &WinBar) -> Map {
    let mut m = Map::new();
    m.insert("ts".into(), b.ts.into());
    m.insert("open".into(), b.open.into());
    m.insert("high".into(), b.high.into());
    m.insert("low".into(), b.low.into());
    m.insert("close".into(), b.close.into());
    m
}

fn opt_winbar(b: Option<WinBar>) -> Dynamic {
    match b {
        Some(b) => Dynamic::from_map(winbar_map(&b)),
        None => Dynamic::UNIT,
    }
}

fn shift_usize(i: i64) -> usize {
    if i < 0 {
        0
    } else {
        i as usize
    }
}

fn register_window_api(engine: &mut Engine) {
    engine.register_fn("window", |dur: i64, anchor: i64, keep: i64| -> WinHandle {
        WinHandle(Rc::new(RefCell::new(Window::new(dur, anchor, shift_usize(keep)))))
    });
    engine.register_fn("window", |dur: i64, anchor: i64| -> WinHandle {
        WinHandle(Rc::new(RefCell::new(Window::new(dur, anchor, 2))))
    });
    engine
        .register_type_with_name::<WinHandle>("Window")
        .register_get("rolled", |w: &mut WinHandle| w.0.borrow().rolled)
        .register_get("start", |w: &mut WinHandle| w.0.borrow().start)
        .register_get("closed", |w: &mut WinHandle| opt_winbar(w.0.borrow().closed))
        .register_get("forming", |w: &mut WinHandle| opt_winbar(w.0.borrow().forming))
        .register_get("forming_end", |w: &mut WinHandle| -> Dynamic {
            match w.0.borrow().forming_end() {
                Some(e) => e.into(),
                None => Dynamic::UNIT,
            }
        })
        .register_get("count", |w: &mut WinHandle| w.0.borrow().total as i64)
        .register_get("len", |w: &mut WinHandle| w.0.borrow().bars.len() as i64)
        .register_fn("finalize_through", |w: &mut WinHandle, t: i64| {
            w.0.borrow_mut().finalize_through(t)
        })
        .register_fn("wake", |w: &mut WinHandle, on: bool| w.0.borrow_mut().wake = on)
        .register_fn("bar", |w: &mut WinHandle, shift: i64| {
            opt_winbar(w.0.borrow().bar(shift_usize(shift)).copied())
        })
        .register_fn("o", |w: &mut WinHandle, shift: i64| {
            w.0.borrow().bar(shift_usize(shift)).map(|b| b.open).unwrap_or(f64::NAN)
        })
        .register_fn("h", |w: &mut WinHandle, shift: i64| {
            w.0.borrow().bar(shift_usize(shift)).map(|b| b.high).unwrap_or(f64::NAN)
        })
        .register_fn("l", |w: &mut WinHandle, shift: i64| {
            w.0.borrow().bar(shift_usize(shift)).map(|b| b.low).unwrap_or(f64::NAN)
        })
        .register_fn("c", |w: &mut WinHandle, shift: i64| {
            w.0.borrow().bar(shift_usize(shift)).map(|b| b.close).unwrap_or(f64::NAN)
        })
        .register_fn("ts", |w: &mut WinHandle, shift: i64| {
            w.0.borrow().bar(shift_usize(shift)).map(|b| b.ts).unwrap_or(0)
        })
        .register_fn("pivot_high", |w: &mut WinHandle, shift: i64, strength: i64| {
            w.0.borrow().pivot_high(shift_usize(shift), shift_usize(strength))
        })
        .register_fn("pivot_low", |w: &mut WinHandle, shift: i64, strength: i64| {
            w.0.borrow().pivot_low(shift_usize(shift), shift_usize(strength))
        })
        .register_fn("recent_pivots", |w: &mut WinHandle, strength: i64, scan: i64| -> Array {
            let (a, b, c, d) = w.0.borrow().recent_pivots(shift_usize(strength), shift_usize(scan));
            vec![a.into(), b.into(), c.into(), d.into()]
        })
        .register_fn(
            "first_pivot",
            |w: &mut WinHandle, highs: bool, strength: i64, from: i64, to: i64| -> Dynamic {
                match w.0.borrow().first_pivot(highs, shift_usize(strength), shift_usize(from), shift_usize(to)) {
                    Some((i, px)) => {
                        let mut m = Map::new();
                        m.insert("shift".into(), (i as i64).into());
                        m.insert("price".into(), px.into());
                        Dynamic::from_map(m)
                    }
                    None => Dynamic::UNIT,
                }
            },
        );
}

// ─── The native scanner ─────────────────────────────────────────────────────

/// A script's handle on a [`Scanner`]. Cloning the handle shares the scanner.
#[derive(Clone)]
pub struct ScanHandle(pub Rc<RefCell<Scanner>>);

fn dir_name(d: Direction) -> ImmutableString {
    dir_str(d)
}

fn sweep_map(s: &liquidity::Sweep) -> Map {
    let mut m = Map::new();
    m.insert("tf".into(), tf_str(s.tf).into());
    m.insert("level_id".into(), s.level_id.into());
    m.insert("level_tf".into(), tf_str(s.level_tf).into());
    m.insert("level_list".into(), s.level_list.name().into());
    m.insert("level_price".into(), s.level_price.into());
    m.insert("level_source".into(), s.level_source.clone().into());
    m.insert("level_sig".into(), s.level_sig.into());
    m.insert("level_dir".into(), s.level_side.as_str().into());
    m.insert("dir".into(), dir_name(s.dir).into());
    m.insert("start_ts".into(), s.start_ts.into());
    m.insert("extreme_ts".into(), s.extreme_ts.into());
    m.insert("extreme_price".into(), s.extreme_price.into());
    m.insert("magnitude_atr".into(), s.magnitude_atr.into());
    m.insert("level_formed_at".into(), s.level_formed_at.into());
    m
}

fn break_map(b: &liquidity::Break) -> Map {
    let mut m = Map::new();
    m.insert("tf".into(), tf_str(b.tf).into());
    m.insert("ts".into(), b.ts.into());
    m.insert("level".into(), b.level.into());
    m.insert("dir".into(), dir_name(b.dir).into());
    m
}

fn ms_point_map(p: &crate::structure::MsPoint) -> Map {
    let mut m = Map::new();
    m.insert("tf".into(), tf_str(p.tf).into());
    m.insert("side".into(), (if p.high { "high" } else { "low" }).into());
    m.insert("price".into(), p.price.into());
    m.insert("ts".into(), p.ts.into());
    m.insert("tier".into(), (p.tier as i64).into());
    m.insert("label".into(), p.tier_name().into());
    m.insert("kind".into(), p.kind.as_str().into());
    m.insert("tier_ts".into(), p.tier_ts.into());
    m.insert("taken".into(), p.taken_ts.is_some().into());
    m.insert("taken_ts".into(), p.taken_ts.map(Dynamic::from).unwrap_or(Dynamic::UNIT));
    m
}

fn day_map(d: &liquidity::Day) -> Map {
    let mut m = Map::new();
    m.insert("day_ms".into(), d.day_ms.into());
    m.insert("open".into(), d.open.into());
    m.insert("high".into(), d.high.into());
    m.insert("low".into(), d.low.into());
    m.insert("close".into(), d.close.into());
    m
}

fn fvg_map(f: &liquidity::Fvg) -> Map {
    let mut m = Map::new();
    m.insert("id".into(), f.id.into());
    m.insert("dir".into(), dir_name(f.dir).into());
    m.insert("tf".into(), tf_str(f.tf).into());
    m.insert("ts".into(), f.ts.into());
    m.insert("near".into(), f.near.into());
    m.insert("far".into(), f.far.into());
    m.insert("ce".into(), f.ce.into());
    m.insert("status".into(), f.status.as_str().into());
    m.insert("is_ifvg".into(), f.is_inverted_kind.into());
    m.insert("c1_stop".into(), opt_f64(f.c1_stop));
    m.insert("pieces".into(), (f.pieces.len() as i64).into());
    m
}

fn level_map(scan: &Scanner, l: &liquidity::Level) -> Map {
    let mut m = Map::new();
    m.insert("id".into(), l.id.into());
    m.insert("price".into(), l.price.into());
    m.insert("dir".into(), l.side.as_str().into());
    m.insert("source".into(), scan.source_name_owned(l).into());
    m.insert("tf".into(), tf_str(l.tf).into());
    m.insert("list".into(), l.list.name().into());
    m.insert("ts".into(), l.ts.into());
    m.insert("born".into(), l.born.into());
    m.insert("touch".into(), l.touch.into());
    m.insert("sig".into(), l.sig.into());
    m.insert("last_touch".into(), l.last_touch.into());
    m.insert("status".into(), l.status.as_str().into());
    let swept: Array = l.swept_tfs().iter().map(|&t| Dynamic::from(tf_str(t))).collect();
    m.insert("swept_on".into(), swept.into());
    m
}

fn target_map((price, id, rr): (f64, i64, f64)) -> Dynamic {
    let mut m = Map::new();
    m.insert("price".into(), price.into());
    m.insert("level_id".into(), id.into());
    m.insert("rr".into(), rr.into());
    Dynamic::from_map(m)
}

fn draw_map_map(dm: &liquidity::DrawMap) -> Map {
    let mut m = Map::new();
    m.insert("ts".into(), dm.ts.into());
    m.insert("price".into(), dm.price.into());
    m.insert("atr".into(), dm.atr.into());
    let targets: Array = dm
        .targets
        .iter()
        .map(|t| {
            let mut tm = Map::new();
            tm.insert("level_id".into(), t.level_id.into());
            tm.insert("price".into(), t.price.into());
            tm.insert("direction".into(), dir_name(t.dir).into());
            tm.insert("distance_atr".into(), t.distance_atr.into());
            tm.insert("significance".into(), t.significance.into());
            tm.insert("draw_score".into(), t.draw_score.into());
            Dynamic::from_map(tm)
        })
        .collect();
    m.insert("targets".into(), Dynamic::from_array(targets));
    m
}

fn side_from_str(s: &str) -> Result<Side, Box<EvalAltResult>> {
    Side::parse(s).ok_or_else(|| format!("level side must be \"BSL\" or \"SSL\", got {s:?}").into())
}

fn register_scanner_api(engine: &mut Engine) {
    engine.register_type_with_name::<ScanHandle>("Scanner");
    engine.register_fn(
        "scanner",
        |cfg: Map| -> Result<ScanHandle, Box<EvalAltResult>> {
            let parsed: ScannerCfg = rhai::serde::from_dynamic(&Dynamic::from_map(cfg))
                .map_err(|e| Box::<EvalAltResult>::from(format!("scanner config: {e}")))?;
            Ok(ScanHandle(Rc::new(RefCell::new(Scanner::new(parsed)))))
        },
    );
    engine
        // Hook control.
        .register_fn("wake", |s: &mut ScanHandle, tf: &str, on: bool| {
            let id = if tf == "*" { u16::MAX } else { tf_of(tf) };
            let mut sc = s.0.borrow_mut();
            if on {
                sc.wake.insert(id);
            } else {
                sc.wake.remove(&id);
            }
        })
        .register_fn("is_awake", |s: &mut ScanHandle, tf: &str| -> bool {
            s.0.borrow().wake.contains(&tf_of(tf))
        })
        .register_fn("wake_book", |s: &mut ScanHandle, on: bool| {
            s.0.borrow_mut().wake_book = on;
        })
        .register_fn("candle_count", |s: &mut ScanHandle| -> i64 {
            s.0.borrow().candle_count()
        })
        .register_fn("last_atr", |s: &mut ScanHandle| -> f64 { s.0.borrow().last_atr() })
        .register_fn("stats", |s: &mut ScanHandle| -> Map {
            let (l, la, f, fa, sg) = s.0.borrow().sizes();
            let mut m = Map::new();
            m.insert("levels".into(), (l as i64).into());
            m.insert("active_levels".into(), (la as i64).into());
            m.insert("fvgs".into(), (f as i64).into());
            m.insert("active_fvgs".into(), (fa as i64).into());
            m.insert("signals".into(), (sg as i64).into());
            m
        })
        // Significance and levels.
        .register_fn(
            "significance",
            |s: &mut ScanHandle, source: &str, tf: &str, touch: i64| -> f64 {
                s.0.borrow_mut().significance_by_name(source, tf_of(tf), touch)
            },
        )
        .register_fn(
            "add_level",
            |s: &mut ScanHandle,
             price: f64,
             side: &str,
             source: &str,
             tf: &str,
             ts: i64,
             touch: i64,
             atr: f64|
             -> Result<i64, Box<EvalAltResult>> {
                let side = side_from_str(side)?;
                Ok(s.0
                    .borrow_mut()
                    .add_level_named(price, side, source, tf_of(tf), ts, touch, atr))
            },
        )
        .register_fn("level", |s: &mut ScanHandle, id: i64| -> Dynamic {
            let sc = s.0.borrow();
            match sc.level(id) {
                Some(l) => Dynamic::from_map(level_map(&sc, l)),
                None => Dynamic::UNIT,
            }
        })
        .register_fn("is_live", |s: &mut ScanHandle, id: i64, tf: &str| -> bool {
            s.0.borrow().is_live(id, tf_of(tf))
        })
        // Level queries read one timeframe's view; without a timeframe, the
        // base timeframe's (every list).
        .register_fn(
            "levels_beyond",
            |s: &mut ScanHandle, side: &str, price: f64, min_sig: f64| -> Result<Array, Box<EvalAltResult>> {
                let side = side_from_str(side)?;
                let sc = s.0.borrow();
                Ok(sc
                    .levels_beyond(sc.base_tf(), side, price, min_sig)
                    .into_iter()
                    .map(|l| Dynamic::from_map(level_map(&sc, l)))
                    .collect())
            },
        )
        .register_fn(
            "levels_beyond",
            |s: &mut ScanHandle, side: &str, price: f64, min_sig: f64, tf: &str| -> Result<Array, Box<EvalAltResult>> {
                let side = side_from_str(side)?;
                let sc = s.0.borrow();
                Ok(sc
                    .levels_beyond(tf_of(tf), side, price, min_sig)
                    .into_iter()
                    .map(|l| Dynamic::from_map(level_map(&sc, l)))
                    .collect())
            },
        )
        .register_fn("nearest_above", |s: &mut ScanHandle, price: f64| -> Dynamic {
            let sc = s.0.borrow();
            opt_f64(sc.nearest_beyond(sc.base_tf(), Side::Bsl, price).map(|l| l.price))
        })
        .register_fn("nearest_above", |s: &mut ScanHandle, price: f64, tf: &str| -> Dynamic {
            opt_f64(s.0.borrow().nearest_beyond(tf_of(tf), Side::Bsl, price).map(|l| l.price))
        })
        .register_fn("nearest_below", |s: &mut ScanHandle, price: f64| -> Dynamic {
            let sc = s.0.borrow();
            opt_f64(sc.nearest_beyond(sc.base_tf(), Side::Ssl, price).map(|l| l.price))
        })
        .register_fn("nearest_below", |s: &mut ScanHandle, price: f64, tf: &str| -> Dynamic {
            opt_f64(s.0.borrow().nearest_beyond(tf_of(tf), Side::Ssl, price).map(|l| l.price))
        })
        .register_fn(
            "find_target",
            |s: &mut ScanHandle, dir: &str, entry: f64, stop: f64, min_rr: f64, min_sig: f64|
             -> Result<Dynamic, Box<EvalAltResult>> {
                let d = dir_from_str(dir)?;
                let sc = s.0.borrow();
                Ok(sc
                    .find_target(sc.base_tf(), d, entry, stop, min_rr, min_sig)
                    .map_or(Dynamic::UNIT, target_map))
            },
        )
        .register_fn(
            "find_target",
            |s: &mut ScanHandle, dir: &str, entry: f64, stop: f64, min_rr: f64, min_sig: f64, tf: &str|
             -> Result<Dynamic, Box<EvalAltResult>> {
                let d = dir_from_str(dir)?;
                Ok(s.0
                    .borrow()
                    .find_target(tf_of(tf), d, entry, stop, min_rr, min_sig)
                    .map_or(Dynamic::UNIT, target_map))
            },
        )
        // Gaps.
        .register_fn("fvg", |s: &mut ScanHandle, id: i64| -> Dynamic {
            match s.0.borrow().fvg(id) {
                Some(f) => Dynamic::from_map(fvg_map(f)),
                None => Dynamic::UNIT,
            }
        })
        // The 3-bar gaps a (merged) zone is made of, oldest first, each as an
        // fvg map (zone id, dir, tf, status) with the piece's own edges, CE,
        // first-candle stop and formation ts.
        .register_fn("fvg_pieces", |s: &mut ScanHandle, id: i64| -> Array {
            match s.0.borrow().fvg(id) {
                Some(f) => f
                    .pieces
                    .iter()
                    .map(|p| {
                        let mut m = fvg_map(f);
                        m.insert("ts".into(), p.ts.into());
                        m.insert("near".into(), p.near.into());
                        m.insert("far".into(), p.far.into());
                        m.insert("ce".into(), p.ce.into());
                        m.insert("c1_stop".into(), opt_f64(p.c1_stop));
                        Dynamic::from_map(m)
                    })
                    .collect(),
                None => Array::new(),
            }
        })
        // Market-structure tiers (STH/ITH/LTH and lows; see structure.rs).
        .register_fn("structure_events", |s: &mut ScanHandle| -> Array {
            s.0.borrow()
                .structure_events()
                .iter()
                .map(|e| {
                    let mut m = ms_point_map(e.point());
                    let what = match e {
                        crate::structure::MsEvent::Tier { from: None, .. } => "st",
                        crate::structure::MsEvent::Tier { .. } => "promote",
                        crate::structure::MsEvent::Taken { .. } => "taken",
                    };
                    m.insert("event".into(), what.into());
                    Dynamic::from_map(m)
                })
                .collect()
        })
        .register_fn(
            "structure",
            |s: &mut ScanHandle, tf: &str, side: &str, min_tier: i64| -> Result<Array, Box<EvalAltResult>> {
                let high = match side {
                    "high" | "bsl" => true,
                    "low" | "ssl" => false,
                    o => return Err(format!("structure side must be high or low, got {o:?}").into()),
                };
                Ok(s.0
                    .borrow()
                    .structure_points(tf_of(tf), high, min_tier.clamp(0, 255) as u8)
                    .into_iter()
                    .map(|p| Dynamic::from_map(ms_point_map(p)))
                    .collect())
            },
        )
        .register_fn("fvg_status", |s: &mut ScanHandle, id: i64| -> Dynamic {
            match s.0.borrow().fvg(id) {
                Some(f) => f.status.as_str().into(),
                None => Dynamic::UNIT,
            }
        })
        .register_fn(
            "fvgs_since",
            |s: &mut ScanHandle, tf: &str, dir: &str, inverted: bool, since_ts: i64|
             -> Result<Array, Box<EvalAltResult>> {
                let d = dir_from_str(dir)?;
                Ok(s.0
                    .borrow()
                    .fvgs_since(tf_of(tf), d, inverted, since_ts)
                    .into_iter()
                    .map(|f| Dynamic::from_map(fvg_map(f)))
                    .collect())
            },
        )
        .register_fn(
            "fvg_first",
            |s: &mut ScanHandle,
             tf: &str,
             dir: &str,
             inverted: bool,
             since_ts: i64,
             min_gap: f64,
             zone_lo: f64,
             zone_hi: f64,
             clear_from: f64,
             min_clear: f64|
             -> Result<Dynamic, Box<EvalAltResult>> {
                let d = dir_from_str(dir)?;
                Ok(match s.0.borrow().fvg_first(
                    tf_of(tf),
                    d,
                    inverted,
                    since_ts,
                    min_gap,
                    zone_lo,
                    zone_hi,
                    clear_from,
                    min_clear,
                ) {
                    Some(f) => Dynamic::from_map(fvg_map(f)),
                    None => Dynamic::UNIT,
                })
            },
        )
        // Draw map and day.
        .register_fn("draw_bias", |s: &mut ScanHandle| -> Dynamic {
            let mut m = Map::new();
            match s.0.borrow().draw_bias() {
                Some((d, conf)) => {
                    m.insert("direction".into(), dir_name(d).into());
                    m.insert("confidence".into(), conf.into());
                }
                None => {
                    m.insert("direction".into(), Dynamic::UNIT);
                    m.insert("confidence".into(), 0.0.into());
                }
            }
            Dynamic::from_map(m)
        })
        .register_fn("draw_map", |s: &mut ScanHandle| -> Dynamic {
            match s.0.borrow().draw_map() {
                Some(dm) => Dynamic::from_map(draw_map_map(dm)),
                None => Dynamic::UNIT,
            }
        })
        .register_fn("day", |s: &mut ScanHandle| -> Dynamic {
            match s.0.borrow().day() {
                Some(d) => Dynamic::from_map(day_map(d)),
                None => Dynamic::UNIT,
            }
        })
        .register_fn("day_high", |s: &mut ScanHandle| -> Dynamic {
            opt_f64(s.0.borrow().day().map(|d| d.high))
        })
        .register_fn("day_low", |s: &mut ScanHandle| -> Dynamic {
            opt_f64(s.0.borrow().day().map(|d| d.low))
        });
}

#[cfg(test)]
mod window_tests {
    use super::*;

    fn c(min: i64, o: f64, h: f64, l: f64, cl: f64) -> Candle {
        Candle {
            asset: 0,
            timeframe: crate::models::base_tf_id(),
            timestamp: chrono::DateTime::from_timestamp(min * 60, 0).unwrap().naive_utc(),
            open: o,
            high: h,
            low: l,
            close: cl,
            volume: 0.0,
            complete: true,
        }
    }

    #[test]
    fn window_rolls_on_the_first_candle_of_a_new_group() {
        let mut w = Window::new(300, 0, 10);
        assert!(w.step(&c(0, 1.0, 2.0, 0.5, 1.5)));
        assert!(w.closed.is_none());
        assert!(!w.step(&c(1, 1.5, 3.0, 1.0, 2.0)));
        assert!(!w.step(&c(4, 2.0, 2.5, 0.2, 0.4)));
        // Minute 5 starts the next 5-minute group: the first bar closes.
        assert!(w.step(&c(5, 0.4, 0.6, 0.3, 0.5)));
        let b = w.closed.unwrap();
        assert_eq!((b.ts, b.open, b.high, b.low, b.close), (0, 1.0, 3.0, 0.2, 0.4));
        assert_eq!(w.start, 300);
        assert_eq!(w.total, 1);
        assert_eq!(w.bar(1).unwrap().high, 3.0);
        assert!(w.bar(2).is_none());
    }

    #[test]
    fn window_anchor_shifts_the_grid_and_a_gap_still_rolls() {
        // 4h anchored at 22:00 UTC: the group boundary sits at 22:00, 02:00, …
        let mut w = Window::new(14400, 7200, 10);
        w.step(&c(21 * 60 + 59, 1.0, 1.0, 1.0, 1.0));
        assert_eq!(w.start, 18 * 3600);
        assert!(w.step(&c(22 * 60, 1.0, 1.0, 1.0, 1.0)));
        assert_eq!(w.start, 22 * 3600);
        // A data gap past the next boundary: the next candle rolls, and the
        // partial bar closes with what it had.
        assert!(w.step(&c(30 * 60, 5.0, 6.0, 4.0, 5.5)));
        assert_eq!(w.closed.unwrap().ts, 22 * 3600);
        // The 02:00 group had no candles; the candle's own group starts 06:00.
        assert_eq!(w.start, 30 * 3600);
    }

    #[test]
    fn finalize_through_closes_a_forming_bar_by_the_clock() {
        let mut w = Window::new(300, 0, 10);
        w.step(&c(0, 1.0, 2.0, 0.5, 1.5));
        assert!(!w.finalize_through(299));
        assert!(w.finalize_through(300));
        assert_eq!(w.total, 1);
        assert!(w.forming.is_none());
        assert!(!w.finalize_through(1000));
    }

    #[test]
    fn pivots_and_recent_pivots_follow_the_shift_convention() {
        let mut w = Window::new(60, 0, 50);
        // Highs: 1 2 5 2 1 | 1 2 7 2 1 | 3 (newest). Lows mirror negatively.
        let highs = [1.0, 2.0, 5.0, 2.0, 1.0, 1.0, 2.0, 7.0, 2.0, 1.0, 3.0];
        for (i, h) in highs.iter().enumerate() {
            w.step(&c(i as i64, *h, *h, -*h, *h));
        }
        // Close them all: one more candle rolls the last one.
        w.step(&c(100, 0.0, 0.0, 0.0, 0.0));
        assert_eq!(w.total, 11);
        // shift 1 = 3.0 (newest), shift 4 = 7.0, shift 9 = 5.0.
        assert_eq!(w.bar(4).unwrap().high, 7.0);
        assert!(w.pivot_high(4, 2));
        assert!(w.pivot_high(9, 2));
        assert!(!w.pivot_high(9, 3)); // shift 12 does not exist
        assert!(!w.pivot_high(1, 1)); // no right neighbour
        let (lh, ph, ll, pl) = w.recent_pivots(2, 12);
        assert_eq!((lh, ph), (7.0, 5.0));
        assert_eq!((ll, pl), (-7.0, -5.0));
        assert_eq!(w.first_pivot(true, 2, 3, 11), Some((4, 7.0)));
    }
}

/// The rebuild cadence: how often, and on which bars, the native scanner is
/// re-derived from the trailing raw-candle window.
///
/// The property under test is that the cadence is a function of wall-clock
/// time alone. If it were a function of the bar stream, two runs that started
/// on different days would rebuild on different instants and could sit a
/// half-interval out of step with each other forever — which is the failure
/// the rebuild exists to remove, reintroduced one level up.
#[cfg(test)]
mod rebuild_tests {
    use super::*;
    use crate::models::asset_id;
    use tempfile::TempDir;

    /// A script with a scanner (so the rebuild has something to rebuild) that
    /// counts the `on_rebuild` calls it receives into its own state.
    const SCRIPT: &str = r#"
        fn init(cfg) {
            #{ scan: scanner(#{
                   primitives: #{ atr_period: 14, swing_lookback: 5, fvg_min_gap_pct: 0.0,
                                  structure_min_displacement_atr: 0.0, signals_cap: 2000 },
                   significance: #{ base: #{ swing_high: 1.0, swing_low: 1.0 }, default_score: 1.0 },
                   levels: #{ cluster_atr_tolerance: 0.3, decay_candles: 500.0,
                              sig_decay_mult: 5.0, sig_decay_min_sig: 2.0, refresh_atr: 0.5,
                              decay_every: 10, prune_every: 50 },
                   sweep: #{ noise_atr: 1.25, max_multi_candle: 3, min_level_sig: 1.0 },
                   fvg: #{ cap: 500, cap_overshoot: 50 },
               }),
               rebuilds: 0 }
        }
        fn on_bar(c, atr, sweeps, breaks) { [] }
        fn on_rebuild(ts) { this.rebuilds += 1; }
    "#;

    fn bar(asset: u16, tf: u16, min: i64) -> Candle {
        let t = min as f64;
        let mid = 100.0 + (t / 37.0).sin() * 5.0;
        Candle {
            asset,
            timeframe: tf,
            timestamp: chrono::DateTime::from_timestamp(min * 60, 0).unwrap().naive_utc(),
            open: mid,
            high: mid + 0.5,
            low: mid - 0.5,
            close: mid,
            volume: 1.0,
            complete: true,
        }
    }

    /// Run `days` of 1m bars starting `start_day` days in, optionally
    /// interleaving an HTF composite stamped at its PERIOD START, and return
    /// how many rebuilds fired.
    fn rebuilds(name: &str, start_day: i64, days: i64, htf: bool) -> i64 {
        let _ = crate::params::register_knobs(RHAI_KNOBS);
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("s.rhai");
        std::fs::write(&path, SCRIPT).unwrap();

        let mut params = crate::params::Params::new();
        params.set("rebuild_from_scratch_days", crate::params::Value::F64(32.0));
        params.set("rebuild_interval_hours", crate::params::Value::F64(168.0));

        let aid = asset_id(name);
        let mut s = RhaiStrategy::new(
            &path,
            name,
            &params,
            None,
            &[],
            50,
            HashMap::new(),
            &toml::value::Table::new(),
        )
        .unwrap();

        let base = crate::models::base_tf_id();
        let h4 = crate::models::tf_id("4h");
        let from = start_day * 1440;
        for m in from..(from + days * 1440) {
            s.on_candle(&bar(aid, base, m));
            // A 4h composite completes on the 240-minute boundary but carries
            // the timestamp of the period it STARTED, four hours back.
            if htf && m % 240 == 0 && m >= 240 {
                s.on_candle(&bar(aid, h4, m - 240));
            }
        }
        let st = s.state.borrow();
        let n = st.read_lock::<Map>().unwrap()["rebuilds"].clone().cast::<i64>();
        n
    }

    /// One rebuild per weekly bucket, no matter how many timeframes the bar
    /// stream carries.
    ///
    /// The bug this pins: an HTF composite carries its PERIOD-START stamp, so
    /// the bar stream is not monotonic across timeframes. Bucketing on every
    /// candle let the 4h bar stamped 23:55 turn the bucket backwards after the
    /// 1m bar stamped 00:00 had already turned it forwards, and the boundary
    /// fired three rebuilds instead of one. Three rebuilds from three
    /// different tapes leave three different states, and the runs that saw a
    /// different mix of them diverged — the exact property the rebuild is for.
    #[test]
    fn the_rebuild_fires_once_per_bucket_across_timeframes() {
        let without = rebuilds("RHAI_RB_1TF", 0, 70, false);
        let with = rebuilds("RHAI_RB_2TF", 0, 70, true);
        assert_eq!(
            with, without,
            "adding a higher timeframe to the stream must not change the rebuild count"
        );
        assert!(without >= 4, "70 days at a weekly cadence should rebuild several times, got {without}");
    }

    /// The cadence is anchored to wall-clock buckets, not to the run's own
    /// start, so two runs that begin on different days still rebuild on the
    /// same instants and cannot drift out of step.
    #[test]
    fn the_rebuild_cadence_is_anchored_to_wall_clock_not_to_the_run_start() {
        // Both runs cover the same 70 days of wall clock; one simply began
        // earlier and so is deeper warmed at every instant.
        let early = rebuilds("RHAI_RB_EARLY", 0, 105, true);
        let late = rebuilds("RHAI_RB_LATE", 35, 70, true);
        // The later run has 35 fewer days, i.e. exactly 5 fewer weekly buckets.
        assert_eq!(early - late, 5, "early {early} late {late}");
    }
}

/// A script's take-profit must survive the trip to the fill simulator whether
/// or not the script also defines `admit`.
///
/// The two admission paths used to disagree: a script with its own `admit`
/// could read `o.target` and hand it back through `take(...)`, while a script
/// without one fell through to `default_admit`, which projected the take-profit
/// from the `rr` knob and dropped the target on the floor. Nothing warned; the
/// run just tested a different strategy than the one that was written.
#[cfg(test)]
mod target_tests {
    use super::*;
    use crate::models::asset_id;
    use crate::paper::PaperTrader;
    use crate::pipeline::Pipeline;
    use crate::timeframe::TimeframeBuilder;
    use tempfile::TempDir;

    /// The script emits one long on its first candle: entry 100, stop 98, and
    /// a target of 107 that no reward:risk multiple would produce (the run's
    /// `rr` of 2.0 would project 104).
    const EMIT: &str = r#"
        fn on_candle(c) {
            if this.fired { return (); }
            this.fired = true;
            let o = opp("test_long", "1m", "bull", c.ts);
            o.score = 5.0;
            o.entry = 100.0;
            o.stop = 98.0;
            o.target = 107.0;
            [o]
        }
    "#;

    const INIT: &str = r#"
        fn init(cfg) {
            #{ fired: false }
        }
    "#;

    /// `admit` reads the target the script stamped and passes it through.
    const ADMIT: &str = r#"
        fn admit(o, ctx) {
            take(o.entry, o.stop, o.target)
        }
    "#;

    fn candle(asset: u16, min: i64, o: f64, h: f64, l: f64, c: f64) -> Candle {
        Candle {
            asset,
            timeframe: crate::models::base_tf_id(),
            timestamp: chrono::DateTime::from_timestamp(min * 60, 0)
                .unwrap()
                .naive_utc(),
            open: o,
            high: h,
            low: l,
            close: c,
            volume: 1.0,
            complete: true,
        }
    }

    /// Build a strategy from `body`, run it over two bars, and return the tp of
    /// the single trade it opened.
    fn tp_of_the_only_trade(name: &str, body: &str) -> f64 {
        let _ = crate::params::register_knobs(RHAI_KNOBS);
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("s.rhai");
        std::fs::write(&path, body).unwrap();

        let aid = asset_id(name);
        let s = RhaiStrategy::new(
            &path,
            name,
            &crate::params::Params::new(),
            None,
            &[],
            50,
            HashMap::new(),
            &toml::value::Table::new(),
        )
        .unwrap();

        let mut p: Pipeline<RhaiStrategy> = Pipeline::new();
        // rr_target 2.0: a derived tp would land at 104, the script's at 107.
        p.insert_asset(
            aid,
            s,
            TimeframeBuilder::new(&[]),
            PaperTrader::new(0.0, 2.0, 300),
        );

        // Bar 1 emits and rests the entry; bar 2 trades down through 100 and
        // fills it.
        p.process_candle(&candle(aid, 0, 101.0, 101.5, 100.8, 101.0));
        p.process_candle(&candle(aid, 1, 101.0, 101.2, 99.5, 100.5));

        let trades = &p.traders[&aid].trades;
        assert_eq!(trades.len(), 1, "expected exactly one trade");
        trades[0].tp
    }

    #[test]
    fn a_script_target_survives_without_an_admit_function() {
        let tp = tp_of_the_only_trade("RHAI_TGT_NOADMIT", &format!("{INIT}{EMIT}"));
        assert!(
            (tp - 107.0).abs() < 1e-9,
            "the script asked for 107; got {tp} (an rr-derived tp is 104)"
        );
    }

    /// The sidecar's trade records after two bars of `body`.
    fn sidecar_trades(name: &str, body: &str) -> Vec<JsonValue> {
        let _ = crate::params::register_knobs(RHAI_KNOBS);
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("s.rhai");
        std::fs::write(&path, body).unwrap();
        let aid = asset_id(name);
        let s = RhaiStrategy::new(
            &path, name, &crate::params::Params::new(), None, &[], 50, HashMap::new(),
            &toml::value::Table::new(),
        )
        .unwrap();
        let mut p: Pipeline<RhaiStrategy> = Pipeline::new();
        p.insert_asset(aid, s, TimeframeBuilder::new(&[]), PaperTrader::new(0.0, 2.0, 300));
        p.process_candle(&candle(aid, 0, 101.0, 101.5, 100.8, 101.0));
        p.process_candle(&candle(aid, 1, 101.0, 101.2, 99.5, 100.5));
        let report: JsonValue =
            serde_json::from_str(&p.traders[&aid].render_json("t")).unwrap();
        report["trades"].as_array().unwrap().clone()
    }

    /// `step(id, name, values)` lands on the trade of that id in the sidecar,
    /// in call order, with the name and the bar time; a script that records
    /// no steps writes no `steps` key.
    #[test]
    fn steps_are_written_with_their_trade() {
        const STEPS: &str = r#"
            fn on_candle(c) {
                if this.fired { return (); }
                this.fired = true;
                let o = opp("test_long", "1m", "bull", c.ts);
                o.score = 5.0; o.entry = 100.0; o.stop = 98.0; o.target = 107.0;
                o.id = "T1";
                step("T1", "sweep", #{ level: 99.0, from: 0, label: "PDL swept" });
                step("T1", "gap", #{ zone: [100.0, 100.6], from: 60, t: 60 });
                step("other", "sweep", #{ level: 1.0 });
                [o]
            }
        "#;
        let trades = sidecar_trades("RHAI_STEPS_A", &format!("{INIT}{STEPS}"));
        assert_eq!(trades.len(), 1);
        let steps = trades[0]["steps"].as_array().expect("the trade carries its steps");
        assert_eq!(steps.len(), 2, "only this id's steps: {steps:?}");
        assert_eq!(steps[0]["name"], "sweep");
        assert_eq!(steps[0]["level"], 99.0);
        assert_eq!(steps[0]["label"], "PDL swept");
        assert_eq!(steps[0]["t"], 0, "the bar the step was recorded on");
        assert_eq!(steps[1]["name"], "gap");
        assert_eq!(steps[1]["zone"], json!([100.0, 100.6]));
        assert_eq!(steps[1]["t"], 60, "a t the script gave is kept");

        let plain = sidecar_trades("RHAI_STEPS_B", &format!("{INIT}{EMIT}"));
        assert_eq!(plain.len(), 1);
        assert!(plain[0].get("steps").is_none(), "no steps, no key: {}", plain[0]);
    }

    #[test]
    fn the_two_admission_paths_agree_on_the_target() {
        let without = tp_of_the_only_trade("RHAI_TGT_A", &format!("{INIT}{EMIT}"));
        let with = tp_of_the_only_trade("RHAI_TGT_B", &format!("{INIT}{EMIT}{ADMIT}"));
        assert_eq!(with, without, "defining admit must not change the target");
    }

    /// A script that never mentions `o.target` still gets the take-profit the
    /// run's reward:risk knob projects: entry 100, stop 98, rr 2 gives 104.
    #[test]
    fn an_untouched_target_still_comes_from_the_rr_knob() {
        let body = format!("{INIT}{}", EMIT.replace("o.target = 107.0;", ""));
        let tp = tp_of_the_only_trade("RHAI_TGT_RR", &body);
        assert!(
            (tp - 104.0).abs() < 1e-9,
            "expected the rr-derived 104, got {tp}"
        );
    }
}

/// Decision traces: tracing reads, never writes back.
///
/// The property that makes a trace usable is that it describes the run that
/// would have happened anyway. These tests run one script with and without a
/// trace sink, batch and streaming, and compare the JSON reports byte for
/// byte; then they check what the trace itself contains.
#[cfg(test)]
mod trace_tests {
    use super::*;
    use crate::models::asset_id;
    use crate::paper::PaperTrader;
    use crate::session::{self, Session};
    use crate::strategy::MarketData;
    use crate::trace::{AssetStats, Detail, TraceConfig, TraceSink};
    use serde_json::Value as J;
    use tempfile::TempDir;

    /// A scanner script that turns every sweep into a limit entry at the
    /// sweep's midpoint, and calls `trace()` from `on_bar`, `emit`, `admit`
    /// and `on_trace_snapshot`.
    const SCRIPT: &str = r#"
        fn init(cfg) {
            #{ scan: scanner(#{
                   primitives: #{ atr_period: 14, swing_lookback: 3, fvg_min_gap_pct: 0.0,
                                  structure_min_displacement_atr: 0.5 },
                   significance: #{ base: #{ pdh: 4.0, pdl: 4.0, session_high: 3.0, session_low: 3.0,
                                             swing_high: 1.0, swing_low: 1.0 },
                                    default_score: 1.0, touch_bonus: [[2, 1.0]] },
                   levels: #{ cluster_atr_tolerance: 0.3, decay_candles: 300.0, refresh_atr: 0.5,
                              decay_every: 10, prune_every: 50 },
                   sweep: #{ noise_atr: 0.5, max_multi_candle: 3, min_level_sig: 1.0 },
                   sessions: #{ enabled: true, tz_offset_secs: -18000,
                                sessions: [#{ name: "ny", start_hour: 9, end_hour: 16 }] },
                   fvg: #{ cap: 500 },
                   draw: #{ enabled: true, every: 15, dist_cap_atr: 20.0, sweep_window_secs: 3600,
                            boost_min_magnitude: 1.0, boost: 1.5, quantum_atr: 0.1,
                            sources: #{ pdh: 6.0, pdl: 6.0 }, top_min_sig: 3.0, tie_atr: 0.3,
                            hysteresis: 1.1, hysteresis_tol_atr: 0.1, keep: 10, one_sided_n: 5 },
               }),
               n: 0, tr: tracing(), cfg_trace: cfg.trace, snaps: 0, rebuilds: 0 }
        }
        fn on_bar(c, atr, sweeps, breaks) {
            let out = [];
            for sw in sweeps {
                if this.tr {
                    trace("t.sweep", "x_t", sw, #{ sig: sw.level_sig, o: "pass", p: "L",
                          cmp: [#{ l: "sig", lv: sw.level_sig, op: ">=", r: "min", rv: 1.0, ok: true }] });
                }
                let entry = (sw.level_price + sw.extreme_price) / 2.0;
                out.push(#{ dir: sw.dir, tf: c.tf, entry: entry, stop: sw.extreme_price, sig: sw.level_sig });
            }
            out
        }
        fn emit(c, atr, cand) {
            this.n += 1;
            let o = opp("t_" + cand.dir, cand.tf, cand.dir, c.ts);
            o.id = "t" + this.n;
            o.entry = cand.entry;
            o.stop = cand.stop;
            o.score = cand.sig;
            if this.tr { trace("t.emit", "minq", "O" + o.id, #{ score: o.score, nothing: nan() }); }
            o
        }
        fn admit(o, ctx) {
            let risk = (o.entry - o.stop).abs();
            if this.tr { trace("t.admit", "g_x", "O" + o.id, #{ risk: risk, o: if risk > 0.0 { "pass" } else { "skip" } }); }
            if risk <= 0.0 { return skip("non_positive_risk"); }
            if o.score < 1.5 { return skip("low_sig"); }
            let tp = if o.direction == "bull" { o.entry + 2.0 * risk } else { o.entry - 2.0 * risk };
            take(o.entry, o.stop, tp)
        }
        fn on_trace_snapshot(ts) {
            if this.tr { trace("snap.script", "", "", #{ n: this.n }); }
        }
        fn on_rebuild(ts) { this.rebuilds += 1; }
    "#;

    const DAY: i64 = 1440;

    /// Deterministic 1m bars: a random walk with an occasional spike, so
    /// swings form and get swept.
    fn bars(aid: u16, from_min: i64, to_min: i64) -> Vec<Candle> {
        let mut x: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = || {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 11) as f64 / (1u64 << 53) as f64
        };
        let mut close = 100.0;
        let mut out = Vec::new();
        for m in 0..to_min {
            let (u1, u2, u3, u4) = (next(), next(), next(), next());
            let o = close;
            let c = o + (u1 - 0.5) * 0.6 + ((m as f64) / 900.0).sin() * 0.02;
            let mut h = o.max(c) + u2 * 0.3;
            let mut l = o.min(c) - u3 * 0.3;
            if u4 < 0.004 {
                h += 1.5;
            } else if u4 > 0.996 {
                l -= 1.5;
            }
            close = c;
            if m < from_min {
                continue;
            }
            out.push(Candle {
                asset: aid,
                timeframe: crate::models::base_tf_id(),
                timestamp: chrono::DateTime::from_timestamp(m * 60, 0).unwrap().naive_utc(),
                open: o,
                high: h,
                low: l,
                close: c,
                volume: 1.0,
                complete: true,
            });
        }
        out
    }

    fn tcfg(dir: &Path, from_day: i64, to_day: i64, detail: Detail) -> TraceConfig {
        TraceConfig {
            dir: dir.to_path_buf(),
            from: from_day * DAY * 60,
            to: to_day * DAY * 60,
            detail,
            max_bytes: 1 << 30,
            assets: Vec::new(),
        }
    }

    struct Run {
        json: String,
        trades: usize,
        stats: Option<AssetStats>,
    }

    /// One asset through a Session, batch or streaming, traced or not.
    fn run(name: &str, days: i64, params: &crate::params::Params, trace: Option<&TraceConfig>, streaming: bool) -> Run {
        let _ = crate::params::register_knobs(RHAI_KNOBS);
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("s.rhai");
        std::fs::write(&path, SCRIPT).unwrap();
        let aid = asset_id(name);
        let candles = bars(aid, 0, days * DAY);
        let tfs = vec!["5m".to_string(), "15m".to_string()];

        let mut market = MarketData::new();
        market.insert(name, if streaming { SharedSeries::default() } else { SharedSeries::new(candles.clone()) });
        let th = trace.map(|c| TraceSink::open(c, name));
        let strategy = RhaiStrategy::new_traced(
            &path,
            name,
            params,
            None,
            &tfs,
            200,
            market.series.clone(),
            &toml::value::Table::new(),
            th.clone(),
        )
        .unwrap();
        let mut session = Session::new(market, streaming, false);
        session.add_asset(name, Box::new(strategy), &tfs, PaperTrader::new(0.0, 2.0, 300));
        if let Some(h) = &th {
            session.attach_trace(name, h.clone());
        }
        if streaming {
            session::push_sorted(&mut session, &candles);
        } else {
            for c in &candles {
                assert!(session.push(c).is_empty(), "events come back only with record_events");
            }
        }
        let (_, pt) = session.finish().pop().unwrap();
        Run {
            json: pt.render_json("trace test"),
            trades: pt.trades.len(),
            stats: th.map(|h| h.finish()),
        }
    }

    fn records(dir: &Path, name: &str) -> Vec<J> {
        let text = std::fs::read_to_string(dir.join(TraceConfig::file_name(name))).unwrap();
        text.lines().map(|l| serde_json::from_str(l).unwrap()).collect()
    }

    #[test]
    fn trace_on_and_off_book_identical_trades() {
        let p = crate::params::Params::new();
        let off = run("TR_ID", 6, &p, None, false);
        assert!(off.trades > 5, "the fixture must trade to prove anything, got {}", off.trades);
        for detail in [Detail::Basic, Detail::Full] {
            let d = TempDir::new().unwrap();
            let c = tcfg(d.path(), 1, 5, detail);
            let on = run("TR_ID", 6, &p, Some(&c), false);
            assert!(on.stats.as_ref().unwrap().records > 100);
            assert!(on.json == off.json, "batch, {detail:?}: traced report differs");

            let d2 = TempDir::new().unwrap();
            let c2 = tcfg(d2.path(), 1, 5, detail);
            let st = run("TR_ID", 6, &p, Some(&c2), true);
            assert!(st.json == off.json, "streaming, {detail:?}: traced report differs");
            assert_eq!(
                std::fs::read(d.path().join(TraceConfig::file_name("TR_ID"))).unwrap().len(),
                std::fs::read(d2.path().join(TraceConfig::file_name("TR_ID"))).unwrap().len(),
                "batch and streaming traces carry the same records"
            );
        }
    }

    #[test]
    fn trace_records_levels_and_sweeps() {
        let p = crate::params::Params::new();
        let d = TempDir::new().unwrap();
        let c = tcfg(d.path(), 1, 4, Detail::Full);
        run("TR_REC", 4, &p, Some(&c), false);
        let recs = records(d.path(), "TR_REC");
        let mut last_b = i64::MIN;
        for (i, r) in recs.iter().enumerate() {
            let b = r["b"].as_i64().unwrap();
            assert!(b >= last_b, "b went backwards at record {i}");
            last_b = b;
            assert_eq!(r["q"].as_i64().unwrap(), i as i64, "q is the line number");
            for key in ["k", "n", "t", "tf", "ph", "run", "v"] {
                assert!(r.get(key).is_some(), "record {i} lacks {key}");
            }
        }
        let kinds: std::collections::BTreeSet<&str> = recs.iter().map(|r| r["k"].as_str().unwrap()).collect();
        for k in [
            "snap.levels", "snap.dev", "snap.script", "lv.birth", "lv.merge", "lv.expire", "lv.prune",
            "lv.refresh", "sw.cross", "sw.dev", "sw.done", "sw.final", "hook", "st.break",
            "fvg.new", "fvg.status", "cx.draw", "cx.day", "adm.result", "book.entry_placed",
            "t.sweep", "t.emit", "t.admit",
        ] {
            assert!(kinds.contains(k), "no {k} record; kinds: {kinds:?}");
        }
        // Lifted keys and run formats.
        let sw = recs.iter().find(|r| r["k"] == "t.sweep").unwrap();
        assert_eq!(sw["o"], "pass");
        assert_eq!(sw["p"], "L");
        assert_eq!(sw["cmp"][0]["op"], ">=");
        assert!(sw["v"].get("o").is_none() && sw["v"].get("cmp").is_none());
        assert!(sw["run"].as_str().unwrap().starts_with("S0."));
        let em = recs.iter().find(|r| r["k"] == "t.emit").unwrap();
        assert!(em["v"]["nothing"].is_null(), "NaN serializes as null");
        assert_eq!(em["ph"], "emit");
        let adm = recs.iter().find(|r| r["k"] == "adm.result").unwrap();
        assert_eq!(adm["ph"], "admit");
        assert!(adm["run"].as_str().unwrap().starts_with("Ot"));
        let fin = recs.iter().find(|r| r["k"] == "sw.final").unwrap();
        let run_id = fin["run"].as_str().unwrap();
        assert!(recs.iter().any(|r| r["k"] == "sw.cross" && r["run"] == run_id), "a final's crossing is traced under the same run");
        let birth = recs.iter().find(|r| r["k"] == "lv.birth" && r["v"]["source"] == "pdh");
        if let Some(b) = birth {
            assert_eq!(b["n"], "period");
            assert_eq!(b["v"]["merge_checked"], false);
        }
        assert!(recs.iter().any(|r| r["k"].as_str().unwrap().starts_with("book.") && r["ph"] == "book"));
    }

    #[test]
    fn trace_window_excludes_warmup() {
        let p = crate::params::Params::new();
        let d = TempDir::new().unwrap();
        let c = tcfg(d.path(), 2, 3, Detail::Basic);
        run("TR_WIN", 4, &p, Some(&c), false);
        let recs = records(d.path(), "TR_WIN");
        assert_eq!(recs[0]["k"], "snap.levels", "the trace opens with a snapshot");
        assert_eq!(recs[0]["b"].as_i64().unwrap(), c.from);
        assert!(recs.iter().all(|r| {
            let b = r["b"].as_i64().unwrap();
            b >= c.from && b < c.to
        }));
        assert!(!recs[0]["v"]["levels"].as_array().unwrap().is_empty(), "warmup state shows in the first snapshot");
    }

    #[test]
    fn trace_io_failure_does_not_abort() {
        let p = crate::params::Params::new();
        let off = run("TR_IO", 3, &p, None, false);
        let d = TempDir::new().unwrap();
        let blocker = d.path().join("a-file");
        std::fs::write(&blocker, "x").unwrap();
        let c = tcfg(&blocker.join("trace"), 0, 3, Detail::Full);
        let on = run("TR_IO", 3, &p, Some(&c), false);
        let st = on.stats.unwrap();
        assert!(st.failed);
        assert_eq!(st.records, 0);
        assert!(on.json == off.json);
    }

    #[test]
    fn tracing_is_false_without_flag() {
        let _ = crate::params::register_knobs(RHAI_KNOBS);
        let script = r#"
            fn init(cfg) { #{ at_init: tracing(), cfg_trace: cfg.trace, per_bar: false, snaps: 0 } }
            fn on_candle(c) { if tracing() { this.per_bar = true; } [] }
            fn on_trace_snapshot(ts) { this.snaps += 1; }
        "#;
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("s.rhai");
        std::fs::write(&path, script).unwrap();
        let state = |trace: Option<TraceHandle>, name: &str| {
            let aid = asset_id(name);
            let mut s = RhaiStrategy::new_traced(
                &path, name, &crate::params::Params::new(), None, &[], 10, HashMap::new(),
                &toml::value::Table::new(), trace.clone(),
            )
            .unwrap();
            for c in bars(aid, 0, 3 * DAY) {
                if let Some(t) = &trace {
                    t.set_bar(&c);
                }
                s.on_candle(&c);
            }
            let st = s.state.borrow();
            let m = st.read_lock::<Map>().unwrap();
            (
                m["at_init"].as_bool().unwrap(),
                m["cfg_trace"].as_bool().unwrap(),
                m["per_bar"].as_bool().unwrap(),
                m["snaps"].as_int().unwrap(),
            )
        };
        assert_eq!(state(None, "TR_FLAG_OFF"), (false, false, false, 0));
        let d = TempDir::new().unwrap();
        let c = tcfg(d.path(), 1, 2, Detail::Basic);
        let (at_init, cfg_trace, per_bar, snaps) = state(Some(TraceSink::open(&c, "TR_FLAG_ON")), "TR_FLAG_ON");
        assert!(at_init && cfg_trace && per_bar);
        assert_eq!(snaps, 1, "one snapshot: the first in-window bar, nothing at the window-end midnight");
    }

    #[test]
    fn trace_epoch_advances_on_rebuild_and_a_snapshot_follows() {
        let _ = crate::params::register_knobs(RHAI_KNOBS);
        let mut p = crate::params::Params::new();
        p.set("rebuild_from_scratch_days", crate::params::Value::F64(32.0));
        p.set("rebuild_interval_hours", crate::params::Value::F64(168.0));
        let off = run("TR_RB", 56, &p, None, false);
        let d = TempDir::new().unwrap();
        let c = tcfg(d.path(), 33, 50, Detail::Basic);
        let on = run("TR_RB", 56, &p, Some(&c), false);
        assert!(on.json == off.json, "a traced rebuilding run books the same trades");

        let recs = records(d.path(), "TR_RB");
        let rb: Vec<usize> = recs.iter().enumerate().filter(|(_, r)| r["k"] == "lv.rebuild").map(|(i, _)| i).collect();
        assert!(rb.len() >= 2, "17 traced days at a weekly cadence rebuild at least twice, got {}", rb.len());
        let mut last_epoch = None;
        for &i in &rb {
            let r = &recs[i];
            let (from, to) = (r["v"]["epoch_from"].as_i64().unwrap(), r["v"]["epoch_to"].as_i64().unwrap());
            assert_eq!(to, from + 1);
            if let Some(prev) = last_epoch {
                assert_eq!(from, prev, "epochs are consecutive");
            }
            last_epoch = Some(to);
            assert_eq!(r["ph"], "rebuild");
            assert_eq!(recs[i + 1]["k"], "snap.levels");
            assert_eq!(recs[i + 1]["v"]["epoch"].as_i64().unwrap(), to);
            assert_eq!(recs[i + 2]["k"], "snap.dev");
            // Level and sweep runs after the rebuild carry the new epoch.
            if let Some(next) = recs[i + 1..]
                .iter()
                .take_while(|x| x["k"] != "lv.rebuild")
                .find(|x| x["k"] == "lv.birth")
            {
                assert!(next["run"].as_str().unwrap().starts_with(&format!("L{to}.")));
            }
        }
    }
}

/// The scanner's level queries read one timeframe's view; without a
/// timeframe they read the base timeframe's, which holds every list.
#[cfg(test)]
mod scanner_api_tests {
    use super::*;

    const CFG: &str = r#"#{
        primitives: #{ atr_period: 3, swing_lookback: 1, fvg_min_gap_pct: 0, structure_min_displacement_atr: 0 },
        significance: #{ base: #{ swing_high: 1 } },
        levels: #{ cluster_atr_tolerance: 0.5, decay_candles: 500 },
        sweep: #{ noise_atr: 0, max_multi_candle: 3 },
        fvg: #{ cap: 500 },
    }"#;

    #[test]
    fn level_queries_take_a_timeframe_view_and_default_to_the_base() {
        let mut engine = Engine::new();
        register_scanner_api(&mut engine);
        let script = format!(
            r#"
            let s = scanner({CFG});
            let a = s.add_level(105.0, "BSL", "swing_high", "15m", 0, 1, 0.0);
            let b = s.add_level(103.0, "BSL", "swing_high", "1m", 0, 1, 0.0);
            #{{ base: s.nearest_above(100.0), m15: s.nearest_above(100.0, "15m"),
                below15: s.nearest_below(110.0, "15m"),
                lv: s.level(a), lb: s.level(b),
                live15: s.is_live(b, "15m"), live1: s.is_live(b, "1m"), a1: s.is_live(a, "1m"),
                t15: s.find_target("bull", 100.0, 99.0, 2.0, 0.0, "15m"),
                tb: s.find_target("bull", 100.0, 99.0, 2.0, 0.0),
                n15: s.levels_beyond("BSL", 100.0, 0.0, "15m").len(),
                nb: s.levels_beyond("BSL", 100.0, 0.0).len() }}
            "#
        );
        let r: Map = engine.eval(&script).unwrap();
        let f = |k: &str| r[k].as_float().unwrap();
        assert_eq!(f("base"), 103.0, "the base view reads the 1m list");
        assert_eq!(f("m15"), 105.0, "the 15m view does not");
        assert!(r["below15"].is_unit(), "both levels are buy-side");
        let lv = r["lv"].clone().cast::<Map>();
        assert_eq!(lv["list"].clone().into_string().unwrap(), "15m");
        assert_eq!(lv["status"].clone().into_string().unwrap(), "active");
        assert!(lv["swept_on"].clone().cast::<Array>().is_empty());
        assert_eq!(r["lb"].clone().cast::<Map>()["list"].clone().into_string().unwrap(), "1m");
        assert!(!r["live15"].as_bool().unwrap());
        assert!(r["live1"].as_bool().unwrap());
        assert!(r["a1"].as_bool().unwrap(), "a 1m bar reads the 15m list");
        assert_eq!(r["t15"].clone().cast::<Map>()["price"].as_float().unwrap(), 105.0);
        assert_eq!(r["tb"].clone().cast::<Map>()["price"].as_float().unwrap(), 103.0);
        assert_eq!(r["n15"].as_int().unwrap(), 1);
        assert_eq!(r["nb"].as_int().unwrap(), 2);
    }

    #[test]
    fn a_sweep_names_its_timeframe_and_the_level_list() {
        let engine = Engine::new();
        let m: Map = engine.eval(CFG).unwrap();
        let cfg: ScannerCfg = rhai::serde::from_dynamic(&Dynamic::from_map(m)).unwrap();
        let mut sc = Scanner::new(cfg);
        let (m1, m15) = (tf_id("1m"), tf_id("15m"));
        let id = sc.add_level_named(105.0, Side::Bsl, "swing_high", m15, 0, 1, 0.0);
        let bar = |min: i64, high: f64| Candle {
            asset: 0,
            timeframe: m1,
            timestamp: chrono::DateTime::from_timestamp(min * 60, 0).unwrap().naive_utc(),
            open: 100.0,
            high,
            low: 99.0,
            close: 100.0,
            volume: 0.0,
            complete: true,
        };
        sc.process(&bar(1, 106.0));
        let ev = sc.process(&bar(2, 101.0));
        let sw = ev.sweeps.iter().find(|s| s.level_id == id).expect("a 1m sweep");
        let m = sweep_map(sw);
        assert_eq!(m["tf"].clone().into_string().unwrap(), "1m");
        assert_eq!(m["level_tf"].clone().into_string().unwrap(), "15m");
        assert_eq!(m["level_list"].clone().into_string().unwrap(), "15m");
    }
}
