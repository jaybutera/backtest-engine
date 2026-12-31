//! Native market-structure services a script strategy can subscribe to
//! instead of scanning every bar itself.
//!
//! A [`Scanner`] owns the per-bar bookkeeping that is the same for every
//! liquidity-style strategy and is all parameterized by the strategy: a
//! registry of price levels (cluster-merged, decaying, retest-refreshed), a
//! sweep detector over that registry, a fair-value-gap tracker with
//! mitigation and inversion, session / previous-period levels, swing /
//! gap / structure-break primitives with de-duplication, equal-high /
//! equal-low clustering, a ranked "draw on liquidity" map and a UTC day
//! aggregator. Nothing here decides what to trade: the services produce
//! events (sweeps, structure breaks, day rolls) and answer queries
//! (nearest level, first gap after a time, draw-map targets), and the
//! strategy composes them.
//!
//! Every table a service uses (source significance, timeframe multipliers,
//! session hours, caps, cadences) comes from [`ScannerCfg`], which a script
//! builds as a map. The defaults in this file are only fallbacks; a
//! strategy that relies on a value states it.
//!
//! The per-candle order is fixed and documented on [`Scanner::process`];
//! the strategy's hooks run at the two points marked there.

use std::collections::{HashMap, HashSet, VecDeque};

use rustc_hash::FxHashMap;
use serde::Deserialize;

use crate::models::{tf_id, tf_name, Candle, Direction};
use crate::structure::{BarZones, MsEvent, MsPoint, Structure, StructureCfg};
use crate::trace::{cmp_row, TraceHandle, TraceSink};
use serde_json::{json, Value};

/// Numbers as a script writes them: an integer where a float is expected
/// (or the reverse) is accepted, since Rhai literals and TOML values do
/// not distinguish `5` from `5.0` on purpose.
mod lenient {
    use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
    use std::collections::HashMap;
    use std::fmt;

    struct Num;
    impl<'de> Visitor<'de> for Num {
        type Value = f64;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a number")
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<f64, E> {
            Ok(v as f64)
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<f64, E> {
            Ok(v as f64)
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<f64, E> {
            Ok(v)
        }
    }
    pub fn f64<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        d.deserialize_any(Num)
    }
    pub fn i64<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        d.deserialize_any(Num).map(|v| v as i64)
    }
    struct MapF64;
    impl<'de> Visitor<'de> for MapF64 {
        type Value = HashMap<String, f64>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a map of numbers")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Self::Value, A::Error> {
            let mut out = HashMap::new();
            while let Some(k) = m.next_key::<String>()? {
                let v: f64 = m.next_value_seed(F64Seed)?;
                out.insert(k, v);
            }
            Ok(out)
        }
    }
    struct F64Seed;
    impl<'de> de::DeserializeSeed<'de> for F64Seed {
        type Value = f64;
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<f64, D::Error> {
            d.deserialize_any(Num)
        }
    }
    pub fn map_f64<'de, D: Deserializer<'de>>(d: D) -> Result<HashMap<String, f64>, D::Error> {
        d.deserialize_map(MapF64)
    }
    struct PairsVisitor;
    impl<'de> Visitor<'de> for PairsVisitor {
        type Value = Vec<(i64, f64)>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a list of [threshold, value] pairs")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some(pair) = seq.next_element_seed(PairSeed)? {
                out.push(pair);
            }
            Ok(out)
        }
    }
    struct PairSeed;
    impl<'de> de::DeserializeSeed<'de> for PairSeed {
        type Value = (i64, f64);
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = (i64, f64);
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("[threshold, value]")
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                    let a: f64 = seq
                        .next_element_seed(F64Seed)?
                        .ok_or_else(|| de::Error::custom("missing threshold"))?;
                    let b: f64 = seq
                        .next_element_seed(F64Seed)?
                        .ok_or_else(|| de::Error::custom("missing value"))?;
                    Ok((a as i64, b))
                }
            }
            d.deserialize_seq(V)
        }
    }
    pub fn pairs<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<(i64, f64)>, D::Error> {
        d.deserialize_seq(PairsVisitor)
    }
}

// ─── Configuration ──────────────────────────────────────────────────────────

fn d_one() -> f64 {
    1.0
}
fn d_true() -> bool {
    true
}
fn d_10() -> i64 {
    10
}
fn d_50() -> i64 {
    50
}
fn d_2000() -> i64 {
    2000
}
fn d_500() -> i64 {
    500
}
fn d_240() -> i64 {
    240
}
fn d_5000() -> i64 {
    5000
}
fn d_15() -> i64 {
    15
}
fn d_base_tf() -> String {
    "1m".to_string()
}

/// How a level's significance is derived from its source, timeframe and
/// touch count: `base[source] * tf_mult[tf] (if source in tf_scaled) +
/// touch_bonus`.
#[derive(Clone, Debug, Deserialize, Default)]
pub struct SignificanceCfg {
    /// Base score per source name; unknown sources take `default`.
    #[serde(default, deserialize_with = "lenient::map_f64")]
    pub base: HashMap<String, f64>,
    #[serde(default = "d_one", deserialize_with = "lenient::f64")]
    pub default_score: f64,
    /// Sources whose base score is multiplied by the timeframe multiplier.
    #[serde(default)]
    pub tf_scaled: Vec<String>,
    /// Multiplier per timeframe name for `tf_scaled` sources (default 1).
    #[serde(default, deserialize_with = "lenient::map_f64")]
    pub tf_mult: HashMap<String, f64>,
    /// `[[touch, bonus], ...]`: the bonus of the highest threshold ≤ touch.
    #[serde(default, deserialize_with = "lenient::pairs")]
    pub touch_bonus: Vec<(i64, f64)>,
}

/// Registry behavior.
#[derive(Clone, Debug, Deserialize)]
pub struct LevelsCfg {
    /// Levels of one side within `atr * cluster_atr_tolerance` merge.
    #[serde(deserialize_with = "lenient::f64")]
    pub cluster_atr_tolerance: f64,
    /// A level expires once its decay counter reaches this (kept in single
    /// precision, as a counter of base bars).
    #[serde(deserialize_with = "lenient::f64")]
    pub decay_candles: f64,
    /// Levels at or above `sig_decay_min_sig` decay this many times slower.
    #[serde(default = "d_one", deserialize_with = "lenient::f64")]
    pub sig_decay_mult: f64,
    #[serde(default, deserialize_with = "lenient::f64")]
    pub sig_decay_min_sig: f64,
    /// A bar closing within `atr * refresh_atr` of a level without crossing
    /// it resets the level's decay. 0 disables.
    #[serde(default, deserialize_with = "lenient::f64")]
    pub refresh_atr: f64,
    /// Decay ticks once every this many base bars.
    #[serde(default = "d_10", deserialize_with = "lenient::i64")]
    pub decay_every: i64,
    /// Non-active levels are dropped every this many base bars.
    #[serde(default = "d_50", deserialize_with = "lenient::i64")]
    pub prune_every: i64,
    /// Minutes per timeframe name (default 1). A level of timeframe X gains
    /// `tf_minutes[base] / tf_minutes[X]` decay per tick, so `decay_candles`
    /// reads as base bars for a base-timeframe level whatever the base is.
    #[serde(default, deserialize_with = "lenient::map_f64")]
    pub tf_minutes: HashMap<String, f64>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct SweepCfg {
    /// A bar must exceed the level by `atr * noise_atr` to count as crossing.
    #[serde(deserialize_with = "lenient::f64")]
    pub noise_atr: f64,
    /// A crossing that persists this many bars finalizes as a sweep.
    #[serde(deserialize_with = "lenient::i64")]
    pub max_multi_candle: i64,
    /// Levels below this significance are never swept.
    #[serde(default, deserialize_with = "lenient::f64")]
    pub min_level_sig: f64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PrimitivesCfg {
    #[serde(deserialize_with = "lenient::i64")]
    pub atr_period: i64,
    /// Bars on each side a swing must dominate.
    #[serde(deserialize_with = "lenient::i64")]
    pub swing_lookback: i64,
    /// Minimum gap as a fraction of the middle bar's range.
    #[serde(deserialize_with = "lenient::f64")]
    pub fvg_min_gap_pct: f64,
    /// A close must clear the latest swing by `atr * structure_min_displacement_atr`.
    #[serde(deserialize_with = "lenient::f64")]
    pub structure_min_displacement_atr: f64,
    /// Signals kept before the oldest are dropped and the de-dup indexes rebuilt.
    #[serde(default = "d_2000", deserialize_with = "lenient::i64")]
    pub signals_cap: i64,
    /// Source names given to swing-high / swing-low levels.
    #[serde(default = "d_swing_high")]
    pub swing_high_source: String,
    #[serde(default = "d_swing_low")]
    pub swing_low_source: String,
}
fn d_swing_high() -> String {
    "swing_high".into()
}
fn d_swing_low() -> String {
    "swing_low".into()
}

#[derive(Clone, Debug, Deserialize)]
pub struct SessionSpec {
    pub name: String,
    #[serde(deserialize_with = "lenient::i64")]
    pub start_hour: i64,
    #[serde(deserialize_with = "lenient::i64")]
    pub end_hour: i64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OpenMark {
    #[serde(deserialize_with = "lenient::i64")]
    pub hour: i64,
    #[serde(deserialize_with = "lenient::i64")]
    pub minute: i64,
    pub source: String,
}

/// Session and previous-period levels, on a fixed-offset clock.
#[derive(Clone, Debug, Deserialize, Default)]
pub struct SessionsCfg {
    #[serde(default)]
    pub enabled: bool,
    /// Seconds added to UTC to get the session clock.
    #[serde(default, deserialize_with = "lenient::i64")]
    pub tz_offset_secs: i64,
    #[serde(default)]
    pub sessions: Vec<SessionSpec>,
    /// The first bar at or after `hour:minute` of each day marks its open.
    #[serde(default)]
    pub open_marks: Vec<OpenMark>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct EqualLevelsCfg {
    #[serde(default)]
    pub enabled: bool,
    /// Highs/lows kept for clustering.
    #[serde(default = "d_500", deserialize_with = "lenient::i64")]
    pub window: i64,
    /// Scan cadence in base bars.
    #[serde(default = "d_240", deserialize_with = "lenient::i64")]
    pub every: i64,
    /// Touches a cluster needs.
    #[serde(default = "d_10", deserialize_with = "lenient::i64")]
    pub min_count: i64,
    /// Clusters closer than `atr * min_dist_atr` to the close are skipped.
    #[serde(default = "d_one", deserialize_with = "lenient::f64")]
    pub min_dist_atr: f64,
    #[serde(default = "d_5000", deserialize_with = "lenient::i64")]
    pub emitted_cap: i64,
    #[serde(default = "d_eqh")]
    pub high_source: String,
    #[serde(default = "d_eql")]
    pub low_source: String,
}
fn d_eqh() -> String {
    "equal_highs".into()
}
fn d_eql() -> String {
    "equal_lows".into()
}

#[derive(Clone, Debug, Deserialize)]
pub struct FvgCfg {
    /// Active gaps per kind (regular / inverted) before the oldest are filled.
    #[serde(default = "d_500", deserialize_with = "lenient::i64")]
    pub cap: i64,
    /// How many extra to fill past the cap so capping is not per-bar work.
    #[serde(default = "d_50", deserialize_with = "lenient::i64")]
    pub cap_overshoot: i64,
    /// A new gap that touches an unmitigated gap of the same timeframe and
    /// direction (edges within `merge_tol_atr` ATRs of that timeframe)
    /// extends it instead of standing alone: stacked gaps are one zone.
    #[serde(default = "d_true")]
    pub merge: bool,
    #[serde(default = "d_merge_tol", deserialize_with = "lenient::f64")]
    pub merge_tol_atr: f64,
    /// Build bear gaps with their edges the right way round: near = the gap
    /// bottom (c3.high, the side a retrace from below reaches first), far =
    /// the top (c1.low). Off (the default) keeps the historical construction,
    /// which gave bear gaps the bull edge order (near = top, far = bottom):
    /// bear entries rested at the far side of the gap and a bear gap counted
    /// as inverted on the first body into its bottom. The bear IFVG spawned
    /// from an inverted bull gap is mirrored the same way. Off is
    /// byte-identical to the engine before this knob.
    #[serde(default)]
    pub mirrored_bear_edges: bool,
}
fn d_merge_tol() -> f64 {
    0.05
}

/// The ranked draw-on-liquidity map.
#[derive(Clone, Debug, Deserialize)]
pub struct DrawCfg {
    #[serde(default)]
    pub enabled: bool,
    /// Rebuild every this many candles on the base timeframe, and on any
    /// bar that finalizes a sweep.
    #[serde(default = "d_15", deserialize_with = "lenient::i64")]
    pub every: i64,
    /// Candidates farther than `atr * dist_cap_atr` are ignored.
    #[serde(deserialize_with = "lenient::f64")]
    pub dist_cap_atr: f64,
    /// Sweeps younger than this (seconds) with magnitude ≥ `boost_min_magnitude`
    /// boost targets in their direction by `boost`.
    #[serde(deserialize_with = "lenient::i64")]
    pub sweep_window_secs: i64,
    #[serde(deserialize_with = "lenient::f64")]
    pub boost_min_magnitude: f64,
    #[serde(deserialize_with = "lenient::f64")]
    pub boost: f64,
    /// Levels of one source within `atr * quantum_atr` are one candidate.
    #[serde(deserialize_with = "lenient::f64")]
    pub quantum_atr: f64,
    /// Sources eligible as targets, with their draw significance.
    #[serde(deserialize_with = "lenient::map_f64")]
    pub sources: HashMap<String, f64>,
    /// Gap midpoints eligible as targets, significance per timeframe name.
    #[serde(default, deserialize_with = "lenient::map_f64")]
    pub fvg_sig: HashMap<String, f64>,
    /// Only candidates at or above this significance compete for the top slot.
    #[serde(deserialize_with = "lenient::f64")]
    pub top_min_sig: f64,
    /// Two nearest candidates closer than this (in ATR) tie on weighted significance.
    #[serde(deserialize_with = "lenient::f64")]
    pub tie_atr: f64,
    /// The incumbent top keeps its slot unless a challenger beats it by this factor.
    #[serde(deserialize_with = "lenient::f64")]
    pub hysteresis: f64,
    #[serde(deserialize_with = "lenient::f64")]
    pub hysteresis_tol_atr: f64,
    #[serde(deserialize_with = "lenient::i64")]
    pub keep: i64,
    /// With the first `one_sided_n` targets all one direction, the first
    /// opposing target is spliced into slot `one_sided_n - 1`.
    #[serde(deserialize_with = "lenient::i64")]
    pub one_sided_n: i64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ScannerCfg {
    #[serde(default = "d_base_tf")]
    pub base_tf: String,
    pub primitives: PrimitivesCfg,
    pub significance: SignificanceCfg,
    pub levels: LevelsCfg,
    pub sweep: SweepCfg,
    #[serde(default)]
    pub sessions: SessionsCfg,
    pub equal_levels: Option<EqualLevelsCfg>,
    pub fvg: FvgCfg,
    pub draw: Option<DrawCfg>,
    /// Track UTC days and report each completed one.
    #[serde(default = "d_true")]
    pub day_tracker: bool,
    /// Market-structure tiers (STH/ITH/LTH and lows). On by default; labels
    /// only, nothing reads them unless the strategy asks.
    #[serde(default)]
    pub structure: StructureCfg,
}

// ─── Sources ────────────────────────────────────────────────────────────────

/// A level source name interned to a small id, with the per-source facts
/// every service needs resolved once.
#[derive(Clone, Debug)]
struct SourceInfo {
    name: String,
    base: f64,
    tf_scaled: bool,
    draw_sig: Option<f64>,
}

#[derive(Clone, Default)]
struct Sources {
    infos: Vec<SourceInfo>,
    by_name: HashMap<String, u16>,
}

impl Sources {
    fn intern(&mut self, name: &str, cfg: &ScannerCfg) -> u16 {
        if let Some(&i) = self.by_name.get(name) {
            return i;
        }
        let s = &cfg.significance;
        let info = SourceInfo {
            name: name.to_string(),
            base: s.base.get(name).copied().unwrap_or(s.default_score),
            tf_scaled: s.tf_scaled.iter().any(|x| x == name),
            draw_sig: cfg.draw.as_ref().and_then(|d| d.sources.get(name).copied()),
        };
        let id = self.infos.len() as u16;
        self.infos.push(info);
        self.by_name.insert(name.to_string(), id);
        id
    }
}

// ─── Levels ─────────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// Buy-side liquidity: a level above price.
    Bsl,
    /// Sell-side liquidity: a level below price.
    Ssl,
}

impl Side {
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Bsl => "BSL",
            Side::Ssl => "SSL",
        }
    }
    pub fn parse(s: &str) -> Option<Side> {
        match s {
            "BSL" | "bsl" => Some(Side::Bsl),
            "SSL" | "ssl" => Some(Side::Ssl),
            _ => None,
        }
    }
}

/// The registry list a level lives in.
///
/// A level is born into the list of the candle timeframe that produced it
/// (a 15m swing into the 15m list, a previous-day high into 1D). Session-clock
/// levels (session extremes, open marks) belong to no candle timeframe and
/// share one session list. A bar on timeframe T reads its own list, every
/// list of a longer timeframe, and the session list; it never reads a list of
/// a shorter timeframe. See [`Scanner`] for the dedup and sweep rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LevelList {
    Tf(u16),
    Session,
}

impl LevelList {
    pub fn name(self) -> String {
        match self {
            LevelList::Tf(tf) => tf_name(tf).to_string(),
            LevelList::Session => "session".to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// In its list and readable by every view that has not swept it.
    Active,
    /// Swept in every view that reads it; dropped at the next prune.
    Spent,
    /// Decayed out; dropped at the next prune.
    Expired,
    /// Taken over by a longer-timeframe level within tolerance; dropped at
    /// the next prune.
    Absorbed,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Active => "active",
            Status::Spent => "spent",
            Status::Expired => "expired",
            Status::Absorbed => "absorbed",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Level {
    pub id: i64,
    pub price: f64,
    pub side: Side,
    source: u16,
    /// The timeframe the level's significance and decay are read for: the
    /// producing bar's timeframe (the base timeframe for session levels).
    pub tf: u16,
    pub list: LevelList,
    /// When the level formed (a swing's pivot bar, a period's boundary).
    pub ts: i64,
    /// When the level became known: the close of the bar whose processing
    /// produced it, or the boundary instant for session and period levels,
    /// whose price is final the moment the boundary passes. A bar that opened
    /// before this cannot sweep the level.
    pub born: i64,
    pub touch: i64,
    pub status: Status,
    decay: f32,
    pub last_touch: i64,
    pub sig: f64,
    /// Developing sweeps (across timeframes) on this level.
    developing: i64,
    /// Timeframes whose view has swept this level. Each timeframe sweeps a
    /// level once; the others keep reading it.
    swept_on: Vec<u16>,
}

impl Level {
    /// Whether `tf`'s view has already swept this level.
    pub fn swept_on(&self, tf: u16) -> bool {
        self.swept_on.contains(&tf)
    }

    /// The timeframes that have swept this level, in the order they did.
    pub fn swept_tfs(&self) -> &[u16] {
        &self.swept_on
    }

    /// Active, and not yet swept by `tf`'s view. Whether `tf` reads the
    /// level's list at all is the caller's question.
    fn live_for(&self, tf: u16) -> bool {
        self.status == Status::Active && !self.swept_on.contains(&tf)
    }
}

/// One list of the registry, ids ascending (ids come from one counter and a
/// list only appends and prunes).
#[derive(Clone)]
struct ListStore {
    list: LevelList,
    /// Length of the list's timeframe in seconds; `i64::MAX` for the session
    /// list, which every view reads.
    span: i64,
    levels: Vec<Level>,
}

/// A finalized liquidity sweep: one timeframe's view of one level. The same
/// level can be swept once per timeframe that reads it, and each is its own
/// event; `tf` says which bar timeframe produced this one.
#[derive(Clone, Debug)]
pub struct Sweep {
    /// The timeframe of the bars that crossed and finalized the sweep.
    pub tf: u16,
    pub level_id: i64,
    pub level_tf: u16,
    pub level_list: LevelList,
    pub level_price: f64,
    pub level_source: String,
    pub level_sig: f64,
    pub level_side: Side,
    /// The direction price is expected to go after the sweep.
    pub dir: Direction,
    pub start_ts: i64,
    pub extreme_ts: i64,
    pub extreme_price: f64,
    pub magnitude_atr: f64,
    pub level_formed_at: i64,
}

/// A structure break: a close past the latest swing on a timeframe.
#[derive(Clone, Debug)]
pub struct Break {
    pub tf: u16,
    pub ts: i64,
    pub level: f64,
    pub dir: Direction,
}

#[derive(Clone, Debug)]
struct Developing {
    start_ts: i64,
    extreme_price: f64,
    extreme_ts: i64,
    count: i64,
    dir: Direction,
}

// ─── Signals (primitives) ───────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SignalKind {
    SwingHigh,
    SwingLow,
    Fvg,
    Break,
}

#[derive(Clone, Debug)]
struct Signal {
    kind: SignalKind,
    tf: u16,
    ts: i64,
    level: f64,
    level_end: f64,
    dir: Direction,
    gap_ts: i64,
    c1_stop: f64,
}

#[derive(Clone, Copy, Debug)]
struct LatestSwing {
    level: f64,
    ts: i64,
}

// ─── FVGs ───────────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FvgStatus {
    Unmitigated,
    Mitigated,
    Filled,
    Inverted,
}

impl FvgStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            FvgStatus::Unmitigated => "unmit",
            FvgStatus::Mitigated => "mit",
            FvgStatus::Filled => "filled",
            FvgStatus::Inverted => "inverted",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Fvg {
    pub id: i64,
    pub dir: Direction,
    pub tf: u16,
    pub ts: i64,
    /// The edge nearest the direction of travel (the entry edge).
    pub near: f64,
    pub far: f64,
    pub ce: f64,
    pub status: FvgStatus,
    pub is_inverted_kind: bool,
    /// The first candle's opposite extreme, for stops; none for inverted gaps.
    pub c1_stop: Option<f64>,    /// The 3-bar gaps this zone is made of, oldest first: one for a gap that
    /// never merged, more once stacked gaps merged into it. A strategy that
    /// wants to trade one specific gap reads these.
    pub pieces: Vec<FvgPiece>,
}

/// One 3-bar gap inside a (possibly merged) zone, with the same edge
/// orientation as its zone.
#[derive(Clone, Copy, Debug)]
pub struct FvgPiece {
    pub ts: i64,
    pub near: f64,
    pub far: f64,
    pub ce: f64,
    pub c1_stop: Option<f64>,
}

// ─── Draw map ───────────────────────────────────────────────────────────────

#[derive(Clone, Debug)]
pub struct DrawTarget {
    pub level_id: i64,
    pub price: f64,
    pub dir: Direction,
    pub distance_atr: f64,
    pub significance: f64,
    pub draw_score: f64,
}

#[derive(Clone, Debug)]
pub struct DrawMap {
    pub ts: i64,
    pub price: f64,
    pub atr: f64,
    pub targets: Vec<DrawTarget>,
}

/// A completed UTC day's aggregate.
#[derive(Clone, Copy, Debug)]
pub struct Day {
    pub day_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

/// What one bar produced, for the strategy's hooks.
#[derive(Clone, Debug, Default)]
pub struct BarEvents {
    pub atr: f64,
    pub sweeps: Vec<Sweep>,
    pub breaks: Vec<Break>,
    /// The UTC day that just completed, when the bar opened a new one.
    pub day_closed: Option<Day>,
    /// Whether the draw map is due a rebuild after the strategy's first hook.
    pub draw_due: bool,
    /// Market-structure promotions and takings on this bar's timeframe.
    pub structure: Vec<MsEvent>,
}

// ─── Session state ──────────────────────────────────────────────────────────

#[derive(Clone, Default)]
struct SessionState {
    current_date: Option<chrono::NaiveDate>,
    current_week: Option<u32>,
    current_month: Option<u32>,
    day_high: Option<f64>,
    day_low: Option<f64>,
    week_high: Option<f64>,
    week_low: Option<f64>,
    month_high: Option<f64>,
    month_low: Option<f64>,
    session_high: Vec<Option<f64>>,
    session_low: Vec<Option<f64>>,
    session_active: Vec<bool>,
    open_mark_date: Vec<Option<chrono::NaiveDate>>,
}

#[derive(Clone)]
struct EqState {
    count: i64,
    highs: VecDeque<f64>,
    lows: VecDeque<f64>,
    last_close: f64,
    emitted: HashSet<(bool, i64)>,
}

// ─── The scanner ────────────────────────────────────────────────────────────

/// All services, stepped once per candle. See the module docs.
///
/// # The level registry
///
/// Levels live in one list per candle timeframe plus one session list
/// ([`LevelList`]). The rules, for a bar on timeframe T:
///
/// - **Reads.** T's view is T's own list, every list of a longer timeframe,
///   and the session list. A 15m bar never sees a 1m level; a 1m bar sees
///   every list. Session levels sit in their own list rather than being
///   copied into every timeframe's: one level, one id, one touch and decay
///   state, with nothing to keep in step.
/// - **Birth guard.** A bar sweeps (and refreshes) only levels born at or
///   before its open. Same-timeframe levels satisfy this by construction; it
///   is what stops an HTF bar from sweeping a longer-or-equal level, or a
///   session level, with price action printed before the level existed.
/// - **Sweeps are per view.** Each timeframe's view sweeps a level at most
///   once ([`Level::swept_on`]). A 1m sweep of a 15m level is a 1m event and
///   leaves the level live for 5m, 15m and anything else that reads it; a
///   15m bar that later crosses it produces a separate 15m sweep. A level is
///   spent, and leaves its list at the next prune, once every timeframe that
///   reads it and has delivered a bar so far has swept it. For a 1m level
///   that is the first 1m sweep, as before.
/// - **Merging within a list** is the cluster merge: a new level of one side
///   within `atr * cluster_atr_tolerance` of an active level in the same list
///   adds its touches to that level.
/// - **Dedup across lists flows downwards only.** A new level within
///   tolerance of an active, longer-timeframe (or session) level that its own
///   timeframe has not swept is not created: its view already reads that
///   level, so the call returns the longer level's id and changes nothing
///   about it. A new longer-timeframe (or session) level takes over the
///   shorter lists' active levels within tolerance the same way: they are
///   marked absorbed and their open crossings dropped. Tolerance is always
///   the shorter timeframe's ATR times `cluster_atr_tolerance`; with no ATR
///   on that timeframe yet there is no dedup. A longer list is never changed
///   by a shorter timeframe's level.
/// - **Clock.** Decay, prune and the draw map's cadence count base bars, so
///   they run on wall time whatever set of timeframes is fed. A level of
///   timeframe X ages by `tf_minutes[base] / tf_minutes[X]` per tick.
#[derive(Clone)]
pub struct Scanner {
    cfg: ScannerCfg,
    base_tf: u16,
    sources: Sources,
    tf_mult: FxHashMap<u16, f64>,
    tf_minutes: FxHashMap<u16, f64>,
    fvg_sig: FxHashMap<u16, f64>,
    src_pdh: u16,
    src_pdl: u16,
    src_pwh: u16,
    src_pwl: u16,
    src_pmh: u16,
    src_pml: u16,
    src_session_high: u16,
    src_session_low: u16,
    src_swing_high: u16,
    src_swing_low: u16,
    src_eqh: u16,
    src_eql: u16,
    open_mark_src: Vec<u16>,
    tf_1d: u16,
    tf_1w: u16,
    tf_1mo: u16,

    rings: FxHashMap<u16, VecDeque<Candle>>,
    ring_cap: usize,
    atr_cache: FxHashMap<u16, f64>,
    candle_count: i64,

    /// The registry: one store per list, ascending by span (session last).
    lists: Vec<ListStore>,
    next_level_id: i64,
    developing: FxHashMap<(i64, u16), Developing>,
    /// Timeframes that have delivered a bar, as (span, tf), ascending.
    seen_tfs: Vec<(i64, u16)>,
    spans: FxHashMap<u16, i64>,
    /// Base candles processed: the clock for decay, pruning and draw cadence.
    base_count: i64,
    /// Close time of the bar being processed: the birth stamp of the levels
    /// it produces (and of levels a script adds from its hooks).
    bar_close: i64,

    signals: VecDeque<Signal>,
    swing_seen: HashSet<(u8, u16, i64)>,
    fvg_seen: HashSet<(u16, i64, bool)>,
    break_seen: HashSet<(u16, bool, u64)>,
    latest_sh: FxHashMap<u16, LatestSwing>,
    latest_sl: FxHashMap<u16, LatestSwing>,

    structure: Structure,
    last_structure: Vec<MsEvent>,
    /// When a bar (of any timeframe) first reached each gap's CE: gap id ->
    /// that bar's open time. The gap's own status only updates on bars of its
    /// timeframe; a candidate bar mitigates a gap if the first hit falls
    /// inside its own span (a 5m bar's 1m bars land first).
    ce_hit: FxHashMap<i64, i64>,

    sess: SessionState,
    eq: Option<EqState>,

    fvgs: Vec<Fvg>,
    fvg_active: Vec<usize>,
    fvg_by_tf: FxHashMap<u16, Vec<usize>>,

    recent_sweeps: Vec<Sweep>,
    draw_map: Option<DrawMap>,
    draw_top1: Option<(f64, Direction, f64)>,

    day_forming: Option<Day>,
    last_atr: f64,

    /// Timeframes the strategy wants a per-bar hook on even without events.
    pub wake: HashSet<u16>,
    /// Whether the strategy wants the book hook on bars with nothing closed.
    pub wake_book: bool,
    /// Decision-trace sink, when the run is traced. Read-only: nothing in
    /// the scanner branches on it except to decide whether to write.
    trace: Option<TraceHandle>,
    /// Set while a level is being added through the script API, so its
    /// `lv.birth` record names the script as the source.
    adding_from_script: bool,
}

fn dir_of_side(side: Side) -> Direction {
    match side {
        Side::Bsl => Direction::Bear,
        Side::Ssl => Direction::Bull,
    }
}

fn atr_of(b: &VecDeque<Candle>, period: i64) -> f64 {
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

fn secs(c: &Candle) -> i64 {
    c.timestamp.and_utc().timestamp()
}

/// A timeframe's length in seconds, from its name: `<n><unit>` with unit `m`,
/// `h`, `D`, `W` or `M` (a month counted as 30 days, which only has to order
/// it above a week). A name that does not parse counts as one minute, the
/// same fallback the engine's timeframe table uses.
pub fn tf_span_secs(tf: u16) -> i64 {
    let name = tf_name(tf);
    let split = name.find(|ch: char| !ch.is_ascii_digit()).unwrap_or(name.len());
    let n: i64 = name[..split].parse().unwrap_or(1).max(1);
    let unit = match &name[split..] {
        "m" => 60,
        "h" => 3_600,
        "D" | "d" => 86_400,
        "W" | "w" => 604_800,
        "M" => 2_592_000,
        _ => return 60,
    };
    n * unit
}

/// STs per timeframe and side a structure snapshot carries.
const SNAP_MS_ST: usize = 60;

/// Timeframe length in minutes, weeks and months included, for "higher
/// timeframe" comparisons.
fn tf_rank(tf: u16) -> i64 {
    static RANK: crate::models::TfMemo = crate::models::TfMemo::new(|tf| match tf_name(tf).as_ref() {
        "1W" => 10_080.0,
        "1M" => 43_200.0,
        other => crate::timeframe::tf_minutes_str(other) as f64,
    });
    RANK.get(tf) as i64
}

/// A structure point's stable trace id: timeframe, side, extreme bar.
fn ms_run(p: &MsPoint, t: &TraceSink) -> String {
    format!("M:{}:{}:{}", t.tf_name(p.tf), if p.high { "H" } else { "L" }, p.ts)
}

fn ms_point_json(p: &MsPoint, t: &TraceSink) -> Value {
    json!({
        "id": ms_run(p, t), "tf": t.tf_name(p.tf), "side": if p.high { "high" } else { "low" },
        "price": p.price, "ts": p.ts, "st_ts": p.st_confirmed_ts, "tier": p.tier,
        "label": p.tier_name(), "kind": p.kind.as_str(), "tier_ts": p.tier_ts,
        "htf": p.htf, "rebal": p.rebal, "taken_ts": p.taken_ts,
    })
}

impl Scanner {
    pub fn new(cfg: ScannerCfg) -> Self {
        let mut sources = Sources::default();
        let mut intern = |n: &str| sources.intern(n, &cfg);
        let src_pdh = intern("pdh");
        let src_pdl = intern("pdl");
        let src_pwh = intern("pwh");
        let src_pwl = intern("pwl");
        let src_pmh = intern("pmh");
        let src_pml = intern("pml");
        let src_session_high = intern("session_high");
        let src_session_low = intern("session_low");
        let src_swing_high = intern(&cfg.primitives.swing_high_source);
        let src_swing_low = intern(&cfg.primitives.swing_low_source);
        let (eqh, eql) = match &cfg.equal_levels {
            Some(e) => (e.high_source.clone(), e.low_source.clone()),
            None => (d_eqh(), d_eql()),
        };
        let src_eqh = intern(&eqh);
        let src_eql = intern(&eql);
        let open_mark_src: Vec<u16> = cfg
            .sessions
            .open_marks
            .iter()
            .map(|m| intern(&m.source))
            .collect();
        for name in cfg.significance.base.keys() {
            intern(name);
        }
        if let Some(d) = &cfg.draw {
            for name in d.sources.keys() {
                intern(name);
            }
        }

        let tf_mult = cfg
            .significance
            .tf_mult
            .iter()
            .map(|(k, v)| (tf_id(k), *v))
            .collect();
        let tf_minutes = cfg
            .levels
            .tf_minutes
            .iter()
            .map(|(k, v)| (tf_id(k), *v))
            .collect();
        let fvg_sig = cfg
            .draw
            .as_ref()
            .map(|d| d.fvg_sig.iter().map(|(k, v)| (tf_id(k), *v)).collect())
            .unwrap_or_default();
        let ring_cap = (cfg.primitives.atr_period.max(0) as usize + 2)
            .max(2 * cfg.primitives.swing_lookback.max(0) as usize + 2)
            .max(4);
        let n_sess = cfg.sessions.sessions.len();
        let n_marks = cfg.sessions.open_marks.len();
        let eq = cfg.equal_levels.as_ref().filter(|e| e.enabled).map(|_| EqState {
            count: 0,
            highs: VecDeque::new(),
            lows: VecDeque::new(),
            last_close: 0.0,
            emitted: HashSet::new(),
        });
        Self {
            base_tf: tf_id(&cfg.base_tf),
            sources,
            tf_mult,
            tf_minutes,
            fvg_sig,
            src_pdh,
            src_pdl,
            src_pwh,
            src_pwl,
            src_pmh,
            src_pml,
            src_session_high,
            src_session_low,
            src_swing_high,
            src_swing_low,
            src_eqh,
            src_eql,
            open_mark_src,
            tf_1d: tf_id("1D"),
            tf_1w: tf_id("1W"),
            tf_1mo: tf_id("1M"),
            rings: FxHashMap::default(),
            ring_cap,
            atr_cache: FxHashMap::default(),
            candle_count: 0,
            lists: Vec::new(),
            next_level_id: 0,
            developing: FxHashMap::default(),
            seen_tfs: Vec::new(),
            spans: FxHashMap::default(),
            base_count: 0,
            bar_close: i64::MIN,
            signals: VecDeque::new(),
            swing_seen: HashSet::new(),
            fvg_seen: HashSet::new(),
            break_seen: HashSet::new(),
            latest_sh: FxHashMap::default(),
            latest_sl: FxHashMap::default(),
            structure: Structure::new(cfg.structure.clone()),
            last_structure: Vec::new(),
            ce_hit: Default::default(),
            sess: SessionState {
                session_high: vec![None; n_sess],
                session_low: vec![None; n_sess],
                session_active: vec![false; n_sess],
                open_mark_date: vec![None; n_marks],
                ..Default::default()
            },
            eq,
            fvgs: Vec::new(),
            fvg_active: Vec::new(),
            fvg_by_tf: FxHashMap::default(),
            recent_sweeps: Vec::new(),
            draw_map: None,
            draw_top1: None,
            day_forming: None,
            last_atr: 0.0,
            wake: HashSet::new(),
            wake_book: false,
            trace: None,
            adding_from_script: false,
            cfg,
        }
    }

    pub fn cfg(&self) -> &ScannerCfg {
        &self.cfg
    }

    pub fn source_name(&self, id: u16) -> &str {
        &self.sources.infos[id as usize].name
    }

    pub fn source_name_owned(&self, l: &Level) -> String {
        self.source_name(l.source).to_string()
    }

    /// Intern a source name (for levels a strategy adds itself).
    pub fn source_id(&mut self, name: &str) -> u16 {
        self.sources.intern(name, &self.cfg)
    }

    /// The configured significance of a level.
    pub fn significance(&self, source: u16, tf: u16, touch: i64) -> f64 {
        let info = &self.sources.infos[source as usize];
        let mut s = info.base;
        if info.tf_scaled {
            s *= self.tf_mult.get(&tf).copied().unwrap_or(1.0);
        }
        let mut bonus = 0.0;
        let mut best = i64::MIN;
        for &(thr, b) in &self.cfg.significance.touch_bonus {
            if touch >= thr && thr > best {
                best = thr;
                bonus = b;
            }
        }
        s + bonus
    }

    pub fn significance_by_name(&mut self, source: &str, tf: u16, touch: i64) -> f64 {
        let id = self.source_id(source);
        self.significance(id, tf, touch)
    }

    // ── Registry ────────────────────────────────────────────────────────────

    /// A timeframe's span in seconds, memoized.
    fn span_of(&self, tf: u16) -> i64 {
        self.spans.get(&tf).copied().unwrap_or_else(|| tf_span_secs(tf))
    }

    fn list_span(&self, list: LevelList) -> i64 {
        match list {
            LevelList::Tf(tf) => self.span_of(tf),
            LevelList::Session => i64::MAX,
        }
    }

    /// The list a new level belongs to: the session list for session-clock
    /// sources, otherwise its timeframe's.
    fn list_for(&self, source: u16, tf: u16) -> LevelList {
        if source == self.src_session_high
            || source == self.src_session_low
            || self.open_mark_src.contains(&source)
        {
            LevelList::Session
        } else {
            LevelList::Tf(tf)
        }
    }

    /// The store index of `list`, created in span order when missing.
    fn store_index(&mut self, list: LevelList) -> usize {
        if let Some(i) = self.lists.iter().position(|s| s.list == list) {
            return i;
        }
        let span = self.list_span(list);
        let at = self
            .lists
            .iter()
            .position(|s| s.span > span)
            .unwrap_or(self.lists.len());
        self.lists.insert(
            at,
            ListStore {
                list,
                span,
                levels: Vec::new(),
            },
        );
        at
    }

    /// Whether a bar of span `view_span` reads store `si`.
    fn reads(&self, view_span: i64, si: usize) -> bool {
        self.lists[si].span >= view_span
    }

    /// Add a level to its list, born at the close of the bar being processed.
    /// See [`Scanner`] for the merge and cross-list dedup rules; returns the
    /// id the caller should hold (an existing level's, when it merged or was
    /// read through to a longer-timeframe level).
    #[allow(clippy::too_many_arguments)]
    pub fn add_level(
        &mut self,
        price: f64,
        side: Side,
        source: u16,
        tf: u16,
        ts: i64,
        touch: i64,
        atr: f64,
    ) -> i64 {
        let born = self.bar_close;
        self.add_level_born(price, side, source, tf, ts, born, touch, atr)
    }

    #[allow(clippy::too_many_arguments)]
    fn add_level_born(
        &mut self,
        price: f64,
        side: Side,
        source: u16,
        tf: u16,
        ts: i64,
        born: i64,
        touch: i64,
        atr: f64,
    ) -> i64 {
        let list = self.list_for(source, tf);
        let si = self.store_index(list);
        let span = self.lists[si].span;
        if atr > 0.0 {
            let tol = atr * self.cfg.levels.cluster_atr_tolerance;
            // Same list: the cluster merge.
            let hit = self.lists[si]
                .levels
                .iter()
                .position(|l| l.status == Status::Active && l.side == side && (l.price - price).abs() <= tol);
            if let Some(i) = hit {
                return self.merge_into(si, i, price, source, tf, touch, ts, tol);
            }
            // Longer lists, longest first (session first of all): this
            // timeframe's view already reads a level there, so the new one is
            // the same liquidity under the longer level's identity.
            if list != LevelList::Session {
                for oi in (0..self.lists.len()).rev() {
                    if self.lists[oi].span <= span {
                        continue;
                    }
                    let hit = self.lists[oi]
                        .levels
                        .iter()
                        .find(|l| l.live_for(tf) && l.side == side && (l.price - price).abs() <= tol);
                    if let Some(l) = hit {
                        let id = l.id;
                        self.trace_read_through(l, price, source, tf, list, tol);
                        return id;
                    }
                }
            }
        }
        let id = self.next_level_id;
        self.next_level_id += 1;
        let sig = self.significance(source, tf, touch);
        self.lists[si].levels.push(Level {
            id,
            price,
            side,
            source,
            tf,
            list,
            ts,
            born,
            touch,
            status: Status::Active,
            decay: 0.0,
            last_touch: ts,
            sig,
            developing: 0,
            swept_on: Vec::new(),
        });
        if let Some(t) = &self.trace {
            if t.on() {
                let tol = if atr > 0.0 {
                    json!(atr * self.cfg.levels.cluster_atr_tolerance)
                } else {
                    Value::Null
                };
                t.record(
                    "lv.birth",
                    self.birth_node(source),
                    &t.level_run(id),
                    None,
                    Some("new"),
                    json!({
                        "lid": id, "price": price, "side": side.as_str(),
                        "source": self.source_name(source), "ltf": t.tf_name(tf), "lts": ts,
                        "touch": touch, "sig": sig, "atr": atr,
                        "merge_checked": atr > 0.0, "tol": tol,
                        "list": list.name(), "born": born,
                    }),
                    None,
                );
            }
        }
        self.absorb_shorter(si, id, price, side);
        id
    }

    /// The same-list cluster merge of an incoming level into `lists[si].levels[i]`.
    #[allow(clippy::too_many_arguments)]
    fn merge_into(
        &mut self,
        si: usize,
        i: usize,
        price: f64,
        source: u16,
        tf: u16,
        touch: i64,
        ts: i64,
        tol: f64,
    ) -> i64 {
        let l = &self.lists[si].levels[i];
        let (src, ltf, new_touch) = (l.source, l.tf, l.touch + touch);
        let (touch_before, sig_before) = (l.touch, l.sig);
        let sig = self.significance(src, ltf, new_touch);
        let list = self.lists[si].list;
        let l = &mut self.lists[si].levels[i];
        l.touch = new_touch;
        l.sig = sig;
        l.decay = 0.0;
        l.last_touch = ts;
        let (id, kept) = (l.id, l.price);
        if let Some(t) = &self.trace {
            if t.on() {
                let dist = (kept - price).abs();
                t.record(
                    "lv.merge",
                    "merge",
                    &t.level_run(id),
                    None,
                    Some("yes"),
                    json!({
                        "lid": id, "price": kept, "in_price": price,
                        "in_source": self.source_name(source),
                        "in_tf": t.tf_name(tf), "dist": dist, "tol": tol,
                        "touch_before": touch_before, "touch": new_touch,
                        "sig_before": sig_before, "sig": sig,
                        "list": list.name(), "in_list": list.name(), "cross_list": false,
                    }),
                    Some(json!([cmp_row("|level - incoming|", dist, "<=", "atr * cluster_atr_tolerance", tol, true)])),
                );
            }
        }
        id
    }

    /// `lv.merge` for an incoming level that a longer list already covers.
    /// Nothing about the longer level changes, so its touch and significance
    /// are reported as they stand.
    fn trace_read_through(&self, l: &Level, price: f64, source: u16, tf: u16, in_list: LevelList, tol: f64) {
        let Some(t) = &self.trace else { return };
        if !t.on() {
            return;
        }
        let dist = (l.price - price).abs();
        t.record(
            "lv.merge",
            "merge",
            &t.level_run(l.id),
            None,
            Some("yes"),
            json!({
                "lid": l.id, "price": l.price, "in_price": price,
                "in_source": self.source_name(source),
                "in_tf": t.tf_name(tf), "dist": dist, "tol": tol,
                "touch_before": l.touch, "touch": l.touch,
                "sig_before": l.sig, "sig": l.sig,
                "list": l.list.name(), "in_list": in_list.name(), "cross_list": true,
            }),
            Some(json!([cmp_row("|level - incoming|", dist, "<=", "atr * cluster_atr_tolerance", tol, true)])),
        );
    }

    /// A new level in store `si` takes over the active levels of every
    /// shorter list within that list's tolerance on the same side.
    fn absorb_shorter(&mut self, si: usize, id: i64, price: f64, side: Side) {
        let span = self.lists[si].span;
        let factor = self.cfg.levels.cluster_atr_tolerance;
        let mut dropped: Vec<i64> = Vec::new();
        for oi in 0..self.lists.len() {
            if self.lists[oi].span >= span {
                continue;
            }
            let LevelList::Tf(otf) = self.lists[oi].list else { continue };
            let tol = self.atr_cache.get(&otf).copied().unwrap_or(0.0) * factor;
            if tol <= 0.0 {
                continue;
            }
            for k in 0..self.lists[oi].levels.len() {
                let l = &self.lists[oi].levels[k];
                if l.status != Status::Active || l.side != side || (l.price - price).abs() > tol {
                    continue;
                }
                if let Some(t) = &self.trace {
                    if t.on() {
                        let kept = &self.lists[si].levels.last().expect("just pushed");
                        let dist = (l.price - price).abs();
                        t.record(
                            "lv.merge",
                            "merge",
                            &t.level_run(id),
                            None,
                            Some("yes"),
                            json!({
                                "lid": id, "price": price, "in_price": l.price, "in_lid": l.id,
                                "in_source": self.source_name(l.source),
                                "in_tf": t.tf_name(l.tf), "dist": dist, "tol": tol,
                                "touch_before": kept.touch, "touch": kept.touch,
                                "sig_before": kept.sig, "sig": kept.sig,
                                "list": kept.list.name(), "in_list": l.list.name(), "cross_list": true,
                            }),
                            Some(json!([cmp_row("|level - incoming|", dist, "<=", "atr * cluster_atr_tolerance", tol, true)])),
                        );
                    }
                }
                let l = &mut self.lists[oi].levels[k];
                l.status = Status::Absorbed;
                if l.developing > 0 {
                    dropped.push(l.id);
                    l.developing = 0;
                }
            }
        }
        if !dropped.is_empty() {
            self.developing.retain(|(lid, _), _| !dropped.contains(lid));
        }
    }

    /// The diagram node a level's birth belongs to, by where it came from.
    fn birth_node(&self, source: u16) -> &'static str {
        if self.adding_from_script {
            "x_script_level"
        } else if [self.src_pdh, self.src_pdl, self.src_pwh, self.src_pwl, self.src_pmh, self.src_pml]
            .contains(&source)
        {
            "period"
        } else if source == self.src_session_high
            || source == self.src_session_low
            || self.open_mark_src.contains(&source)
        {
            "sess"
        } else if [self.src_swing_high, self.src_swing_low, self.src_eqh, self.src_eql].contains(&source) {
            "swing"
        } else {
            "x_script_level"
        }
    }

    /// [`Scanner::add_level`] by source name, as a script adds a level: into
    /// the list of `tf` (the session list for a session source), born at the
    /// close of the bar being processed.
    #[allow(clippy::too_many_arguments)]
    pub fn add_level_named(
        &mut self,
        price: f64,
        side: Side,
        source: &str,
        tf: u16,
        ts: i64,
        touch: i64,
        atr: f64,
    ) -> i64 {
        let s = self.source_id(source);
        self.adding_from_script = true;
        let id = self.add_level(price, side, s, tf, ts, touch, atr);
        self.adding_from_script = false;
        id
    }

    /// (store, index) of a level by id. Each store is id-ascending, so a
    /// binary search per store finds it.
    fn level_pos(&self, id: i64) -> Option<(usize, usize)> {
        self.lists
            .iter()
            .enumerate()
            .find_map(|(si, s)| s.levels.binary_search_by_key(&id, |l| l.id).ok().map(|i| (si, i)))
    }

    /// A level by id, from whichever list holds it, until it is pruned.
    pub fn level(&self, id: i64) -> Option<&Level> {
        self.level_pos(id).map(|(si, i)| &self.lists[si].levels[i])
    }

    /// Every level held, any status, in id order.
    pub fn all_levels(&self) -> impl Iterator<Item = &Level> {
        let mut v: Vec<&Level> = self.lists.iter().flat_map(|s| s.levels.iter()).collect();
        v.sort_unstable_by_key(|l| l.id);
        v.into_iter()
    }

    /// The base timeframe, whose view the draw map reads.
    pub fn base_tf(&self) -> u16 {
        self.base_tf
    }

    /// The levels `tf`'s view holds live: every list it reads, active and not
    /// yet swept by `tf`, in id order.
    pub fn view(&self, tf: u16) -> Vec<&Level> {
        let span = self.span_of(tf);
        let mut v: Vec<&Level> = (0..self.lists.len())
            .filter(|&si| self.reads(span, si))
            .flat_map(|si| self.lists[si].levels.iter())
            .filter(|l| l.live_for(tf))
            .collect();
        v.sort_unstable_by_key(|l| l.id);
        v
    }

    /// Whether level `id` is live in `tf`'s view.
    pub fn is_live(&self, id: i64, tf: u16) -> bool {
        match self.level_pos(id) {
            Some((si, i)) => self.reads(self.span_of(tf), si) && self.lists[si].levels[i].live_for(tf),
            None => false,
        }
    }

    /// Live levels of `tf`'s view of one side beyond `price`, nearest first,
    /// at or above `min_sig`.
    pub fn levels_beyond(&self, tf: u16, side: Side, price: f64, min_sig: f64) -> Vec<&Level> {
        let mut v: Vec<&Level> = self
            .view(tf)
            .into_iter()
            .filter(|l| {
                l.side == side
                    && match side {
                        Side::Bsl => l.price > price,
                        Side::Ssl => l.price < price,
                    }
                    && l.sig >= min_sig
            })
            .collect();
        match side {
            Side::Bsl => v.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap()),
            Side::Ssl => v.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap()),
        }
        v
    }

    /// The nearest live level of `tf`'s view of one side beyond `price`, any
    /// significance.
    pub fn nearest_beyond(&self, tf: u16, side: Side, price: f64) -> Option<&Level> {
        let mut best: Option<&Level> = None;
        for l in self.view(tf) {
            if l.side != side {
                continue;
            }
            let ok = match side {
                Side::Bsl => l.price > price,
                Side::Ssl => l.price < price,
            };
            if !ok {
                continue;
            }
            let better = match best {
                None => true,
                Some(b) => match side {
                    Side::Bsl => l.price < b.price,
                    Side::Ssl => l.price > b.price,
                },
            };
            if better {
                best = Some(l);
            }
        }
        best
    }

    /// The nearest level of `tf`'s view in the trade direction at least
    /// `min_rr` risk units away, at or above `min_sig` (0 = no floor).
    #[allow(clippy::too_many_arguments)]
    pub fn find_target(
        &self,
        tf: u16,
        dir: Direction,
        entry: f64,
        stop: f64,
        min_rr: f64,
        min_sig: f64,
    ) -> Option<(f64, i64, f64)> {
        let risk = (entry - stop).abs();
        if risk <= 0.0 {
            return None;
        }
        let side = match dir {
            Direction::Bull => Side::Bsl,
            Direction::Bear => Side::Ssl,
        };
        for l in self.levels_beyond(tf, side, entry, 0.0) {
            if min_sig > 0.0 && l.sig < min_sig {
                continue;
            }
            let reward = (l.price - entry).abs();
            let rr = reward / risk;
            if rr < min_rr {
                continue;
            }
            return Some((l.price, l.id, rr));
        }
        None
    }

    /// Record `tf`'s sweep of `lists[si].levels[idx]`; returns whether that
    /// leaves the level spent (swept by every timeframe that reads it and has
    /// delivered a bar).
    fn mark_swept(&mut self, si: usize, idx: usize, tf: u16) -> bool {
        let span = self.lists[si].span;
        let l = &mut self.lists[si].levels[idx];
        if !l.swept_on.contains(&tf) {
            l.swept_on.push(tf);
        }
        let spent = self
            .seen_tfs
            .iter()
            .filter(|(s, _)| *s <= span)
            .all(|(_, t)| l.swept_on.contains(t));
        if spent {
            l.status = Status::Spent;
        }
        spent
    }

    /// A bar of `tf` closing within `atr * refresh_atr` of a level it reads,
    /// without crossing it, resets the level's decay. Same reads and birth
    /// guard as the sweep detector.
    fn refresh_on_retest(&mut self, c: &Candle, atr: f64) {
        let thr = self.cfg.levels.refresh_atr;
        if atr <= 0.0 || thr <= 0.0 {
            return;
        }
        let (tf, high, low, now) = (c.timeframe, c.high, c.low, secs(c));
        let span = self.span_of(tf);
        let dist = atr * thr;
        let tr = self.trace.as_ref().filter(|t| t.full());
        for store in self.lists.iter_mut() {
            if store.span < span {
                continue;
            }
            for l in store.levels.iter_mut() {
                if !l.live_for(tf) || l.born > now {
                    continue;
                }
                let gap = match l.side {
                    Side::Bsl => {
                        if high < l.price && (l.price - high) <= dist {
                            l.decay = 0.0;
                            l.last_touch = now;
                            l.price - high
                        } else {
                            continue;
                        }
                    }
                    Side::Ssl => {
                        if low > l.price && (low - l.price) <= dist {
                            l.decay = 0.0;
                            l.last_touch = now;
                            low - l.price
                        } else {
                            continue;
                        }
                    }
                };
                if let Some(t) = tr {
                    t.record(
                        "lv.refresh",
                        "decay",
                        &t.level_run(l.id),
                        None,
                        Some("yes"),
                        json!({"lid": l.id, "dist": gap, "thr": dist}),
                        Some(json!([cmp_row("distance to level", gap, "<=", "refresh_atr * ATR", dist, true)])),
                    );
                }
            }
        }
    }

    fn tick_decay(&mut self) {
        let max = self.cfg.levels.decay_candles as f32;
        let mult = self.cfg.levels.sig_decay_mult;
        let min_sig = self.cfg.levels.sig_decay_min_sig;
        let base_min = self.tf_minutes.get(&self.base_tf).copied().unwrap_or(1.0);
        for store in self.lists.iter_mut() {
            for l in store.levels.iter_mut() {
                if l.status != Status::Active {
                    continue;
                }
                let mut divisor = self.tf_minutes.get(&l.tf).copied().unwrap_or(1.0) / base_min;
                if mult > 1.0 && l.sig >= min_sig {
                    divisor *= mult;
                }
                l.decay += (1.0 / divisor) as f32;
                if l.decay >= max {
                    l.status = Status::Expired;
                    if let Some(t) = &self.trace {
                        if t.on() {
                            t.record(
                                "lv.expire",
                                "expq",
                                &t.level_run(l.id),
                                None,
                                Some("yes"),
                                json!({"lid": l.id, "decay": l.decay as f64, "decay_candles": max as f64, "divisor": divisor, "list": l.list.name()}),
                                Some(json!([cmp_row("decay", l.decay as f64, ">=", "decay_candles", max as f64, true)])),
                            );
                        }
                    }
                }
            }
        }
    }

    fn prune_levels(&mut self) {
        let before: usize = self.lists.iter().map(|s| s.levels.len()).sum();
        let mut gone: HashSet<i64> = HashSet::new();
        for store in self.lists.iter_mut() {
            store.levels.retain(|l| {
                let keep = l.status == Status::Active;
                if !keep && l.developing > 0 {
                    gone.insert(l.id);
                }
                keep
            });
        }
        // Crossings left open on a level that expired: nothing reads them.
        if !gone.is_empty() {
            self.developing.retain(|(lid, _), _| !gone.contains(lid));
        }
        if let Some(t) = &self.trace {
            let kept: usize = self.lists.iter().map(|s| s.levels.len()).sum();
            if kept < before && t.on() {
                t.record(
                    "lv.prune",
                    "expired",
                    "",
                    None,
                    None,
                    json!({"removed": before - kept, "kept": kept}),
                    None,
                );
            }
        }
    }

    // ── Sweeps ──────────────────────────────────────────────────────────────

    fn finalize_sweep(&self, dev: &Developing, si: usize, idx: usize, tf: u16, atr: f64) -> Sweep {
        let l = &self.lists[si].levels[idx];
        let magnitude = if atr > 0.0 {
            (dev.extreme_price - l.price).abs() / atr
        } else {
            0.0
        };
        Sweep {
            tf,
            level_id: l.id,
            level_tf: l.tf,
            level_list: l.list,
            level_price: l.price,
            level_source: self.sources.infos[l.source as usize].name.clone(),
            level_sig: l.sig,
            level_side: l.side,
            dir: dev.dir,
            start_ts: dev.start_ts,
            extreme_ts: dev.extreme_ts,
            extreme_price: dev.extreme_price,
            magnitude_atr: magnitude,
            level_formed_at: l.ts,
        }
    }

    /// Step every crossing `c` can see: the levels of the lists its
    /// timeframe reads, active, not yet swept by this timeframe, and born at
    /// or before the bar opened. Sweeps come back in level-id order.
    fn detect_sweeps(&mut self, c: &Candle, atr: f64) -> Vec<Sweep> {
        let mut sweeps = Vec::new();
        let min_cross = atr * self.cfg.sweep.noise_atr;
        let min_sig = self.cfg.sweep.min_level_sig;
        let max_multi = self.cfg.sweep.max_multi_candle;
        let ts = secs(c);
        let tf = c.timeframe;
        let span = self.span_of(tf);
        for si in 0..self.lists.len() {
            if !self.reads(span, si) {
                continue;
            }
            for idx in 0..self.lists[si].levels.len() {
                let (lid, side, lprice, sig, dev_count) = {
                    let l = &self.lists[si].levels[idx];
                    if !l.live_for(tf) || l.born > ts {
                        continue;
                    }
                    (l.id, l.side, l.price, l.sig, l.developing)
                };
                if sig < min_sig {
                    continue;
                }
                let (crossed, extreme) = match side {
                    Side::Bsl => (c.high > lprice + min_cross, c.high),
                    Side::Ssl => (c.low < lprice - min_cross, c.low),
                };
                let key = (lid, tf);
                if !crossed {
                    if dev_count == 0 {
                        continue;
                    }
                    if let Some(dev) = self.developing.remove(&key) {
                        self.lists[si].levels[idx].developing -= 1;
                        let sw = self.finalize_sweep(&dev, si, idx, tf, atr);
                        let spent = self.mark_swept(si, idx, tf);
                        if let Some(t) = &self.trace {
                            if t.on() {
                                self.trace_sweep_end(t, &dev, &sw, c, "back_in", max_multi, atr, min_cross, spent);
                            }
                        }
                        sweeps.push(sw);
                    }
                    continue;
                }
                if let std::collections::hash_map::Entry::Vacant(e) = self.developing.entry(key) {
                    e.insert(Developing {
                        start_ts: ts,
                        extreme_price: extreme,
                        extreme_ts: ts,
                        count: 0,
                        dir: dir_of_side(side),
                    });
                    self.lists[si].levels[idx].developing += 1;
                    if let Some(t) = &self.trace {
                        if t.on() {
                            let line = match side {
                                Side::Bsl => lprice + min_cross,
                                Side::Ssl => lprice - min_cross,
                            };
                            let (bar, op) = match side {
                                Side::Bsl => ("bar high", ">"),
                                Side::Ssl => ("bar low", "<"),
                            };
                            let tfn = t.tf_name(tf);
                            let l = &self.lists[si].levels[idx];
                            t.record(
                                "sw.cross",
                                "crossq",
                                &t.sweep_run(lid, &tfn, ts),
                                Some(&t.level_run(lid)),
                                Some("yes"),
                                json!({
                                    "lid": lid, "side": side.as_str(), "level": lprice,
                                    "extreme": extreme, "atr": atr,
                                    "noise_atr": self.cfg.sweep.noise_atr, "min_cross": min_cross,
                                    "line": line, "sig": sig, "min_sig": min_sig,
                                    "tf": tfn, "level_list": l.list.name(), "level_born": l.born,
                                }),
                                Some(json!([
                                    cmp_row(bar, extreme, op, "level +/- noise_atr * ATR", line, true),
                                    cmp_row("level sig", sig, ">=", "min_level_sig", min_sig, true),
                                ])),
                            );
                        }
                    }
                }
                let (done, extended) = {
                    let d = self.developing.get_mut(&key).unwrap();
                    d.count += 1;
                    let more = match side {
                        Side::Bsl => extreme > d.extreme_price,
                        Side::Ssl => extreme < d.extreme_price,
                    };
                    if more {
                        d.extreme_price = extreme;
                        d.extreme_ts = ts;
                    }
                    (d.count >= max_multi, more)
                };
                if let Some(t) = &self.trace {
                    if t.on() {
                        let d = &self.developing[&key];
                        let tfn = t.tf_name(tf);
                        let run = t.sweep_run(lid, &tfn, d.start_ts);
                        t.record(
                            "sw.dev",
                            "dev",
                            &run,
                            None,
                            None,
                            json!({"count": d.count, "extreme": d.extreme_price, "extreme_ts": d.extreme_ts, "extended": extended}),
                            None,
                        );
                        if !done {
                            t.record(
                                "sw.done",
                                "doneq",
                                &run,
                                None,
                                Some("next_bar"),
                                json!({"count": d.count, "max_multi": max_multi, "how": Value::Null}),
                                Some(json!([cmp_row("bars beyond", d.count as f64, ">=", "max_multi_candle", max_multi as f64, false)])),
                            );
                        }
                    }
                }
                if done {
                    let dev = self.developing.remove(&key).unwrap();
                    self.lists[si].levels[idx].developing -= 1;
                    let sw = self.finalize_sweep(&dev, si, idx, tf, atr);
                    let spent = self.mark_swept(si, idx, tf);
                    if let Some(t) = &self.trace {
                        if t.on() {
                            self.trace_sweep_end(t, &dev, &sw, c, "held", max_multi, atr, min_cross, spent);
                        }
                    }
                    sweeps.push(sw);
                }
            }
        }
        sweeps.sort_by_key(|s| s.level_id);
        sweeps
    }

    /// `sw.done` and `sw.final` for a crossing that just finalized, `how`
    /// being "held" (stayed beyond for max_multi_candle bars) or "back_in"
    /// (a bar came back inside the noise band). `spent` says whether this
    /// sweep left the level swept in every view that reads it, so the level
    /// leaves the registry; otherwise other timeframes still read it.
    #[allow(clippy::too_many_arguments)]
    fn trace_sweep_end(
        &self,
        t: &TraceSink,
        dev: &Developing,
        sw: &Sweep,
        c: &Candle,
        how: &str,
        max_multi: i64,
        atr: f64,
        min_cross: f64,
        spent: bool,
    ) {
        let tfn = t.tf_name(c.timeframe);
        let run = t.sweep_run(sw.level_id, &tfn, dev.start_ts);
        let cmp = if how == "held" {
            cmp_row("bars beyond", dev.count as f64, ">=", "max_multi_candle", max_multi as f64, true)
        } else {
            let (bar, op, line, x) = match sw.level_side {
                Side::Bsl => ("bar high", "<=", sw.level_price + min_cross, c.high),
                Side::Ssl => ("bar low", ">=", sw.level_price - min_cross, c.low),
            };
            cmp_row(bar, x, op, "level +/- noise_atr * ATR", line, true)
        };
        t.record(
            "sw.done",
            "doneq",
            &run,
            None,
            Some("yes"),
            json!({"count": dev.count, "max_multi": max_multi, "how": how}),
            Some(json!([cmp])),
        );
        t.record(
            "sw.final",
            "sweep",
            &run,
            Some(&t.level_run(sw.level_id)),
            Some(how),
            json!({
                "level_id": sw.level_id, "level_price": sw.level_price,
                "level_source": sw.level_source, "level_sig": sw.level_sig,
                "level_side": sw.level_side.as_str(),
                "dir": if sw.dir == Direction::Bull { "bull" } else { "bear" },
                "start_ts": sw.start_ts, "extreme_ts": sw.extreme_ts,
                "extreme_price": sw.extreme_price, "magnitude_atr": sw.magnitude_atr,
                "level_formed_at": sw.level_formed_at, "atr": atr,
                "tf": tfn, "level_tf": t.tf_name(sw.level_tf), "level_list": sw.level_list.name(),
                "spent": spent,
            }),
            None,
        );
    }

    // ── Sessions ────────────────────────────────────────────────────────────

    /// Session extremes, open marks and previous-period extremes. Each is
    /// born at the boundary instant (the open of the base bar that revealed
    /// it): its price excludes that bar, so the bar itself may sweep it.
    fn session_process(&mut self, c: &Candle) {
        use chrono::{Datelike, Timelike};
        let ts = secs(c);
        let et = chrono::DateTime::from_timestamp(ts + self.cfg.sessions.tz_offset_secs, 0)
            .map(|d| d.naive_utc())
            .unwrap_or(chrono::NaiveDateTime::MIN);
        let date = et.date();
        let week = et.iso_week().week();
        let month = et.month();
        let hour = et.hour() as i64;
        let minute = et.minute() as i64;

        if self.sess.current_date.is_some() && self.sess.current_date != Some(date) {
            self.emit_period(c, true, false, false);
        }
        if self.sess.current_date != Some(date) {
            self.sess.current_date = Some(date);
        }
        if self.sess.current_week.is_some() && self.sess.current_week != Some(week) {
            self.emit_period(c, false, true, false);
        }
        if self.sess.current_week != Some(week) {
            self.sess.current_week = Some(week);
        }
        if self.sess.current_month.is_some() && self.sess.current_month != Some(month) {
            self.emit_period(c, false, false, true);
        }
        if self.sess.current_month != Some(month) {
            self.sess.current_month = Some(month);
        }
        let s = &mut self.sess;
        if s.day_high.is_none_or(|v| c.high > v) {
            s.day_high = Some(c.high);
        }
        if s.day_low.is_none_or(|v| c.low < v) {
            s.day_low = Some(c.low);
        }
        if s.week_high.is_none_or(|v| c.high > v) {
            s.week_high = Some(c.high);
        }
        if s.week_low.is_none_or(|v| c.low < v) {
            s.week_low = Some(c.low);
        }
        if s.month_high.is_none_or(|v| c.high > v) {
            s.month_high = Some(c.high);
        }
        if s.month_low.is_none_or(|v| c.low < v) {
            s.month_low = Some(c.low);
        }

        for k in 0..self.cfg.sessions.open_marks.len() {
            let m = &self.cfg.sessions.open_marks[k];
            if hour == m.hour && minute >= m.minute && self.sess.open_mark_date[k] != Some(date)
            {
                let src = self.open_mark_src[k];
                self.add_level_born(c.open, Side::Bsl, src, c.timeframe, ts, ts, 1, 0.0);
                self.sess.open_mark_date[k] = Some(date);
            }
        }
        for k in 0..self.cfg.sessions.sessions.len() {
            let (start, end) = {
                let sp = &self.cfg.sessions.sessions[k];
                (sp.start_hour, sp.end_hour)
            };
            let in_session = if start < end {
                hour >= start && hour < end
            } else {
                hour >= start || hour < end
            };
            let was_active = self.sess.session_active[k];
            if in_session {
                self.sess.session_active[k] = true;
                match self.sess.session_high[k] {
                    None => self.sess.session_high[k] = Some(c.high),
                    Some(v) if c.high > v => self.sess.session_high[k] = Some(c.high),
                    _ => {}
                }
                match self.sess.session_low[k] {
                    None => self.sess.session_low[k] = Some(c.low),
                    Some(v) if c.low < v => self.sess.session_low[k] = Some(c.low),
                    _ => {}
                }
            } else if was_active {
                self.sess.session_active[k] = false;
                if let Some(sh) = self.sess.session_high[k].take() {
                    let src = self.src_session_high;
                    self.add_level_born(sh, Side::Bsl, src, c.timeframe, ts, ts, 1, 0.0);
                }
                if let Some(sl) = self.sess.session_low[k].take() {
                    let src = self.src_session_low;
                    self.add_level_born(sl, Side::Ssl, src, c.timeframe, ts, ts, 1, 0.0);
                }
            }
        }
    }

    fn emit_period(&mut self, c: &Candle, day: bool, week: bool, month: bool) {
        let ts = secs(c);
        if day {
            if let Some(h) = self.sess.day_high.take() {
                let (s, tf) = (self.src_pdh, self.tf_1d);
                self.add_level_born(h, Side::Bsl, s, tf, ts, ts, 1, 0.0);
            }
            if let Some(l) = self.sess.day_low.take() {
                let (s, tf) = (self.src_pdl, self.tf_1d);
                self.add_level_born(l, Side::Ssl, s, tf, ts, ts, 1, 0.0);
            }
        }
        if week {
            if let Some(h) = self.sess.week_high.take() {
                let (s, tf) = (self.src_pwh, self.tf_1w);
                self.add_level_born(h, Side::Bsl, s, tf, ts, ts, 1, 0.0);
            }
            if let Some(l) = self.sess.week_low.take() {
                let (s, tf) = (self.src_pwl, self.tf_1w);
                self.add_level_born(l, Side::Ssl, s, tf, ts, ts, 1, 0.0);
            }
        }
        if month {
            if let Some(h) = self.sess.month_high.take() {
                let (s, tf) = (self.src_pmh, self.tf_1mo);
                self.add_level_born(h, Side::Bsl, s, tf, ts, ts, 1, 0.0);
            }
            if let Some(l) = self.sess.month_low.take() {
                let (s, tf) = (self.src_pml, self.tf_1mo);
                self.add_level_born(l, Side::Ssl, s, tf, ts, ts, 1, 0.0);
            }
        }
    }

    // ── Primitives ──────────────────────────────────────────────────────────

    fn index_signal(&mut self, s: &Signal) {
        match s.kind {
            SignalKind::SwingHigh => {
                let replace = match self.latest_sh.get(&s.tf) {
                    None => true,
                    Some(l) => s.ts >= l.ts,
                };
                if replace {
                    self.latest_sh.insert(
                        s.tf,
                        LatestSwing {
                            level: s.level,
                            ts: s.ts,
                        },
                    );
                }
                self.swing_seen.insert((0, s.tf, s.ts));
            }
            SignalKind::SwingLow => {
                let replace = match self.latest_sl.get(&s.tf) {
                    None => true,
                    Some(l) => s.ts >= l.ts,
                };
                if replace {
                    self.latest_sl.insert(
                        s.tf,
                        LatestSwing {
                            level: s.level,
                            ts: s.ts,
                        },
                    );
                }
                self.swing_seen.insert((1, s.tf, s.ts));
            }
            SignalKind::Fvg => {
                self.fvg_seen
                    .insert((s.tf, s.gap_ts, s.dir == Direction::Bull));
            }
            SignalKind::Break => {
                self.break_seen
                    .insert((s.tf, s.dir == Direction::Bull, s.level.to_bits()));
            }
        }
    }

    fn add_signal(&mut self, s: Signal) {
        self.index_signal(&s);
        self.signals.push_back(s);
    }

    fn detect_swings(&self, h: &VecDeque<Candle>, tf: u16) -> Vec<Signal> {
        let mut out = Vec::new();
        let lb = self.cfg.primitives.swing_lookback.max(0) as usize;
        let len = h.len();
        if len < 2 * lb + 1 {
            return out;
        }
        let at = |i: usize| &h[len - 1 - i];
        let cts = secs(at(lb));
        // Tie-break: the centre must be STRICTLY beyond the lb bars to its
        // left (older, j > lb) and at least level with the lb bars to its
        // right (newer, j < lb). A run of equal extremes yields one swing, at
        // its first bar, instead of one swing per tied bar.
        let ch = at(lb).high;
        let cl = at(lb).low;
        let mut is_high = true;
        let mut is_low = true;
        for j in 0..(2 * lb + 1) {
            if j == lb {
                continue;
            }
            let (hj, lj) = (at(j).high, at(j).low);
            if j > lb {
                is_high &= hj < ch;
                is_low &= lj > cl;
            } else {
                is_high &= hj <= ch;
                is_low &= lj >= cl;
            }
        }
        if is_high && !self.swing_seen.contains(&(0, tf, cts)) {
            out.push(Signal {
                kind: SignalKind::SwingHigh,
                tf,
                ts: cts,
                level: ch,
                level_end: 0.0,
                dir: Direction::Bear,
                gap_ts: 0,
                c1_stop: 0.0,
            });
        }
        if is_low && !self.swing_seen.contains(&(1, tf, cts)) {
            out.push(Signal {
                kind: SignalKind::SwingLow,
                tf,
                ts: cts,
                level: cl,
                level_end: 0.0,
                dir: Direction::Bull,
                gap_ts: 0,
                c1_stop: 0.0,
            });
        }
        out
    }

    fn detect_fvgs(&self, h: &VecDeque<Candle>, tf: u16) -> Vec<Signal> {
        let mut out = Vec::new();
        let len = h.len();
        if len < 3 {
            return out;
        }
        let c1 = &h[len - 3];
        let c2 = &h[len - 2];
        let c3 = &h[len - 1];
        let c2_range = c2.high - c2.low;
        let c2ts = secs(c2);
        let c3ts = secs(c3);
        let min_gap_pct = self.cfg.primitives.fvg_min_gap_pct;
        if c3.low > c1.high {
            let gap = c3.low - c1.high;
            let gap_pct = if c2_range > 0.0 { gap / c2_range } else { 0.0 };
            if gap_pct >= min_gap_pct
                && gap >= 0.0
                && !self.fvg_seen.contains(&(tf, c2ts, true))
            {
                out.push(Signal {
                    kind: SignalKind::Fvg,
                    tf,
                    ts: c3ts,
                    level: c1.high,
                    level_end: c3.low,
                    dir: Direction::Bull,
                    gap_ts: c2ts,
                    c1_stop: c1.low,
                });
            }
        }
        if c3.high < c1.low {
            let gap = c1.low - c3.high;
            let gap_pct = if c2_range > 0.0 { gap / c2_range } else { 0.0 };
            if gap_pct >= min_gap_pct
                && gap >= 0.0
                && !self.fvg_seen.contains(&(tf, c2ts, false))
            {
                out.push(Signal {
                    kind: SignalKind::Fvg,
                    tf,
                    ts: c3ts,
                    level: c3.high,
                    level_end: c1.low,
                    dir: Direction::Bear,
                    gap_ts: c2ts,
                    c1_stop: c1.high,
                });
            }
        }
        out
    }

    fn detect_structure(&self, h: &VecDeque<Candle>, tf: u16, atr: f64, c: &Candle) -> Vec<Signal> {
        let mut out = Vec::new();
        if h.len() < 3 {
            return out;
        }
        let min_disp = atr * self.cfg.primitives.structure_min_displacement_atr;
        let ts = secs(c);
        if let Some(sh) = self.latest_sh.get(&tf) {
            if c.close > sh.level + min_disp
                && !self.break_seen.contains(&(tf, true, sh.level.to_bits()))
            {
                out.push(Signal {
                    kind: SignalKind::Break,
                    tf,
                    ts,
                    level: sh.level,
                    level_end: 0.0,
                    dir: Direction::Bull,
                    gap_ts: 0,
                    c1_stop: 0.0,
                });
            }
        }
        if let Some(sl) = self.latest_sl.get(&tf) {
            if c.close < sl.level - min_disp
                && !self.break_seen.contains(&(tf, false, sl.level.to_bits()))
            {
                out.push(Signal {
                    kind: SignalKind::Break,
                    tf,
                    ts,
                    level: sl.level,
                    level_end: 0.0,
                    dir: Direction::Bear,
                    gap_ts: 0,
                    c1_stop: 0.0,
                });
            }
        }
        out
    }

    fn prune_signals(&mut self) {
        let cap = self.cfg.primitives.signals_cap.max(0) as usize;
        if self.signals.len() <= cap {
            return;
        }
        let drain = self.signals.len() - cap;
        self.signals.drain(0..drain);
        self.swing_seen.clear();
        self.fvg_seen.clear();
        self.break_seen.clear();
        self.latest_sh.clear();
        self.latest_sl.clear();
        let sigs: Vec<Signal> = self.signals.iter().cloned().collect();
        for s in &sigs {
            self.index_signal(s);
        }
    }

    // ── Equal highs / lows ──────────────────────────────────────────────────

    fn eq_cluster(prices: &VecDeque<f64>, tolerance: f64) -> Vec<(f64, i64)> {
        let mut clusters = Vec::new();
        if prices.is_empty() || tolerance <= 0.0 {
            return clusters;
        }
        let mut sorted: Vec<f64> = prices.iter().copied().collect();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let mut cluster_start = 0usize;
        let n = sorted.len();
        for i in 1..n {
            if sorted[i] - sorted[cluster_start] > tolerance {
                let count = i - cluster_start;
                if count >= 2 {
                    let mut s = 0.0;
                    for v in &sorted[cluster_start..i] {
                        s += v;
                    }
                    clusters.push((s / count as f64, count as i64));
                }
                cluster_start = i;
            }
        }
        let count = n - cluster_start;
        if count >= 2 {
            let mut s = 0.0;
            for v in &sorted[cluster_start..n] {
                s += v;
            }
            clusters.push((s / count as f64, count as i64));
        }
        clusters
    }

    fn eq_process(&mut self, c: &Candle, atr: f64) {
        let Some(ecfg) = self.cfg.equal_levels.clone() else {
            return;
        };
        if self.eq.is_none() || c.timeframe != self.base_tf || atr <= 0.0 {
            return;
        }
        let window = ecfg.window.max(0) as usize;
        {
            let e = self.eq.as_mut().unwrap();
            e.highs.push_back(c.high);
            e.lows.push_back(c.low);
            e.last_close = c.close;
            while e.highs.len() > window {
                e.highs.pop_front();
            }
            while e.lows.len() > window {
                e.lows.pop_front();
            }
            e.count += 1;
            if ecfg.every <= 0 || e.count % ecfg.every != 0 {
                return;
            }
        }
        let tolerance = atr * self.cfg.levels.cluster_atr_tolerance;
        let min_dist = atr * ecfg.min_dist_atr;
        let ts = secs(c);
        let (current_price, hs, ls) = {
            let e = self.eq.as_ref().unwrap();
            (
                e.last_close,
                Self::eq_cluster(&e.highs, tolerance),
                Self::eq_cluster(&e.lows, tolerance),
            )
        };
        for (is_high, list) in [(true, hs), (false, ls)] {
            for (price, count) in list {
                if count < ecfg.min_count {
                    continue;
                }
                if current_price > 0.0 && (price - current_price).abs() < min_dist {
                    continue;
                }
                let rk = if tolerance > 0.0 {
                    (price / tolerance).round() as i64
                } else {
                    price as i64
                };
                if self.eq.as_ref().unwrap().emitted.contains(&(is_high, rk)) {
                    continue;
                }
                let (side, src) = if is_high {
                    (Side::Bsl, self.src_eqh)
                } else {
                    (Side::Ssl, self.src_eql)
                };
                self.add_level(price, side, src, c.timeframe, ts, count, atr);
                self.eq.as_mut().unwrap().emitted.insert((is_high, rk));
            }
        }
        let e = self.eq.as_mut().unwrap();
        if e.emitted.len() as i64 > ecfg.emitted_cap {
            e.emitted.clear();
        }
    }

    // ── FVG tracker ─────────────────────────────────────────────────────────

    fn fvg_push(&mut self, f: Fvg) -> usize {
        let idx = self.fvgs.len();
        self.fvgs.push(f);
        idx
    }

    /// The active, unmitigated regular gap of the same timeframe and
    /// direction that `sig`'s gap touches (newest first), if merging is on.
    fn fvg_touching(&self, sig: &Signal, atr: f64) -> Option<usize> {
        if !self.cfg.fvg.merge {
            return None;
        }
        let tol = self.cfg.fvg.merge_tol_atr.max(0.0) * atr;
        let (lo, hi) = (sig.level.min(sig.level_end), sig.level.max(sig.level_end));
        let act = self.fvg_by_tf.get(&sig.tf)?;
        act.iter().rev().copied().find(|&i| {
            let f = &self.fvgs[i];
            !f.is_inverted_kind
                && f.dir == sig.dir
                && f.status == FvgStatus::Unmitigated
                && f.near.min(f.far) <= hi + tol
                && f.near.max(f.far) >= lo - tol
        })
    }

    fn fvg_add(&mut self, sig: &Signal, atr: f64) {
        if let Some(idx) = self.fvg_touching(sig, atr) {
            let f = &mut self.fvgs[idx];
            let lo = f.near.min(f.far).min(sig.level.min(sig.level_end));
            let hi = f.near.max(f.far).max(sig.level.max(sig.level_end));
            // Keep the gap's own edge orientation (fvg_add stores the top as
            // `near` for both directions); only the extent grows.
            if f.near >= f.far {
                (f.near, f.far) = (hi, lo);
            } else {
                (f.near, f.far) = (lo, hi);
            }
            f.c1_stop = Some(match f.dir {
                Direction::Bull => f.c1_stop.unwrap_or(sig.c1_stop).min(sig.c1_stop),
                Direction::Bear => f.c1_stop.unwrap_or(sig.c1_stop).max(sig.c1_stop),
            });
            f.ce = (lo + hi) / 2.0;
            let (plo, phi) = (sig.level.min(sig.level_end), sig.level.max(sig.level_end));
            let (pn, pf) = if f.near >= f.far { (phi, plo) } else { (plo, phi) };
            f.pieces.push(FvgPiece { ts: sig.ts, near: pn, far: pf, ce: (plo + phi) / 2.0, c1_stop: Some(sig.c1_stop) });
            let id = f.id;
            self.ce_hit.remove(&id);
            self.trace_fvg("fvg.status", idx, "merged");
            return;
        }
        let id = self.fvgs.len() as i64;
        let mirrored = self.cfg.fvg.mirrored_bear_edges && sig.dir == Direction::Bear;
        // Bull: level = c1.high (bottom), level_end = c3.low (top).
        // Bear: level = c3.high (bottom), level_end = c1.low (top).
        let (near, far) = if mirrored {
            (sig.level, sig.level_end)
        } else {
            (sig.level_end, sig.level)
        };
        let f = Fvg {
            id,
            dir: sig.dir,
            tf: sig.tf,
            ts: sig.ts,
            near,
            far,
            ce: (sig.level + sig.level_end) / 2.0,
            status: FvgStatus::Unmitigated,
            is_inverted_kind: false,
            c1_stop: Some(sig.c1_stop),
            pieces: vec![FvgPiece {
                ts: sig.ts,
                near,
                far,
                ce: (sig.level + sig.level_end) / 2.0,
                c1_stop: Some(sig.c1_stop),
            }],
        };
        let idx = self.fvg_push(f);
        self.fvg_active.push(idx);
        self.fvg_by_tf.entry(sig.tf).or_default().push(idx);
        self.trace_fvg("fvg.new", idx, "new");
        self.fvg_cap_kind(false);
    }

    /// `fvg.new` / `fvg.status` for the gap at `idx` (`full` detail only).
    fn trace_fvg(&self, kind: &str, idx: usize, why: &str) {
        let Some(t) = &self.trace else { return };
        if !t.full() {
            return;
        }
        let f = &self.fvgs[idx];
        t.record(
            kind,
            "x_fvg",
            &format!("F{}.{}", t.epoch(), f.id),
            None,
            Some(why),
            json!({
                "id": f.id, "dir": if f.dir == Direction::Bull { "bull" } else { "bear" },
                "tf": t.tf_name(f.tf), "ts": f.ts, "near": f.near, "far": f.far, "ce": f.ce,
                "status": f.status.as_str(), "is_ifvg": f.is_inverted_kind, "c1_stop": f.c1_stop,
            }),
            None,
        );
    }

    fn fvg_cap_kind(&mut self, inverted: bool) {
        let cap = self.cfg.fvg.cap;
        let kind_active = self
            .fvg_active
            .iter()
            .filter(|&&i| self.fvgs[i].is_inverted_kind == inverted)
            .count() as i64;
        if kind_active <= cap {
            return;
        }
        let mut n_to_remove = kind_active - cap + self.cfg.fvg.cap_overshoot;
        for k in 0..self.fvg_active.len() {
            if n_to_remove == 0 {
                break;
            }
            let idx = self.fvg_active[k];
            let f = &mut self.fvgs[idx];
            if f.is_inverted_kind == inverted && f.status == FvgStatus::Unmitigated {
                f.status = FvgStatus::Filled;
                n_to_remove -= 1;
                self.trace_fvg("fvg.status", idx, "cap");
            }
        }
        self.fvg_rebuild_active();
    }

    fn fvg_rebuild_active(&mut self) {
        let mut keep = Vec::with_capacity(self.fvg_active.len());
        let mut by_tf: FxHashMap<u16, Vec<usize>> = FxHashMap::default();
        for &i in &self.fvg_active {
            let f = &self.fvgs[i];
            if matches!(f.status, FvgStatus::Unmitigated | FvgStatus::Mitigated) {
                keep.push(i);
                by_tf.entry(f.tf).or_default().push(i);
            }
        }
        self.fvg_active = keep;
        self.fvg_by_tf = by_tf;
    }

    fn fvg_process(&mut self, c: &Candle) {
        let Some(act) = self.fvg_by_tf.get(&c.timeframe).cloned() else {
            return;
        };
        let mut new_inverted = Vec::new();
        let mut any_removed = false;
        let body_low = c.open.min(c.close);
        let body_high = c.open.max(c.close);
        let ts = secs(c);
        let mirror_bear = self.cfg.fvg.mirrored_bear_edges;
        for idx in act {
            let (dir, near, far, ce, status) = {
                let f = &self.fvgs[idx];
                (f.dir, f.near, f.far, f.ce, f.status)
            };
            match dir {
                Direction::Bull => {
                    if body_low < far {
                        self.fvgs[idx].status = FvgStatus::Inverted;
                        self.trace_fvg("fvg.status", idx, "inverted");
                        let id = self.fvgs.len() as i64;
                        // The bear IFVG is approached from below: mirrored,
                        // its near edge is the bull gap's bottom (far).
                        let (inear, ifar) = if mirror_bear { (far, near) } else { (near, far) };
                        let fi = self.fvg_push(Fvg {
                            id,
                            dir: Direction::Bear,
                            tf: c.timeframe,
                            ts,
                            near: inear,
                            far: ifar,
                            ce: (near + far) / 2.0,
                            status: FvgStatus::Unmitigated,
                            is_inverted_kind: true,
                            c1_stop: None,
                            pieces: Vec::new(),
                        });
                        self.trace_fvg("fvg.new", fi, "new");
                        new_inverted.push(fi);
                        any_removed = true;
                        continue;
                    }
                    if status == FvgStatus::Mitigated && c.low <= far {
                        self.fvgs[idx].status = FvgStatus::Filled;
                        self.trace_fvg("fvg.status", idx, "filled");
                        any_removed = true;
                        continue;
                    }
                    if status == FvgStatus::Unmitigated && c.low <= ce {
                        self.fvgs[idx].status = FvgStatus::Mitigated;
                        self.trace_fvg("fvg.status", idx, "mitigated");
                    }
                }
                Direction::Bear => {
                    if body_high > far {
                        self.fvgs[idx].status = FvgStatus::Inverted;
                        self.trace_fvg("fvg.status", idx, "inverted");
                        let id = self.fvgs.len() as i64;
                        let fi = self.fvg_push(Fvg {
                            id,
                            dir: Direction::Bull,
                            tf: c.timeframe,
                            ts,
                            near: far,
                            far: near,
                            ce: (far + near) / 2.0,
                            status: FvgStatus::Unmitigated,
                            is_inverted_kind: true,
                            c1_stop: None,
                            pieces: Vec::new(),
                        });
                        self.trace_fvg("fvg.new", fi, "new");
                        new_inverted.push(fi);
                        any_removed = true;
                        continue;
                    }
                    if status == FvgStatus::Mitigated && c.high >= far {
                        self.fvgs[idx].status = FvgStatus::Filled;
                        self.trace_fvg("fvg.status", idx, "filled");
                        any_removed = true;
                        continue;
                    }
                    if status == FvgStatus::Unmitigated && c.high >= ce {
                        self.fvgs[idx].status = FvgStatus::Mitigated;
                        self.trace_fvg("fvg.status", idx, "mitigated");
                    }
                }
            }
        }
        if any_removed || !new_inverted.is_empty() {
            self.fvg_rebuild_active();
            for i in &new_inverted {
                self.fvg_active.push(*i);
                let tf = self.fvgs[*i].tf;
                self.fvg_by_tf.entry(tf).or_default().push(*i);
            }
            if !new_inverted.is_empty() {
                self.fvg_cap_kind(true);
            }
        }
    }

    pub fn fvg(&self, id: i64) -> Option<&Fvg> {
        self.fvgs.get(id as usize)
    }

    /// Unmitigated gaps on a timeframe, of one direction and kind, formed at
    /// or after `since_ts`, oldest first.
    pub fn fvgs_since(
        &self,
        tf: u16,
        dir: Direction,
        inverted_kind: bool,
        since_ts: i64,
    ) -> Vec<&Fvg> {
        let Some(act) = self.fvg_by_tf.get(&tf) else {
            return Vec::new();
        };
        act.iter()
            .map(|&i| &self.fvgs[i])
            .filter(|f| {
                f.is_inverted_kind == inverted_kind
                    && f.dir == dir
                    && f.ts >= since_ts
                    && f.status == FvgStatus::Unmitigated
            })
            .collect()
    }

    /// The first unmitigated gap on a timeframe matching every filter:
    /// direction and kind, formed at or after `since_ts`, `|near - far| >=
    /// min_gap`, overlapping `[zone_lo, zone_hi]`, and with its entry edge
    /// at least `min_clear` beyond `clear_from` in the trade direction.
    /// Pass infinities to disable a filter.
    #[allow(clippy::too_many_arguments)]
    pub fn fvg_first(
        &self,
        tf: u16,
        dir: Direction,
        inverted_kind: bool,
        since_ts: i64,
        min_gap: f64,
        zone_lo: f64,
        zone_hi: f64,
        clear_from: f64,
        min_clear: f64,
    ) -> Option<&Fvg> {
        let act = self.fvg_by_tf.get(&tf)?;
        act.iter().map(|&i| &self.fvgs[i]).find(|f| {
            if f.is_inverted_kind != inverted_kind
                || f.dir != dir
                || f.ts < since_ts
                || f.status != FvgStatus::Unmitigated
            {
                return false;
            }
            if (f.near - f.far).abs() < min_gap {
                return false;
            }
            let fh = f.near.max(f.far);
            let fl = f.near.min(f.far);
            if !(fl <= zone_hi && fh >= zone_lo) {
                return false;
            }
            let clearance = match dir {
                Direction::Bull => f.near - clear_from,
                Direction::Bear => clear_from - f.near,
            };
            clearance >= min_clear
        })
    }

    // ── Draw map ────────────────────────────────────────────────────────────

    pub fn draw_map(&self) -> Option<&DrawMap> {
        self.draw_map.as_ref()
    }

    /// The draw map's bias: the top target's direction, with confidence
    /// `top / (top + first opposing target)` (1 when nothing opposes).
    pub fn draw_bias(&self) -> Option<(Direction, f64)> {
        let dm = self.draw_map.as_ref()?;
        let top = dm.targets.first()?;
        let opp = dm.targets[1..].iter().find(|t| t.dir != top.dir);
        let confidence = match opp {
            None => 1.0,
            Some(o) => {
                let denom = top.draw_score + o.draw_score;
                if denom > 0.0 {
                    top.draw_score / denom
                } else {
                    0.5
                }
            }
        };
        Some((top.dir, confidence))
    }

    fn build_draw(&mut self, price: f64, atr: f64, ts: i64) {
        let Some(dcfg) = self.cfg.draw.clone() else {
            return;
        };
        if price <= 0.0 || atr <= 0.0 {
            self.draw_map = Some(DrawMap {
                ts,
                price: 0.0,
                atr: 0.0,
                targets: Vec::new(),
            });
            return;
        }
        let dist_cap = atr * dcfg.dist_cap_atr;
        let sweep_cutoff = ts - dcfg.sweep_window_secs;
        let mut boost_bull = false;
        let mut boost_bear = false;
        for s in &self.recent_sweeps {
            if s.start_ts < sweep_cutoff || s.magnitude_atr < dcfg.boost_min_magnitude {
                continue;
            }
            match s.dir {
                Direction::Bull => boost_bull = true,
                Direction::Bear => boost_bear = true,
            }
        }
        let quantum = (atr * dcfg.quantum_atr).max(1e-6);
        let mut seen: HashSet<(u16, i64)> = HashSet::new();
        let mut cands: Vec<DrawTarget> = Vec::new();
        // The base timeframe's view: every list, minus what base bars swept.
        for l in self.view(self.base_tf) {
            let Some(sig) = self.sources.infos[l.source as usize].draw_sig else {
                continue;
            };
            let d = (l.price - price).abs();
            if d > dist_cap || d <= 0.0 {
                continue;
            }
            let key = (l.source, (l.price / quantum).round() as i64);
            if !seen.insert(key) {
                continue;
            }
            let dir = if l.price > price {
                Direction::Bull
            } else {
                Direction::Bear
            };
            cands.push(DrawTarget {
                level_id: l.id,
                price: l.price,
                dir,
                distance_atr: d / atr,
                significance: sig,
                draw_score: 0.0,
            });
        }
        for &fi in &self.fvg_active {
            let f = &self.fvgs[fi];
            if f.status != FvgStatus::Unmitigated {
                continue;
            }
            let Some(&sig) = self.fvg_sig.get(&f.tf) else {
                continue;
            };
            let d = (f.ce - price).abs();
            if d > dist_cap || d <= 0.0 {
                continue;
            }
            let dir = if f.ce > price {
                Direction::Bull
            } else {
                Direction::Bear
            };
            cands.push(DrawTarget {
                level_id: -1,
                price: f.ce,
                dir,
                distance_atr: d / atr,
                significance: sig,
                draw_score: 0.0,
            });
        }
        for c in cands.iter_mut() {
            let proximity = 1.0 / (c.distance_atr + 0.5).sqrt();
            let boosted = match c.dir {
                Direction::Bull => boost_bull,
                Direction::Bear => boost_bear,
            };
            let boost = if boosted { dcfg.boost } else { 1.0 };
            c.draw_score = c.significance * boost * proximity;
        }
        let mut nearest_bull: Option<usize> = None;
        let mut nearest_bear: Option<usize> = None;
        for (i, c) in cands.iter().enumerate() {
            if c.significance < dcfg.top_min_sig {
                continue;
            }
            let slot = match c.dir {
                Direction::Bull => &mut nearest_bull,
                Direction::Bear => &mut nearest_bear,
            };
            match *slot {
                None => *slot = Some(i),
                Some(j) => {
                    if c.distance_atr < cands[j].distance_atr {
                        *slot = Some(i);
                    }
                }
            }
        }
        let top1 = match (nearest_bull, nearest_bear) {
            (Some(b), Some(r)) => {
                let diff = cands[b].distance_atr - cands[r].distance_atr;
                if diff.abs() < dcfg.tie_atr {
                    let bw = cands[b].significance * if boost_bull { dcfg.boost } else { 1.0 };
                    let rw = cands[r].significance * if boost_bear { dcfg.boost } else { 1.0 };
                    Some(if bw >= rw { b } else { r })
                } else if diff < 0.0 {
                    Some(b)
                } else {
                    Some(r)
                }
            }
            (Some(b), None) => Some(b),
            (None, Some(r)) => Some(r),
            (None, None) => None,
        };
        let cmp = |a: &DrawTarget, b: &DrawTarget| -> std::cmp::Ordering {
            use std::cmp::Ordering::*;
            if b.draw_score > a.draw_score {
                Greater
            } else if b.draw_score < a.draw_score {
                Less
            } else if b.significance > a.significance {
                Greater
            } else if b.significance < a.significance {
                Less
            } else {
                Equal
            }
        };
        if let Some(t) = top1 {
            let t1 = cands.remove(t);
            cands.sort_by(cmp);
            cands.insert(0, t1);
        } else {
            cands.sort_by(cmp);
        }
        if let Some((tp, td, _)) = self.draw_top1 {
            let tol = atr * dcfg.hysteresis_tol_atr;
            let inc = cands
                .iter()
                .position(|c| c.dir == td && (c.price - tp).abs() <= tol);
            if let Some(i) = inc {
                if i > 0 {
                    let challenger = cands[0].draw_score;
                    let incumbent = cands[i].draw_score;
                    if challenger < incumbent * dcfg.hysteresis {
                        let it = cands.remove(i);
                        cands.insert(0, it);
                    }
                }
            }
        }
        let keep = dcfg.keep.max(0) as usize;
        cands.truncate(keep);
        let n1 = dcfg.one_sided_n.max(1) as usize;
        if cands.len() > n1 {
            let d0 = cands[0].dir;
            let one_sided = cands[1..n1].iter().all(|c| c.dir == d0);
            if one_sided {
                let splice = (n1..cands.len()).find(|&i| cands[i].dir != d0);
                if let Some(s) = splice {
                    let opp = cands.remove(s);
                    let replaced = cands.remove(n1 - 1);
                    cands.insert(n1 - 1, opp);
                    cands.push(replaced);
                    cands.truncate(keep);
                }
            }
        }
        if let Some(c0) = cands.first() {
            self.draw_top1 = Some((c0.price, c0.dir, c0.draw_score));
        }
        self.draw_map = Some(DrawMap {
            ts,
            price,
            atr,
            targets: cands,
        });
    }

    // ── Day tracker ─────────────────────────────────────────────────────────

    /// The forming UTC day's running aggregate.
    pub fn day(&self) -> Option<&Day> {
        self.day_forming.as_ref()
    }

    fn day_process(&mut self, c: &Candle) -> Option<Day> {
        let day_ms = (secs(c) * 1000 / 86_400_000) * 86_400_000;
        match self.day_forming.as_mut() {
            Some(d) if d.day_ms == day_ms => {
                if c.high > d.high {
                    d.high = c.high;
                }
                if c.low < d.low {
                    d.low = c.low;
                }
                d.close = c.close;
                None
            }
            Some(d) => {
                let prev = *d;
                self.day_forming = Some(Day {
                    day_ms,
                    open: c.open,
                    high: c.high,
                    low: c.low,
                    close: c.close,
                });
                Some(prev)
            }
            None => {
                self.day_forming = Some(Day {
                    day_ms,
                    open: c.open,
                    high: c.high,
                    low: c.low,
                    close: c.close,
                });
                None
            }
        }
    }

    // ── Per-candle driver ───────────────────────────────────────────────────

    /// Step every service for one completed candle, up to the strategy's
    /// first hook. Order: history + ATR; day tracker and sessions (base bars);
    /// swing / gap / break detection; swings → levels; equal levels; gap
    /// lifecycle; sweeps. The strategy then sees the events; after its hook
    /// the caller runs [`Scanner::rebuild_draw`] and [`Scanner::after_hooks`].
    pub fn process(&mut self, c: &Candle) -> BarEvents {
        let tf = c.timeframe;
        let span = match self.spans.get(&tf) {
            Some(&s) => s,
            None => {
                let s = tf_span_secs(tf);
                self.spans.insert(tf, s);
                s
            }
        };
        if let Err(at) = self.seen_tfs.binary_search(&(span, tf)) {
            self.seen_tfs.insert(at, (span, tf));
        }
        self.bar_close = secs(c) + span;
        let cap = self.ring_cap;
        let ring = self.rings.entry(tf).or_insert_with(|| VecDeque::with_capacity(cap + 1));
        ring.push_back(c.clone());
        while ring.len() > cap {
            ring.pop_front();
        }
        let atr = if ring.len() > 2 {
            let a = atr_of(ring, self.cfg.primitives.atr_period);
            self.atr_cache.insert(tf, a);
            a
        } else {
            self.atr_cache.get(&tf).copied().unwrap_or(0.0)
        };
        self.candle_count += 1;
        if atr > 0.0 {
            self.last_atr = atr;
        }
        let is_base = tf == self.base_tf;
        if is_base {
            self.base_count += 1;
        }

        let day_closed = if self.cfg.day_tracker && is_base {
            self.day_process(c)
        } else {
            None
        };

        // What this bar's extremes traded into, read before this bar updates
        // the level and gap books.
        let zones = if self.cfg.structure.enabled {
            let z = self.bar_zones(c, atr);
            self.mark_ce_hits(c);
            z
        } else {
            BarZones::default()
        };

        // Session and period extremes are tracked on base bars only. An HTF
        // composite carries its period-start stamp and arrives after the base
        // bar that closed it, so feeding it here would read a stamp from
        // inside a session that already ended, reopen it, and emit the
        // session's extremes a second time when the next base bar closes it
        // again; across a day boundary it flips the session date backwards
        // the same way and re-emits the previous day's high and low. The base
        // bars already carry every price an HTF bar is built from.
        if is_base {
            self.session_process(c);
        }

        let ring = self.rings.get(&tf).unwrap();
        let swings = self.detect_swings(ring, tf);
        let fvgs = self.detect_fvgs(ring, tf);
        let breaks = self.detect_structure(ring, tf, atr, c);
        for s in &swings {
            self.add_signal(s.clone());
        }
        for s in &fvgs {
            self.add_signal(s.clone());
        }
        for s in &breaks {
            self.add_signal(s.clone());
        }
        let ts = secs(c);
        for s in &swings {
            let (side, src) = match s.kind {
                SignalKind::SwingHigh => (Side::Bsl, self.src_swing_high),
                _ => (Side::Ssl, self.src_swing_low),
            };
            self.add_level(s.level, side, src, s.tf, s.ts, 1, atr);
        }
        self.eq_process(c, atr);
        for s in &fvgs {
            self.fvg_add(s, atr);
        }
        self.fvg_process(c);
        let sweeps = self.detect_sweeps(c, atr);
        let structure = if self.cfg.structure.enabled {
            let ev = self.structure.process(tf, ts, c.high, c.low, c.close, atr, zones);
            if !ev.is_empty() {
                self.trace_structure(&ev);
            }
            ev
        } else {
            Vec::new()
        };
        self.last_structure = structure.clone();

        let draw_due = self
            .cfg
            .draw
            .as_ref()
            .map(|d| {
                d.enabled
                    && is_base
                    && atr > 0.0
                    && ((d.every > 0 && self.base_count % d.every == 0) || !sweeps.is_empty())
            })
            .unwrap_or(false);

        BarEvents {
            atr,
            sweeps,
            breaks: breaks
                .iter()
                .map(|s| Break {
                    tf: s.tf,
                    ts: s.ts,
                    level: s.level,
                    dir: s.dir,
                })
                .collect(),
            day_closed,
            draw_due,
            structure,
        }
    }

    // ── Market structure ────────────────────────────────────────────────────

    /// Higher-timeframe levels and gaps, and same-or-higher opposing gaps,
    /// that this bar's high / low traded into. Only a bar that could be a
    /// swing (beyond the previous bar on that side) is checked.
    fn bar_zones(&self, c: &Candle, atr: f64) -> BarZones {
        let tf = c.timeframe;
        let ts = secs(c);
        let mut z = BarZones::default();
        let Some(ring) = self.rings.get(&tf) else { return z };
        let n = ring.len();
        if n < 2 {
            return z;
        }
        let prev = &ring[n - 2];
        let (cand_h, cand_l) = (c.high > prev.high, c.low < prev.low);
        if !cand_h && !cand_l {
            return z;
        }
        let rank = tf_rank(tf);
        let sc = &self.cfg.structure;
        let htf_rank = sc
            .htf_map
            .get(tf_name(tf).as_ref())
            .map(|h| tf_rank(tf_id(h)))
            .unwrap_or(i64::MAX);
        for &i in &self.fvg_active {
            let f = &self.fvgs[i];
            if f.is_inverted_kind
                || !matches!(f.status, FvgStatus::Unmitigated | FvgStatus::Mitigated)
                || f.ts >= ts
            {
                continue;
            }
            let (lo, hi) = (f.near.min(f.far), f.near.max(f.far));
            // Size is judged on the gap's own timeframe: a 2-point 15m gap
            // is a sliver even when the 1m ATR is 2 points.
            let gap_atr = self.atr_cache.get(&f.tf).copied().filter(|a| *a > 0.0).unwrap_or(atr);
            if hi - lo < sc.min_gap_atr * gap_atr {
                continue;
            }
            let fr = tf_rank(f.tf);
            let what = || format!("{} fvg {}-{} ce {}", tf_name(f.tf), lo, hi, f.ce);
            // Touching a gap is not a reaction; mitigating it is. The bar must
            // be the first to reach the gap's CE (the gap was unmitigated
            // before it) and must not close through the far edge. Rebalanced
            // also needs the extreme itself to stay inside the gap.
            if f.status != FvgStatus::Unmitigated || self.ce_hit.get(&f.id).is_some_and(|&t| t < ts) {
                continue;
            }
            if f.dir == Direction::Bear && cand_h && c.high >= f.ce && c.close <= hi {
                if fr >= htf_rank && z.htf_high.is_none() {
                    z.htf_high = Some(what());
                }
                if fr >= rank && c.high <= hi && z.rebal_high.is_none() {
                    z.rebal_high = Some(what());
                }
            }
            if f.dir == Direction::Bull && cand_l && c.low <= f.ce && c.close >= lo {
                if fr >= htf_rank && z.htf_low.is_none() {
                    z.htf_low = Some(what());
                }
                if fr >= rank && c.low >= lo && z.rebal_low.is_none() {
                    z.rebal_low = Some(what());
                }
            }
        }
        for l in self.lists.iter().flat_map(|s| s.levels.iter()) {
            if l.status != Status::Active || l.ts >= ts || !(c.low <= l.price && l.price <= c.high) {
                continue;
            }
            // This bar is the one that reached the level.
            let need_h = l.side == Side::Bsl && cand_h && z.htf_high.is_none() && prev.high < l.price;
            let need_l = l.side == Side::Ssl && cand_l && z.htf_low.is_none() && prev.low > l.price;
            if !need_h && !need_l {
                continue;
            }
            let name = self.source_name(l.source);
            if tf_rank(l.tf) >= htf_rank || sc.htf_sources.iter().any(|s| s == name) {
                let what = Some(format!("{} {} {}", tf_name(l.tf), name, l.price));
                if need_h {
                    z.htf_high = what;
                } else {
                    z.htf_low = what;
                }
            }
        }
        z
    }

    fn mark_ce_hits(&mut self, c: &Candle) {
        let ts = secs(c);
        for &i in &self.fvg_active {
            let f = &self.fvgs[i];
            if f.ts >= ts || f.is_inverted_kind {
                continue;
            }
            let hit = match f.dir {
                Direction::Bear => c.high >= f.ce,
                Direction::Bull => c.low <= f.ce,
            };
            if hit {
                self.ce_hit.entry(f.id).or_insert(ts);
            }
        }
        if self.ce_hit.len() > 4 * self.fvg_active.len() + 256 {
            let live: rustc_hash::FxHashSet<i64> = self.fvg_active.iter().map(|&i| self.fvgs[i].id).collect();
            self.ce_hit.retain(|id, _| live.contains(id));
        }
    }

    fn trace_structure(&self, ev: &[MsEvent]) {
        let Some(t) = &self.trace else { return };
        if !t.on() {
            return;
        }
        for e in ev {
            let (k, o) = match e {
                MsEvent::Tier { from: None, .. } => ("ms.tier", "st"),
                MsEvent::Tier { .. } => ("ms.tier", "promote"),
                MsEvent::Taken { .. } => ("ms.taken", "taken"),
            };
            let p = e.point();
            let mut v = ms_point_json(p, t);
            if let MsEvent::Tier { from: Some(f), .. } = e {
                v["from"] = json!(f);
            }
            t.record(k, "ms", &ms_run(p, t), None, Some(o), v, None);
        }
    }

    /// This bar's structure events (empty on bars of other timeframes).
    pub fn structure_events(&self) -> &[MsEvent] {
        &self.last_structure
    }

    /// Kept structure points of `tf`, one side, `min_tier` and up, newest first.
    pub fn structure_points(&self, tf: u16, high: bool, min_tier: u8) -> Vec<&MsPoint> {
        self.structure.points_of(tf, high, min_tier)
    }

    /// Record this bar's sweeps for the recency boost and rebuild the draw
    /// map when due. Call between the strategy's detection hook and its
    /// scoring hook, once per bar.
    pub fn rebuild_draw(&mut self, c: &Candle, ev: &BarEvents) {
        let Some(window) = self.cfg.draw.as_ref().filter(|d| d.enabled).map(|d| d.sweep_window_secs) else {
            return;
        };
        self.recent_sweeps.extend(ev.sweeps.iter().cloned());
        if !ev.draw_due {
            return;
        }
        let ts = secs(c);
        let cutoff = ts - window;
        self.recent_sweeps.retain(|s| s.start_ts >= cutoff);
        self.build_draw(c.close, ev.atr, ts);
        if let (Some(t), Some(dm)) = (&self.trace, &self.draw_map) {
            if t.on() {
                let targets: Vec<Value> = dm
                    .targets
                    .iter()
                    .map(|x| {
                        json!([
                            x.level_id,
                            x.price,
                            if x.dir == Direction::Bull { "bull" } else { "bear" },
                            x.distance_atr,
                            x.significance,
                            x.draw_score
                        ])
                    })
                    .collect();
                t.record(
                    "cx.draw",
                    "draw",
                    "CX.draw",
                    None,
                    None,
                    json!({"price": dm.price, "atr": dm.atr, "targets": targets}),
                    None,
                );
            }
        }
    }

    /// The registry maintenance that follows the strategy's hooks: retest
    /// refresh on every bar; decay and pruning on base bars, counted in base
    /// bars.
    pub fn after_hooks(&mut self, c: &Candle, atr: f64) {
        if self.cfg.levels.refresh_atr > 0.0 && atr > 0.0 {
            self.refresh_on_retest(c, atr);
        }
        if c.timeframe != self.base_tf {
            return;
        }
        let de = self.cfg.levels.decay_every;
        if de > 0 && self.base_count % de == 0 {
            self.tick_decay();
        }
        let pe = self.cfg.levels.prune_every;
        if pe > 0 && self.base_count % pe == 0 {
            self.prune_levels();
            self.fvg_rebuild_active();
            self.prune_signals();
        }
    }

    /// Discard every derived detector state and re-derive it by replaying
    /// `tape` — the trailing window of raw candles, in ARRIVAL order — into a
    /// fresh scanner on the same config.
    ///
    /// Age horizons bound how OLD a surviving object may be; they do not make
    /// the surviving SET a function of recent data alone. A level born 80 days
    /// ago that accumulated six touches and absorbed two cluster neighbours
    /// sits inside a 90-day age bound and is still unreconstructible by a run
    /// that only saw the last 30 days. That is why two warmup depths take
    /// different trades. Re-deriving from raw candles closes the gap: after a
    /// rebuild the state is a pure function of (trailing K bars, config), so
    /// any two runs whose tapes agree hold identical state.
    ///
    /// Doing it through a real `Scanner` rather than a bespoke re-derivation is
    /// deliberate — it is correct by construction and cannot drift from the
    /// live pipeline, because it IS the live pipeline.
    ///
    /// Arrival order matters and a timestamp sort would be wrong: an HTF
    /// composite carries its PERIOD-START stamp, so sorting would feed a 4h bar
    /// before the 1m bars it was built from and the replay would not reproduce
    /// the live interleave.
    ///
    /// `wake` / `wake_book` are strategy-set arming bits, not bar-derived
    /// state, so they are carried across rather than re-derived — a fresh
    /// scanner starts with them empty, which would silently mute every
    /// `on_bar(wake)` hook the script had registered.
    ///
    /// The trace sink is carried across the same way, after the replay: the
    /// replay into the fresh scanner runs with no sink, so a rebuild writes no
    /// records for history it re-derives. The sink's epoch advances, because
    /// the fresh scanner's level ids restart from zero.
    pub fn rebuild_from(&mut self, tape: &[Candle]) {
        let mut fresh = Scanner::new(self.cfg.clone());
        for c in tape {
            let ev = fresh.process(c);
            fresh.rebuild_draw(c, &ev);
            fresh.after_hooks(c, ev.atr);
        }
        fresh.wake = std::mem::take(&mut self.wake);
        fresh.wake_book = self.wake_book;
        fresh.trace = self.trace.take();
        if let Some(t) = &fresh.trace {
            t.bump_epoch();
        }
        *self = fresh;
    }

    /// Attach (or detach) a decision-trace sink.
    pub fn set_trace(&mut self, trace: Option<TraceHandle>) {
        self.trace = trace;
    }

    /// The attached trace sink, if any.
    pub fn trace(&self) -> Option<&TraceHandle> {
        self.trace.as_ref()
    }

    /// Write `snap.levels` (every active level) and `snap.dev` (every open
    /// developing crossing on an active level) to `sink`, rows in the field
    /// order of [`crate::trace::SNAP_LEVEL_FIELDS`] and
    /// [`crate::trace::SNAP_DEV_FIELDS`].
    pub fn trace_snapshot(&self, sink: &TraceSink) {
        if !sink.on() {
            return;
        }
        let epoch = sink.epoch();
        let levels: Vec<Value> = self
            .all_levels()
            .filter(|l| l.status == Status::Active)
            .map(|l| {
                json!([
                    l.id,
                    l.price,
                    l.side.as_str(),
                    self.source_name(l.source),
                    sink.tf_name(l.tf),
                    l.ts,
                    l.touch,
                    l.sig,
                    l.decay as f64,
                    l.last_touch,
                    l.developing,
                    l.list.name(),
                    l.born,
                    l.swept_on.iter().map(|&t| sink.tf_name(t)).collect::<Vec<_>>()
                ])
            })
            .collect();
        sink.record("snap.levels", "", "", None, None, json!({"epoch": epoch, "levels": levels}), None);
        let mut devs: Vec<(&(i64, u16), &Developing)> = self
            .developing
            .iter()
            .filter(|((lid, _), _)| self.level(*lid).is_some_and(|l| l.status == Status::Active))
            .collect();
        devs.sort_by_key(|((lid, tf), d)| (*lid, *tf, d.start_ts));
        let dev: Vec<Value> = devs
            .into_iter()
            .map(|((lid, tf), d)| {
                json!([*lid, sink.tf_name(*tf), d.start_ts, d.extreme_price, d.extreme_ts, d.count])
            })
            .collect();
        sink.record("snap.dev", "", "", None, None, json!({"epoch": epoch, "dev": dev}), None);
        if self.cfg.structure.enabled {
            // Every kept IT+ point, and the newest STs of each ladder.
            let all = self.structure.points();
            let mut st_count: FxHashMap<(u16, bool), usize> = FxHashMap::default();
            let mut rows: Vec<Value> = Vec::new();
            for p in all.iter().rev() {
                if p.tier == 0 {
                    let n = st_count.entry((p.tf, p.high)).or_default();
                    *n += 1;
                    if *n > SNAP_MS_ST {
                        continue;
                    }
                }
                rows.push(ms_point_json(p, sink));
            }
            rows.reverse();
            sink.record("snap.ms", "", "", None, None, json!({"points": rows}), None);
        }
    }

    pub fn candle_count(&self) -> i64 {
        self.candle_count
    }

    /// The most recent positive ATR seen on any timeframe.
    pub fn last_atr(&self) -> f64 {
        self.last_atr
    }

    /// Sizes of the live structures: (levels kept, active levels, gaps kept,
    /// active gaps, signals kept). The per-bar cost scales with the active
    /// counts, so a registry that never expires shows up here.
    pub fn sizes(&self) -> (usize, usize, usize, usize, usize) {
        let all = || self.lists.iter().flat_map(|s| s.levels.iter());
        (
            all().count(),
            all().filter(|l| l.status == Status::Active).count(),
            self.fvgs.len(),
            self.fvg_active.len(),
            self.signals.len(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;

    fn cfg() -> ScannerCfg {
        let mut base = HashMap::new();
        base.insert("pdh".to_string(), 4.0);
        base.insert("pdl".to_string(), 4.0);
        base.insert("swing_high".to_string(), 1.0);
        base.insert("swing_low".to_string(), 1.0);
        base.insert("session_high".to_string(), 3.0);
        let mut tf_mult = HashMap::new();
        tf_mult.insert("1m".to_string(), 1.0);
        tf_mult.insert("1h".to_string(), 2.0);
        let mut draw_sources = HashMap::new();
        draw_sources.insert("pdh".to_string(), 6.0);
        draw_sources.insert("pdl".to_string(), 6.0);
        ScannerCfg {
            base_tf: "1m".into(),
            primitives: PrimitivesCfg {
                atr_period: 3,
                swing_lookback: 1,
                fvg_min_gap_pct: 0.0,
                structure_min_displacement_atr: 0.0,
                signals_cap: 2000,
                swing_high_source: "swing_high".into(),
                swing_low_source: "swing_low".into(),
            },
            significance: SignificanceCfg {
                base,
                default_score: 1.0,
                tf_scaled: vec!["swing_high".into(), "swing_low".into()],
                tf_mult,
                touch_bonus: vec![(2, 1.0), (3, 2.0)],
            },
            levels: LevelsCfg {
                cluster_atr_tolerance: 0.5,
                decay_candles: 2.0,
                sig_decay_mult: 1.0,
                sig_decay_min_sig: 0.0,
                refresh_atr: 0.0,
                decay_every: 1,
                prune_every: 1000,
                tf_minutes: HashMap::new(),
            },
            sweep: SweepCfg {
                noise_atr: 0.0,
                max_multi_candle: 3,
                min_level_sig: 0.0,
            },
            sessions: SessionsCfg::default(),
            equal_levels: None,
            fvg: FvgCfg {
                cap: 500,
                cap_overshoot: 50,
                merge: true,
                merge_tol_atr: 0.05,
                mirrored_bear_edges: false,
            },
            draw: Some(DrawCfg {
                enabled: true,
                every: 1,
                dist_cap_atr: 20.0,
                sweep_window_secs: 3600,
                boost_min_magnitude: 1.0,
                boost: 1.5,
                quantum_atr: 0.1,
                sources: draw_sources,
                fvg_sig: HashMap::new(),
                top_min_sig: 3.0,
                tie_atr: 0.3,
                hysteresis: 1.10,
                hysteresis_tol_atr: 0.1,
                keep: 10,
                one_sided_n: 5,
            }),
            day_tracker: true,
            structure: Default::default(),
        }
    }

    fn candle(ts: i64, o: f64, h: f64, l: f64, c: f64) -> Candle {
        Candle {
            asset: 0,
            timeframe: tf_id("1m"),
            open: o,
            high: h,
            low: l,
            close: c,
            volume: 0.0,
            timestamp: DateTime::from_timestamp(ts, 0).unwrap().naive_utc(),
            complete: true,
        }
    }

    fn candle_tf(tf: &str, ts: i64, o: f64, h: f64, l: f64, c: f64) -> Candle {
        Candle { timeframe: tf_id(tf), ..candle(ts, o, h, l, c) }
    }

    fn count_source(sc: &Scanner, src: &str) -> usize {
        sc.all_levels().filter(|l| l.status == Status::Active && sc.source_name(l.source) == src).count()
    }

    /// An HTF composite arrives after the base bar that closed it, carrying
    /// its period-start stamp. Fed to the session tracker it would reopen a
    /// session that had just ended and emit its extremes twice.
    #[test]
    fn a_late_htf_bar_does_not_reopen_an_ended_session() {
        let mut c = cfg();
        c.sessions = SessionsCfg {
            enabled: true,
            tz_offset_secs: 0,
            sessions: vec![SessionSpec { name: "s".into(), start_hour: 1, end_hour: 2 }],
            open_marks: vec![],
        };
        let mut sc = Scanner::new(c);
        for m in 0..60 {
            let p = 100.0 + (m as f64 / 7.0).sin();
            sc.process(&candle(3600 + m * 60, p, p + 0.5, p - 0.5, p));
        }
        sc.process(&candle(7200, 100.0, 100.2, 99.8, 100.0));
        assert_eq!(count_source(&sc, "session_high"), 1);
        // The 01:00 hourly composite closes with the 02:00 base bar.
        sc.process(&candle_tf("1h", 3600, 100.0, 101.5, 98.5, 100.0));
        sc.process(&candle(7260, 100.0, 100.2, 99.8, 100.0));
        assert_eq!(count_source(&sc, "session_high"), 1, "one session, one high");
        assert_eq!(count_source(&sc, "session_low"), 1);
    }

    #[test]
    fn equal_swing_extremes_yield_one_swing_at_the_first_bar() {
        // lookback 1. Bars 1 and 2 share low 9.0 and high 12.0: the old rule
        // (centre == window extreme) marked both; only bar 1 is a swing now.
        let sc = Scanner::new(cfg());
        let bars = [
            candle(0, 10.5, 11.0, 10.0, 10.5),
            candle(60, 10.5, 12.0, 9.0, 10.0),
            candle(120, 10.0, 12.0, 9.0, 10.0),
            candle(180, 10.5, 11.0, 10.0, 10.5),
        ];
        let kinds = |w: &[Candle]| -> Vec<(SignalKind, i64)> {
            let ring: VecDeque<Candle> = w.iter().cloned().collect();
            sc.detect_swings(&ring, tf_id("1m")).iter().map(|s| (s.kind, s.ts)).collect()
        };
        let first = kinds(&bars[0..3]);
        assert!(first.contains(&(SignalKind::SwingLow, 60)), "{first:?}");
        assert!(first.contains(&(SignalKind::SwingHigh, 60)), "{first:?}");
        assert!(kinds(&bars[1..4]).is_empty(), "tied second bar is not a swing");
    }

    #[test]
    fn significance_scales_swings_by_timeframe_and_touch() {
        let sc = Scanner::new(cfg());
        let sh = sc.sources.by_name["swing_high"];
        let pdh = sc.sources.by_name["pdh"];
        assert_eq!(sc.significance(sh, tf_id("1m"), 1), 1.0);
        assert_eq!(sc.significance(sh, tf_id("1h"), 1), 2.0);
        assert_eq!(sc.significance(sh, tf_id("1h"), 2), 3.0);
        assert_eq!(sc.significance(sh, tf_id("1h"), 5), 4.0);
        assert_eq!(sc.significance(pdh, tf_id("1h"), 1), 4.0);
    }

    #[test]
    fn levels_merge_within_the_cluster_tolerance_only_with_an_atr() {
        let mut sc = Scanner::new(cfg());
        let tf = tf_id("1m");
        let a = sc.add_level_named(100.0, Side::Bsl, "pdh", tf, 0, 1, 1.0);
        let b = sc.add_level_named(100.4, Side::Bsl, "pdh", tf, 10, 1, 1.0);
        assert_eq!(a, b, "within 0.5 * atr merges");
        assert_eq!(sc.level(a).unwrap().touch, 2);
        assert_eq!(sc.level(a).unwrap().sig, 5.0, "touch bonus applied on merge");
        let c = sc.add_level_named(100.4, Side::Ssl, "pdl", tf, 10, 1, 1.0);
        assert_ne!(a, c, "other side never merges");
        let d = sc.add_level_named(100.1, Side::Bsl, "pdh", tf, 10, 1, 0.0);
        assert_ne!(a, d, "no atr, no merge");
    }

    #[test]
    fn a_crossed_level_becomes_a_sweep_when_price_comes_back() {
        let mut sc = Scanner::new(cfg());
        let tf = tf_id("1m");
        sc.add_level_named(100.0, Side::Bsl, "pdh", tf, 0, 1, 0.0);
        let ev = sc.process(&candle(60, 99.0, 101.0, 98.0, 100.5));
        assert!(ev.sweeps.is_empty(), "a developing sweep is not final");
        let ev = sc.process(&candle(120, 99.8, 99.8, 99.0, 99.5));
        assert_eq!(ev.sweeps.len(), 1);
        let s = &ev.sweeps[0];
        assert_eq!(s.dir, Direction::Bear);
        assert_eq!(s.extreme_price, 101.0);
        assert_eq!(s.start_ts, 60);
        assert_eq!(s.level_source, "pdh");
        assert!(sc.levels_beyond(tf, Side::Bsl, 0.0, 0.0).is_empty(), "swept levels leave the base view");
    }

    #[test]
    fn a_persistent_crossing_finalizes_at_max_multi_candle() {
        let mut sc = Scanner::new(cfg());
        let tf = tf_id("1m");
        sc.add_level_named(100.0, Side::Ssl, "pdl", tf, 0, 1, 0.0);
        let mut n = 0;
        for i in 0..3 {
            let ev = sc.process(&candle(60 * (i + 1), 100.0, 100.0, 99.0 - i as f64, 99.5));
            n += ev.sweeps.len();
            if i < 2 {
                assert_eq!(n, 0);
            }
        }
        assert_eq!(n, 1);
    }

    #[test]
    fn swings_and_gaps_feed_the_registry_and_the_tracker() {
        let mut sc = Scanner::new(cfg());
        // A bullish gap: c1 high 101 < c3 low 103, centre bar is a swing low.
        sc.process(&candle(60, 100.0, 101.0, 99.0, 100.5));
        sc.process(&candle(120, 100.5, 101.5, 98.0, 101.0));
        sc.process(&candle(180, 103.0, 104.0, 103.0, 103.5));
        let f = sc.fvgs_since(tf_id("1m"), Direction::Bull, false, 0);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].near, 103.0);
        assert_eq!(f[0].far, 101.0);
        assert_eq!(f[0].c1_stop, Some(99.0));
        // The swing low at 98 is now a sell-side level.
        let below = sc.levels_beyond(tf_id("1m"), Side::Ssl, 100.0, 0.0);
        assert_eq!(below.len(), 1);
        assert_eq!(below[0].price, 98.0);
        // A body trading through the far edge inverts the gap.
        sc.process(&candle(240, 103.0, 103.0, 100.0, 100.5));
        assert_eq!(sc.fvg(0).unwrap().status, FvgStatus::Inverted);
        let inv = sc.fvgs_since(tf_id("1m"), Direction::Bear, true, 0);
        assert_eq!(inv.len(), 1);
        assert_eq!(inv[0].near, 103.0);
    }

    fn mirrored_cfg(on: bool) -> ScannerCfg {
        let mut c = cfg();
        c.fvg.mirrored_bear_edges = on;
        c
    }

    /// A bearish gap: c1 low 99 > c3 high 97, so the gap is 97..99.
    fn bear_gap(sc: &mut Scanner) {
        sc.process(&candle(60, 100.0, 101.0, 99.0, 99.5));
        sc.process(&candle(120, 99.5, 102.0, 98.5, 98.8));
        sc.process(&candle(180, 96.5, 97.0, 96.0, 96.5));
    }

    #[test]
    fn bear_gap_edges_legacy_and_mirrored() {
        // Off: the historical construction (near = top, far = bottom).
        let mut sc = Scanner::new(mirrored_cfg(false));
        bear_gap(&mut sc);
        let f = sc.fvgs_since(tf_id("1m"), Direction::Bear, false, 0);
        assert_eq!(f.len(), 1);
        assert_eq!((f[0].near, f[0].far), (99.0, 97.0));
        assert_eq!(f[0].c1_stop, Some(101.0));
        // On: near = the bottom a retrace from below reaches first.
        let mut sc = Scanner::new(mirrored_cfg(true));
        bear_gap(&mut sc);
        let f = sc.fvgs_since(tf_id("1m"), Direction::Bear, false, 0);
        assert_eq!(f.len(), 1);
        assert_eq!((f[0].near, f[0].far), (97.0, 99.0));
        assert_eq!(f[0].ce, 98.0);
        assert_eq!(f[0].c1_stop, Some(101.0));
    }

    #[test]
    fn legacy_bear_gap_inverts_on_a_body_into_its_bottom() {
        let mut sc = Scanner::new(mirrored_cfg(false));
        bear_gap(&mut sc);
        // Body 96.8..97.5 pokes above the bottom (97) only.
        sc.process(&candle(240, 96.8, 97.6, 96.7, 97.5));
        assert_eq!(sc.fvg(0).unwrap().status, FvgStatus::Inverted);
    }

    #[test]
    fn mirrored_bear_gap_mitigates_then_inverts_through_its_top() {
        let mut sc = Scanner::new(mirrored_cfg(true));
        bear_gap(&mut sc);
        // Same body into the bottom, wick past the CE (98): mitigated only.
        sc.process(&candle(240, 96.8, 98.2, 96.7, 97.5));
        assert_eq!(sc.fvg(0).unwrap().status, FvgStatus::Mitigated);
        // A body closing above the top (99) inverts it into a bull IFVG with
        // the bull edge order (near = top, far = bottom).
        sc.process(&candle(300, 98.0, 99.8, 97.9, 99.5));
        assert_eq!(sc.fvg(0).unwrap().status, FvgStatus::Inverted);
        // (The 240 bar also formed a small bear gap that inverts here too;
        // the one spawned from the 97..99 gap is the one checked.)
        let inv = sc.fvgs_since(tf_id("1m"), Direction::Bull, true, 0);
        assert!(inv.iter().any(|f| (f.near, f.far) == (99.0, 97.0)), "{inv:?}");
    }

    #[test]
    fn mirrored_bull_inversion_spawns_a_bottom_near_bear_ifvg() {
        for (on, want) in [(false, (103.0, 101.0)), (true, (101.0, 103.0))] {
            let mut sc = Scanner::new(mirrored_cfg(on));
            sc.process(&candle(60, 100.0, 101.0, 99.0, 100.5));
            sc.process(&candle(120, 100.5, 101.5, 98.0, 101.0));
            sc.process(&candle(180, 103.0, 104.0, 103.0, 103.5));
            // Bull gaps are unaffected by the knob.
            let f = sc.fvgs_since(tf_id("1m"), Direction::Bull, false, 0);
            assert_eq!((f[0].near, f[0].far), (103.0, 101.0));
            sc.process(&candle(240, 103.0, 103.0, 100.0, 100.5));
            let inv = sc.fvgs_since(tf_id("1m"), Direction::Bear, true, 0);
            assert_eq!(inv.len(), 1);
            assert_eq!((inv[0].near, inv[0].far), want, "mirrored = {on}");
        }
    }

    #[test]
    fn the_knob_parses_from_a_script_map_and_defaults_off() {
        let m = |extra: &str| {
            let src = format!(
                r#"#{{ primitives: #{{ atr_period: 14, swing_lookback: 5, fvg_min_gap_pct: 0, structure_min_displacement_atr: 1 }},
                     significance: #{{}}, levels: #{{ cluster_atr_tolerance: 0.3, decay_candles: 500 }},
                     sweep: #{{ noise_atr: 1.0, max_multi_candle: 3 }}, fvg: #{{ cap: 500 {extra} }} }}"#
            );
            let d: rhai::Dynamic = rhai::Engine::new().eval(&src).unwrap();
            rhai::serde::from_dynamic::<ScannerCfg>(&d).unwrap()
        };
        assert!(!m("").fvg.mirrored_bear_edges);
        assert!(m(", mirrored_bear_edges: true").fvg.mirrored_bear_edges);
    }

    #[test]
    fn stacked_gaps_merge_into_one_zone() {
        let mut sc = Scanner::new(cfg());
        sc.process(&candle(60, 100.0, 101.0, 99.0, 100.5));
        sc.process(&candle(120, 100.5, 101.5, 98.0, 101.0));
        sc.process(&candle(180, 103.0, 104.0, 103.0, 103.5)); // gap 101-103
        sc.process(&candle(240, 104.0, 107.0, 104.0, 106.5)); // gap 101.5-104 overlaps
        let f = sc.fvgs_since(tf_id("1m"), Direction::Bull, false, 0);
        assert_eq!(f.len(), 1, "one zone");
        assert_eq!((f[0].near, f[0].far, f[0].ce), (104.0, 101.0, 102.5));
        assert_eq!(f[0].c1_stop, Some(98.0));
        assert_eq!(f[0].pieces.len(), 2);
        assert_eq!((f[0].pieces[0].near, f[0].pieces[0].far), (103.0, 101.0));
        assert_eq!((f[0].pieces[1].near, f[0].pieces[1].far, f[0].pieces[1].c1_stop), (104.0, 101.5, Some(98.0)));

        // Bear gaps keep the engine's orientation after a merge.
        let mut sc = Scanner::new(cfg());
        sc.process(&candle(60, 110.0, 111.0, 109.0, 109.5));
        sc.process(&candle(120, 109.5, 112.0, 108.5, 109.0));
        sc.process(&candle(180, 107.0, 107.0, 106.0, 106.5)); // gap 107-109
        sc.process(&candle(240, 106.0, 106.0, 104.0, 104.5)); // gap 106-108.5
        let b = sc.fvgs_since(tf_id("1m"), Direction::Bear, false, 0);
        assert_eq!(b.len(), 1);
        let n = sc.fvg(b[0].id).unwrap();
        assert_eq!((n.near, n.far), (109.0, 106.0));

        let mut c = cfg();
        c.fvg.merge = false;
        let mut sc = Scanner::new(c);
        sc.process(&candle(60, 100.0, 101.0, 99.0, 100.5));
        sc.process(&candle(120, 100.5, 101.5, 98.0, 101.0));
        sc.process(&candle(180, 103.0, 104.0, 103.0, 103.5));
        sc.process(&candle(240, 104.0, 107.0, 104.0, 106.5));
        assert_eq!(sc.fvgs_since(tf_id("1m"), Direction::Bull, false, 0).len(), 2);
    }

    #[test]
    fn a_mirrored_bear_zone_and_its_pieces_share_one_edge_order() {
        let mut sc = Scanner::new(mirrored_cfg(true));
        sc.process(&candle(60, 110.0, 111.0, 109.0, 109.5));
        sc.process(&candle(120, 109.5, 112.0, 108.5, 109.0));
        sc.process(&candle(180, 107.0, 107.0, 106.0, 106.5)); // gap 107-109
        sc.process(&candle(240, 106.0, 106.0, 104.0, 104.5)); // gap 106-108.5
        let b = sc.fvgs_since(tf_id("1m"), Direction::Bear, false, 0);
        assert_eq!(b.len(), 1);
        assert_eq!((b[0].near, b[0].far), (106.0, 109.0));
        let p: Vec<_> = b[0].pieces.iter().map(|p| (p.near, p.far)).collect();
        assert_eq!(p, vec![(107.0, 109.0), (106.0, 108.5)]);
    }

    #[test]
    fn first_gap_query_honours_every_filter() {
        let mut sc = Scanner::new(cfg());
        sc.process(&candle(60, 100.0, 101.0, 99.0, 100.5));
        sc.process(&candle(120, 100.5, 101.5, 98.0, 101.0));
        sc.process(&candle(180, 103.0, 104.0, 103.0, 103.5));
        let tf = tf_id("1m");
        let inf = f64::INFINITY;
        assert!(sc.fvg_first(tf, Direction::Bull, false, 0, 0.0, -inf, inf, 0.0, -inf).is_some());
        assert!(sc.fvg_first(tf, Direction::Bull, false, 181, 0.0, -inf, inf, 0.0, -inf).is_none(), "since");
        assert!(sc.fvg_first(tf, Direction::Bull, false, 0, 5.0, -inf, inf, 0.0, -inf).is_none(), "min gap");
        assert!(sc.fvg_first(tf, Direction::Bull, false, 0, 0.0, 110.0, 120.0, 0.0, -inf).is_none(), "zone");
        assert!(sc.fvg_first(tf, Direction::Bull, false, 0, 0.0, -inf, inf, 98.0, 6.0).is_none(), "clearance");
        assert!(sc.fvg_first(tf, Direction::Bull, false, 0, 0.0, -inf, inf, 98.0, 5.0).is_some());
    }

    #[test]
    fn decay_expires_levels_in_single_precision() {
        let mut sc = Scanner::new(cfg());
        let id = sc.add_level_named(100.0, Side::Bsl, "pdh", tf_id("1m"), 0, 1, 0.0);
        sc.after_hooks(&candle(60, 1.0, 1.0, 1.0, 1.0), 1.0);
        assert_eq!(sc.level(id).unwrap().status, Status::Active, "one tick of 1/1 per candle: 1 < 2");
        assert_eq!(sc.level(id).unwrap().decay, 1.0f32);
        sc.base_count = 1; // keep the prune cadence out of it
        sc.after_hooks(&candle(120, 1.0, 1.0, 1.0, 1.0), 1.0);
        assert_eq!(sc.level(id).unwrap().status, Status::Expired);
        sc.base_count = 1000;
        sc.after_hooks(&candle(180, 1.0, 1.0, 1.0, 1.0), 1.0);
        assert!(sc.level(id).is_none(), "pruned on the cadence");
    }

    /// `cfg()` decays a level in two bars, which is right for the decay tests
    /// and useless for an invariance test: nothing survives long enough to
    /// carry a warmup difference. This is the same config with the deployed
    /// preset's horizons (500-candle decay, maintenance on the real cadence).
    fn cfg_long() -> ScannerCfg {
        let mut c = cfg();
        c.levels.decay_candles = 500.0;
        c.levels.decay_every = 10;
        c.levels.prune_every = 50;
        c.levels.cluster_atr_tolerance = 0.3;
        c.primitives.atr_period = 14;
        c.primitives.swing_lookback = 5;
        if let Some(d) = c.draw.as_mut() {
            d.every = 15;
        }
        c
    }

    /// A synthetic tape with structure: a drifting sine with a widening range,
    /// so swings, gaps, levels and sweeps all actually fire.
    fn tape(from_min: i64, to_min: i64) -> Vec<Candle> {
        let mut out = Vec::new();
        for i in from_min..to_min {
            let t = i as f64;
            // Irrational-ratio periods, so the series never repeats: a
            // periodic fixture would leave the deep prefix indistinguishable
            // from the shallow one and the control test would have no teeth.
            let mid = 100.0
                + (t / 37.0).sin() * 5.0
                + (t / 311.7).sin() * 12.0
                + (t / 1013.3).sin() * 25.0;
            let w = 0.15 + ((t / 53.0).cos() * 0.1).abs();
            let o = mid + (t / 7.0).sin() * w;
            let c = mid + (t / 11.0).cos() * w;
            out.push(candle(i * 60, o, o.max(c) + w, o.min(c) - w, c));
        }
        out
    }

    /// Everything a rebuild is meant to make reproducible, as a comparable
    /// string: the level registry, the gap store and the draw map.
    fn fingerprint(sc: &Scanner) -> String {
        let mut s = String::new();
        let mut levels: Vec<&Level> = sc.all_levels().filter(|l| l.status == Status::Active).collect();
        levels.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap().then(a.ts.cmp(&b.ts)));
        for l in levels {
            s.push_str(&format!(
                "L {:.6} {} {} {} {:?} {} {:.6} {} {:?}\n",
                l.price,
                l.side.as_str(),
                sc.source_name(l.source),
                l.tf,
                l.list,
                l.touch,
                l.sig,
                l.born,
                l.swept_on
            ));
        }
        // The whole gap store, not just the active index: a script asks
        // `fvgs_since` / `fvg_status` about gaps by id, so a store that holds
        // 420 gaps in one run and 186 in the other is two different books.
        for f in &sc.fvgs {
            s.push_str(&format!(
                "F {} {:?} {} {:.6} {:.6} {:?}\n",
                f.ts, f.dir, f.tf, f.near, f.far, f.status
            ));
        }
        for g in &sc.signals {
            s.push_str(&format!("S {:?} {} {} {:.6}\n", g.kind, g.tf, g.ts, g.level));
        }
        if let Some(d) = &sc.draw_map {
            for t in &d.targets {
                s.push_str(&format!("D {:.6} {:?} {:.6}\n", t.price, t.dir, t.draw_score));
            }
        }
        s
    }

    /// The property the rebuild exists for: two scanners that start at
    /// different times, and so warm up to different depths, hold IDENTICAL
    /// derived state once both have rebuilt past the same horizon.
    ///
    /// Age horizons alone do not give this. A level born outside the shallow
    /// run's window that accumulated touches and absorbed cluster neighbours
    /// survives its age bound in the deep run and is unreconstructible by the
    /// shallow one, so the two disagree about which levels exist at all — and
    /// a level that exists in one book and not the other is a trade taken in
    /// one book and not the other.
    #[test]
    fn rebuild_makes_state_warmup_invariant() {
        let window = &tape(0, 60 * 24 * 40);
        let deep = &tape(-60 * 24 * 40, 0);

        let mut shallow = Scanner::new(cfg_long());
        shallow.rebuild_from(window);

        let mut warm = Scanner::new(cfg_long());
        for c in deep {
            let ev = warm.process(c);
            warm.rebuild_draw(c, &ev);
            warm.after_hooks(c, ev.atr);
        }
        // Twice the history at the moment of the rebuild, same trailing window.
        warm.rebuild_from(window);

        assert_eq!(
            fingerprint(&warm),
            fingerprint(&shallow),
            "a rebuild from the same trailing window must erase the warmup difference"
        );
        assert!(
            !fingerprint(&shallow).is_empty(),
            "the fixture must actually build state, or the comparison is vacuous"
        );
    }

    /// The control: without the rebuild the same two runs DISAGREE, so the
    /// test above is not passing on an empty or trivially equal state.
    #[test]
    fn without_rebuild_state_is_not_warmup_invariant() {
        let window = &tape(0, 60 * 24 * 40);
        let deep = &tape(-60 * 24 * 40, 0);

        let step = |sc: &mut Scanner, cs: &[Candle]| {
            for c in cs {
                let ev = sc.process(c);
                sc.rebuild_draw(c, &ev);
                sc.after_hooks(c, ev.atr);
            }
        };
        let mut shallow = Scanner::new(cfg_long());
        step(&mut shallow, window);
        let mut warm = Scanner::new(cfg_long());
        step(&mut warm, deep);
        step(&mut warm, window);

        assert_ne!(
            fingerprint(&warm),
            fingerprint(&shallow),
            "control: warmup depth must still move the state without a rebuild"
        );
    }

    /// The rebuild is a swap, and `wake` / `wake_book` are strategy-set arming
    /// bits rather than bar-derived state. A fresh scanner starts with them
    /// clear, which would silently park every timeframe the script had armed.
    #[test]
    fn rebuild_carries_the_wake_bits_across() {
        let mut sc = Scanner::new(cfg_long());
        sc.wake.insert(tf_id("1m"));
        sc.wake.insert(tf_id("1h"));
        sc.wake_book = true;
        sc.rebuild_from(&tape(0, 500));
        assert!(sc.wake.contains(&tf_id("1m")));
        assert!(sc.wake.contains(&tf_id("1h")));
        assert!(sc.wake_book);
    }

    #[test]
    fn find_target_wants_the_nearest_level_past_the_minimum_reward() {
        let mut sc = Scanner::new(cfg());
        let tf = tf_id("1m");
        sc.add_level_named(101.0, Side::Bsl, "pdh", tf, 0, 1, 0.0);
        sc.add_level_named(105.0, Side::Bsl, "pdh", tf, 0, 1, 0.0);
        let (price, _, rr) = sc
            .find_target(tf, Direction::Bull, 100.0, 99.0, 2.0, 0.0)
            .unwrap();
        assert_eq!(price, 105.0);
        assert_eq!(rr, 5.0);
        assert!(sc.find_target(tf, Direction::Bull, 100.0, 99.0, 6.0, 0.0).is_none());
        assert_eq!(sc.nearest_beyond(tf, Side::Bsl, 100.0).unwrap().price, 101.0);
        assert!(sc.nearest_beyond(tf, Side::Ssl, 100.0).is_none());
    }

    #[test]
    fn the_draw_map_ranks_by_significance_over_distance() {
        let mut sc = Scanner::new(cfg());
        let tf = tf_id("1m");
        sc.add_level_named(110.0, Side::Bsl, "pdh", tf, 0, 1, 0.0);
        sc.add_level_named(97.0, Side::Ssl, "pdl", tf, 0, 1, 0.0);
        sc.add_level_named(130.0, Side::Bsl, "swing_high", tf, 0, 1, 0.0);
        sc.build_draw(100.0, 1.0, 600);
        let dm = sc.draw_map().unwrap();
        assert_eq!(dm.targets.len(), 2, "swing sources are not draw candidates");
        assert_eq!(dm.targets[0].price, 97.0, "nearer of two equal-significance levels leads");
        assert_eq!(dm.targets[0].dir, Direction::Bear);
        let (dir, conf) = sc.draw_bias().unwrap();
        assert_eq!(dir, Direction::Bear);
        assert!(conf > 0.5 && conf < 1.0);
    }

    #[test]
    fn the_day_tracker_reports_each_completed_utc_day() {
        let mut sc = Scanner::new(cfg());
        assert!(sc.process(&candle(86_400 * 10 + 60, 1.0, 2.0, 0.5, 1.5)).day_closed.is_none());
        assert!(sc.process(&candle(86_400 * 10 + 120, 1.5, 3.0, 1.0, 2.0)).day_closed.is_none());
        let ev = sc.process(&candle(86_400 * 11 + 60, 2.0, 2.5, 1.5, 2.2));
        let d = ev.day_closed.expect("a new day closes the previous one");
        assert_eq!(d.day_ms, 86_400_000 * 10);
        assert_eq!((d.open, d.high, d.low, d.close), (1.0, 3.0, 0.5, 2.0));
        assert_eq!(sc.day().unwrap().high, 2.5);
    }

    // ── Per-timeframe lists ─────────────────────────────────────────────────

    const M: i64 = 60;

    /// `cfg()` with merges effectively off, so each test sees exactly the
    /// levels it builds, and nothing decays or prunes under it.
    fn cfg_lists() -> ScannerCfg {
        let mut c = cfg();
        c.levels.cluster_atr_tolerance = 0.01;
        c.levels.decay_candles = 1e9;
        c.draw = None;
        c
    }

    fn flat(tf: &str, ts: i64, high: f64) -> Candle {
        candle_tf(tf, ts, 7470.0, high, 7469.0, 7470.0)
    }

    fn sweeps_of(ev: &BarEvents, id: i64) -> Vec<Sweep> {
        ev.sweeps.iter().filter(|s| s.level_id == id).cloned().collect()
    }

    /// The replay-debugger case: a 1m swing high (pivot 00:21, confirmed by
    /// the 00:26 bar, so known at 00:27) sits under the high the 00:15 minute
    /// printed. The 15m bar 00:15-00:30 carries that earlier high. Before
    /// per-timeframe lists, its close crossed the 1m level and the next 15m
    /// bar finalized a 15m sweep of a level that did not exist when the
    /// crossing price printed. Now the 15m view does not read the 1m list,
    /// and no 1m bar after the level's birth crossed it.
    #[test]
    fn a_1m_level_is_not_swept_by_a_15m_bar_that_printed_before_it() {
        let mut c = cfg_lists();
        c.primitives.swing_lookback = 5;
        let mut sc = Scanner::new(c);
        let day = 86_400 * 100;
        let high_at = |m: i64| match m {
            15 => 7480.2,
            21 => 7479.8,
            _ => 7471.0,
        };
        let mut all = Vec::new();
        for m in 0..=50 {
            all.extend(sc.process(&flat("1m", day + m * M, high_at(m))).sweeps);
            // Composites arrive with the first base bar of the next period.
            if m == 15 {
                all.extend(sc.process(&flat("15m", day, 7471.0)).sweeps);
            }
            if m == 30 {
                all.extend(sc.process(&flat("15m", day + 15 * M, 7480.2)).sweeps);
            }
            if m == 45 {
                all.extend(sc.process(&flat("15m", day + 30 * M, 7471.0)).sweeps);
            }
        }
        let l02 = sc
            .all_levels()
            .find(|l| l.price == 7479.8)
            .expect("the 1m swing high is a level");
        assert_eq!(l02.list, LevelList::Tf(tf_id("1m")));
        assert_eq!(l02.ts, day + 21 * M, "formed at the pivot bar");
        assert_eq!(l02.born, day + 27 * M, "known when the 00:26 bar closed");
        let id = l02.id;
        assert!(all.iter().all(|s| s.level_id != id), "no sweep of L0.2 on any timeframe: {all:?}");
        assert!(sc.is_live(id, tf_id("1m")));
        assert!(!sc.is_live(id, tf_id("15m")), "the 15m view never reads a 1m level");
        // The 00:15 minute's own swing (7480.2, known at 00:21) is a 1m level
        // too, and the 15m bar that contains its pivot does not sweep it.
        let other = sc.all_levels().find(|l| l.price == 7480.2).unwrap().id;
        assert!(all.iter().all(|s| s.level_id != other));
    }

    /// A level a script adds from a 1m hook into the 15m list is known at
    /// that 1m bar's close. The 15m bar that was open at the time arrives
    /// later and reads the 15m list, so only the birth guard stops it.
    #[test]
    fn a_bar_cannot_sweep_a_level_born_after_it_opened() {
        let mut sc = Scanner::new(cfg_lists());
        let day = 86_400 * 100;
        for m in 0..=20 {
            sc.process(&flat("1m", day + m * M, 7471.0));
        }
        // From the 00:20 bar's hook: a 15m-list level, known at 00:21.
        let id = sc.add_level_named(7475.0, Side::Bsl, "fvg_ce", tf_id("15m"), day + 20 * M, 1, 0.0);
        assert_eq!(sc.level(id).unwrap().born, day + 21 * M);
        assert_eq!(sc.level(id).unwrap().list, LevelList::Tf(tf_id("15m")));
        for m in 21..=30 {
            sc.process(&flat("1m", day + m * M, 7471.0));
        }
        // 00:15-00:30 printed 7476 (at 00:16, before the level existed).
        let ev = sc.process(&flat("15m", day + 15 * M, 7476.0));
        assert!(sweeps_of(&ev, id).is_empty());
        let ev = sc.process(&flat("15m", day + 30 * M, 7471.0));
        assert!(sweeps_of(&ev, id).is_empty(), "no crossing to finalize");
        // A 15m bar opened after the birth sweeps it.
        sc.process(&flat("15m", day + 45 * M, 7476.0));
        let ev = sc.process(&flat("15m", day + 60 * M, 7471.0));
        assert_eq!(sweeps_of(&ev, id).len(), 1);
    }

    /// A 1m bar that crosses a 15m level and comes back is a 1m sweep. The
    /// level stays live for the 15m view, and a 15m crossing later is its own
    /// 15m sweep, after which every timeframe that reads it has swept it.
    #[test]
    fn a_1m_sweep_of_a_15m_level_leaves_it_live_for_15m_which_sweeps_it_separately() {
        let mut sc = Scanner::new(cfg_lists());
        let (m1, m15) = (tf_id("1m"), tf_id("15m"));
        let day = 86_400 * 100;
        sc.process(&flat("1m", day - M, 7471.0));
        sc.process(&flat("15m", day - 15 * M, 7471.0));
        let id = sc.add_level_named(7475.0, Side::Bsl, "swing_high", m15, day - 30 * M, 1, 0.0);
        sc.process(&flat("1m", day, 7476.0));
        let ev = sc.process(&flat("1m", day + M, 7471.0));
        let sw = sweeps_of(&ev, id);
        assert_eq!(sw.len(), 1);
        assert_eq!(sw[0].tf, m1, "a 1m sweep");
        assert_eq!(sw[0].level_tf, m15);
        assert_eq!(sw[0].level_list, LevelList::Tf(m15));
        assert!(!sc.is_live(id, m1), "spent for the 1m view");
        assert!(sc.is_live(id, m15), "still live for the 15m view");
        assert_eq!(sc.level(id).unwrap().status, Status::Active);
        // Another 1m crossing is not a second 1m sweep.
        sc.process(&flat("1m", day + 2 * M, 7477.0));
        let ev = sc.process(&flat("1m", day + 3 * M, 7471.0));
        assert!(sweeps_of(&ev, id).is_empty());
        // The 15m bar 00:00-00:15 crossed it too (its 00:00 and 00:02 minutes).
        for m in 4..15 {
            sc.process(&flat("1m", day + m * M, 7471.0));
        }
        let ev = sc.process(&flat("15m", day, 7477.0));
        assert!(sweeps_of(&ev, id).is_empty(), "developing");
        let ev = sc.process(&flat("15m", day + 15 * M, 7471.0));
        let sw = sweeps_of(&ev, id);
        assert_eq!(sw.len(), 1);
        assert_eq!(sw[0].tf, m15, "a 15m sweep");
        assert_eq!(sc.level(id).unwrap().swept_tfs(), &[m1, m15]);
        assert_eq!(sc.level(id).unwrap().status, Status::Spent, "1m and 15m both swept it");
    }

    #[test]
    fn a_15m_bar_sweeps_a_15m_level() {
        let mut sc = Scanner::new(cfg_lists());
        let m15 = tf_id("15m");
        let day = 86_400 * 100;
        let id = sc.add_level_named(7475.0, Side::Bsl, "swing_high", m15, day - 30 * M, 1, 0.0);
        assert!(sweeps_of(&sc.process(&flat("15m", day, 7476.0)), id).is_empty());
        let ev = sc.process(&flat("15m", day + 15 * M, 7471.0));
        let sw = sweeps_of(&ev, id);
        assert_eq!(sw.len(), 1);
        assert_eq!(sw[0].tf, m15);
        assert_eq!(sw[0].extreme_price, 7476.0);
        assert_eq!(sc.level(id).unwrap().status, Status::Spent, "only 15m has delivered bars");
    }

    #[test]
    fn a_15m_bar_never_sees_a_1m_level() {
        let mut sc = Scanner::new(cfg_lists());
        let (m1, m15) = (tf_id("1m"), tf_id("15m"));
        let day = 86_400 * 100;
        let id = sc.add_level_named(7475.0, Side::Bsl, "swing_high", m1, day - 30 * M, 1, 0.0);
        for k in 0..4 {
            let ev = sc.process(&flat("15m", day + k * 15 * M, if k % 2 == 0 { 7490.0 } else { 7471.0 }));
            assert!(sweeps_of(&ev, id).is_empty());
        }
        assert!(sc.developing.keys().all(|(lid, _)| *lid != id), "no crossing opened");
        assert!(sc.is_live(id, m1));
        assert!(!sc.is_live(id, m15));
        assert!(sc.view(m15).iter().all(|l| l.list != LevelList::Tf(m1)));
        assert_eq!(sc.nearest_beyond(m1, Side::Bsl, 7470.0).unwrap().id, id);
        assert_ne!(sc.nearest_beyond(m15, Side::Bsl, 7470.0).map(|l| l.id), Some(id));
    }

    /// Dedup flows downwards: a new 1m level next to a live 15m level is the
    /// 15m level, and a new 15m level takes over a 1m level next to it. The
    /// 15m list is never changed by a 1m level.
    #[test]
    fn a_lower_level_within_tolerance_takes_the_higher_identity() {
        let mut c = cfg_lists();
        c.levels.cluster_atr_tolerance = 0.5;
        let mut sc = Scanner::new(c);
        let (m1, m15) = (tf_id("1m"), tf_id("15m"));
        let day = 86_400 * 100;
        for m in 0..5 {
            sc.process(&candle_tf("1m", day + m * M, 100.0, 100.5, 99.5, 100.0));
        }
        let atr1 = sc.atr_cache[&m1];
        assert!(atr1 > 0.0);

        // A 15m level, then a 1m level within 0.5 * ATR(1m) of it.
        let h = sc.add_level_named(103.0, Side::Bsl, "swing_high", m15, day, 1, 0.0);
        let before = sc.level(h).unwrap().clone();
        let got = sc.add_level_named(103.0 + atr1 * 0.4, Side::Bsl, "swing_high", m1, day + 4 * M, 1, atr1);
        assert_eq!(got, h, "the 1m view already reads the 15m level");
        let after = sc.level(h).unwrap();
        assert_eq!((after.touch, after.sig, after.decay, after.last_touch), (before.touch, before.sig, before.decay, before.last_touch));
        assert!(sc.all_levels().all(|l| l.price <= 101.0 || l.id == h), "no 1m level was created");

        // The reverse: a live 1m level, then a 15m level born next to it.
        let low = sc.add_level_named(97.0, Side::Ssl, "swing_low", m1, day + 4 * M, 1, atr1);
        let hl = sc.add_level_named(97.0 - atr1 * 0.4, Side::Ssl, "swing_low", m15, day + 5 * M, 1, 0.0);
        assert_ne!(low, hl);
        assert_eq!(sc.level(low).unwrap().status, Status::Absorbed);
        assert_eq!(sc.level(hl).unwrap().touch, 1, "absorbing changes nothing on the 15m level");
        assert_eq!(sc.view(m1).iter().filter(|l| l.price < 99.0).map(|l| l.id).collect::<Vec<_>>(), vec![hl]);

        // Outside tolerance, or on a level the 1m view has already swept,
        // the 1m level is its own.
        let far = sc.add_level_named(103.0 + atr1 * 2.0, Side::Bsl, "swing_high", m1, day + 5 * M, 1, atr1);
        assert_ne!(far, h);
        sc.process(&candle_tf("1m", day + 5 * M, 100.0, 103.0 + atr1 * 0.9, 99.5, 100.0));
        sc.process(&candle_tf("1m", day + 6 * M, 100.0, 100.5, 99.5, 100.0));
        assert!(!sc.is_live(h, m1), "1m swept the 15m level");
        let fresh = sc.add_level_named(103.0 + atr1 * 0.1, Side::Bsl, "swing_high", m1, day + 7 * M, 1, atr1);
        assert_ne!(fresh, h, "new 1m liquidity at a level the 1m view already took");
        assert_eq!(sc.level(fresh).unwrap().list, LevelList::Tf(m1));
    }

    /// Session levels live in one list every timeframe reads, each
    /// timeframe sweeps them once, and the birth guard holds for the HTF bar
    /// that was open when the session closed.
    #[test]
    fn session_levels_are_swept_from_every_timeframe_after_their_birth() {
        let mut c = cfg_lists();
        c.sessions = SessionsCfg {
            enabled: true,
            tz_offset_secs: 0,
            sessions: vec![SessionSpec { name: "s".into(), start_hour: 1, end_hour: 2 }],
            open_marks: vec![],
        };
        let mut sc = Scanner::new(c);
        let (m1, m15, h1) = (tf_id("1m"), tf_id("15m"), tf_id("1h"));
        let base = 86_400 * 100;
        let hr = 3600;
        for m in 0..60 {
            sc.process(&candle_tf("1m", base + hr + m * M, 100.0, 100.5, 99.5, 100.0));
        }
        // 02:00 ends the session: its high (100.5) is born at 02:00.
        let ev = sc.process(&candle_tf("1m", base + 2 * hr, 100.0, 100.2, 99.8, 100.0));
        assert!(ev.sweeps.is_empty());
        let sh = sc.all_levels().find(|l| sc.source_name(l.source) == "session_high").unwrap();
        let id = sh.id;
        assert_eq!(sh.list, LevelList::Session);
        assert_eq!(sh.born, base + 2 * hr);
        // The 01:00 hourly composite opened before the session ended; it
        // cannot sweep the high even with a print above it.
        let ev = sc.process(&candle_tf("1h", base + hr, 100.0, 101.0, 99.0, 100.0));
        assert!(sweeps_of(&ev, id).is_empty());
        assert!(sc.developing.keys().all(|(lid, _)| *lid != id));
        // A 1m sweep.
        sc.process(&candle_tf("1m", base + 2 * hr + M, 100.0, 101.0, 99.8, 100.0));
        let ev = sc.process(&candle_tf("1m", base + 2 * hr + 2 * M, 100.0, 100.2, 99.8, 100.0));
        assert_eq!(sweeps_of(&ev, id).iter().map(|s| s.tf).collect::<Vec<_>>(), vec![m1]);
        // A 15m sweep from the 02:00 bar, which opened at the birth instant.
        sc.process(&candle_tf("15m", base + 2 * hr, 100.0, 101.0, 99.8, 100.0));
        let ev = sc.process(&candle_tf("15m", base + 2 * hr + 15 * M, 100.0, 100.2, 99.8, 100.0));
        assert_eq!(sweeps_of(&ev, id).iter().map(|s| s.tf).collect::<Vec<_>>(), vec![m15]);
        assert_eq!(sc.level(id).unwrap().status, Status::Active, "1h has not swept it");
        // And a 1h sweep from the 02:00 hour.
        sc.process(&candle_tf("1h", base + 2 * hr, 100.0, 101.0, 99.8, 100.0));
        let ev = sc.process(&candle_tf("1h", base + 3 * hr, 100.0, 100.2, 99.8, 100.0));
        assert_eq!(sweeps_of(&ev, id).iter().map(|s| s.tf).collect::<Vec<_>>(), vec![h1]);
        assert_eq!(sc.level(id).unwrap().status, Status::Spent);
    }

    #[test]
    fn level_ids_are_unique_across_lists() {
        let mut sc = Scanner::new(cfg_lists());
        let tfs = ["1m", "15m", "1D", "4h", "1m", "15m"];
        let mut ids = Vec::new();
        for (k, tf) in tfs.iter().enumerate() {
            ids.push(sc.add_level_named(100.0 + k as f64 * 10.0, Side::Bsl, "swing_high", tf_id(tf), 0, 1, 0.0));
            ids.push(sc.add_level_named(50.0 - k as f64 * 10.0, Side::Ssl, "session_low", tf_id(tf), 0, 1, 0.0));
        }
        let mut sorted = ids.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), ids.len(), "every id distinct");
        assert_eq!(sorted, ids, "issued in creation order");
        for (k, tf) in tfs.iter().enumerate() {
            assert_eq!(sc.level(ids[2 * k]).unwrap().list, LevelList::Tf(tf_id(tf)));
            assert_eq!(sc.level(ids[2 * k + 1]).unwrap().list, LevelList::Session);
        }
        let lists: Vec<LevelList> = sc.lists.iter().map(|s| s.list).collect();
        assert_eq!(
            lists,
            vec![
                LevelList::Tf(tf_id("1m")),
                LevelList::Tf(tf_id("15m")),
                LevelList::Tf(tf_id("4h")),
                LevelList::Tf(tf_id("1D")),
                LevelList::Session
            ],
            "stores ordered by span, session last"
        );
    }

    #[test]
    fn timeframe_spans_order_minutes_to_months() {
        let s = |n: &str| tf_span_secs(tf_id(n));
        assert_eq!(s("1m"), 60);
        assert_eq!(s("15m"), 900);
        assert_eq!(s("4h"), 14_400);
        assert_eq!(s("1D"), 86_400);
        assert!(s("1D") < s("1W") && s("1W") < s("1M"));
        assert_eq!(s("weird"), 60);
    }

    /// `tape()` with 15m and 1h composites interleaved in arrival order: a
    /// composite arrives with the first base bar of the next period, carrying
    /// its period-start stamp.
    fn tape_htf(from_min: i64, to_min: i64) -> Vec<Candle> {
        let base = tape(from_min, to_min);
        let mut out = Vec::new();
        let mut open: Vec<(&str, i64, Vec<Candle>)> = vec![("15m", 15, Vec::new()), ("1h", 60, Vec::new())];
        for c in base {
            let m = secs(&c).div_euclid(60);
            out.push(c.clone());
            for (tf, n, buf) in open.iter_mut() {
                if m.rem_euclid(*n) == 0 && !buf.is_empty() {
                    let o = buf[0].open;
                    let h = buf.iter().map(|x| x.high).fold(f64::MIN, f64::max);
                    let l = buf.iter().map(|x| x.low).fold(f64::MAX, f64::min);
                    let cl = buf.last().unwrap().close;
                    out.push(candle_tf(tf, secs(&buf[0]), o, h, l, cl));
                    buf.clear();
                }
                buf.push(c.clone());
            }
        }
        out
    }

    /// The rebuild property with every list in play: 1m, 15m and 1h bars,
    /// session and period levels, cross-list dedup and per-view sweeps.
    #[test]
    fn rebuild_is_warmup_invariant_with_htf_bars_and_sessions() {
        let mut c = cfg_long();
        c.sessions = SessionsCfg {
            enabled: true,
            tz_offset_secs: -18_000,
            sessions: vec![
                SessionSpec { name: "asia".into(), start_hour: 20, end_hour: 0 },
                SessionSpec { name: "ny".into(), start_hour: 7, end_hour: 10 },
            ],
            open_marks: vec![OpenMark { hour: 9, minute: 30, source: "open_930".into() }],
        };
        let window = &tape_htf(0, 60 * 24 * 20);
        let deep = &tape_htf(-60 * 24 * 20, 0);
        let mut shallow = Scanner::new(c.clone());
        shallow.rebuild_from(window);
        let mut warm = Scanner::new(c);
        for x in deep {
            let ev = warm.process(x);
            warm.rebuild_draw(x, &ev);
            warm.after_hooks(x, ev.atr);
        }
        warm.rebuild_from(window);
        let fp = fingerprint(&shallow);
        assert_eq!(fingerprint(&warm), fp);
        for list in ["Tf(", "Session"] {
            assert!(fp.contains(list), "fixture builds {list} levels");
        }
        assert!(
            shallow.all_levels().any(|l| l.list == LevelList::Tf(tf_id("15m"))),
            "fixture builds 15m levels"
        );
    }

    #[test]
    fn config_accepts_integers_where_floats_are_expected() {
        let script = r#"#{
            primitives: #{ atr_period: 14, swing_lookback: 5, fvg_min_gap_pct: 0, structure_min_displacement_atr: 1 },
            significance: #{ base: #{ pdh: 4 }, tf_mult: #{ "1h": 2 }, touch_bonus: [[2, 1], [3, 2]] },
            levels: #{ cluster_atr_tolerance: 0.5, decay_candles: 300 },
            sweep: #{ noise_atr: 1, max_multi_candle: 3 },
            fvg: #{ cap: 500 },
        }"#;
        let engine = rhai::Engine::new();
        let m: rhai::Map = engine.eval(script).unwrap();
        let parsed: ScannerCfg = rhai::serde::from_dynamic(&rhai::Dynamic::from_map(m)).unwrap();
        assert_eq!(parsed.primitives.atr_period, 14);
        assert_eq!(parsed.primitives.fvg_min_gap_pct, 0.0);
        assert_eq!(parsed.significance.base["pdh"], 4.0);
        assert_eq!(parsed.significance.tf_mult["1h"], 2.0);
        assert_eq!(parsed.significance.touch_bonus, vec![(2, 1.0), (3, 2.0)]);
        assert_eq!(parsed.levels.decay_candles, 300.0);
        assert_eq!(parsed.levels.decay_every, 10, "defaults fill in");
        assert!(parsed.draw.is_none());
    }
}
