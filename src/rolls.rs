//! Contract rolls: a futures series traded one contract at a time.
//!
//! A continuous futures file is successive contracts laid end to end. The
//! price steps where the front contract changes, by the spread between the
//! two, and nobody trades that step: a holder sells one contract and buys the
//! next. Replayed as one series, the step reads as a market move and every
//! level, swing and gap the strategy remembers from before it is in the old
//! contract's prices.
//!
//! This module removes the problem instead of smoothing it. When a series has
//! a roll table, the driver cuts it at every roll and runs each contract on
//! its own:
//!
//! - a fresh strategy and a fresh book per contract, so nothing learned from
//!   one contract's prices is applied to the next;
//! - on a contract's last bar every open position is closed at that bar's
//!   close (exit reason `roll`) and every resting order is cancelled;
//! - opportunity ids get the contract symbol appended (`-ESZ6`), since a
//!   fresh strategy numbers its ids from zero again.
//!
//! # The roll table
//!
//! `<stem>_rolls.csv`, next to the candle files, one row per contract in the
//! order they were the front month:
//!
//! ```text
//! from_utc,contract
//! 2026-06-15,ESU6
//! 2026-09-14,ESZ6
//! ```
//!
//! `from_utc` is the first instant (UTC; a bare date means 00:00) whose bars
//! come from that contract. The table describes how the file was built; the
//! engine does not choose roll dates.
//!
//! # Warmup
//!
//! A fresh strategy knows nothing. When the contract's own bars from before
//! it became the front month are on disk (`contracts/<SYMBOL>_<interval>.parquet`
//! in a data dir), the last [`WARMUP_DAYS`] of them are replayed first: the
//! strategy builds its levels from that contract's real prices, and whatever
//! it traded there is discarded. Without that file the strategy starts cold
//! at the roll and rebuilds its state from the first bar.

use chrono::{Duration, NaiveDateTime};

use crate::data::ContractRoll;
use crate::models::Candle;

/// Days of a contract's own pre-roll bars replayed before it starts trading.
pub const WARMUP_DAYS: i64 = 10;

/// One contract's stretch of a series: `candles[start..end]`.
#[derive(Debug, Clone, PartialEq)]
pub struct Segment {
    /// The contract symbol; `None` for bars before the table's first row.
    pub contract: Option<String>,
    /// The instant the contract became the front month.
    pub from: Option<NaiveDateTime>,
    pub start: usize,
    pub end: usize,
}

/// Cut a time-sorted series at the rolls. Contracts with no bars in the
/// series are left out; with an empty table the whole series is one segment.
pub fn segments(candles: &[Candle], rolls: &[ContractRoll]) -> Vec<Segment> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut cur: Option<&ContractRoll> = None;
    for next in rolls {
        let end = start + candles[start..].partition_point(|c| c.timestamp < next.from);
        if end > start {
            out.push(Segment {
                contract: cur.map(|r| r.contract.clone()),
                from: cur.map(|r| r.from),
                start,
                end,
            });
        }
        start = end;
        cur = Some(next);
    }
    if candles.len() > start {
        out.push(Segment {
            contract: cur.map(|r| r.contract.clone()),
            from: cur.map(|r| r.from),
            start,
            end: candles.len(),
        });
    }
    out
}

/// The window of a contract's own bars to warm a fresh strategy with: the
/// [`WARMUP_DAYS`] before `from`, up to the bar before it.
pub fn warmup_window(from: NaiveDateTime) -> (NaiveDateTime, NaiveDateTime) {
    (from - Duration::days(WARMUP_DAYS), from - Duration::seconds(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{asset_id, base_tf_id};
    use chrono::NaiveDate;

    fn at(d: u32, h: u32) -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 9, d).unwrap().and_hms_opt(h, 0, 0).unwrap()
    }

    fn bar(d: u32, h: u32) -> Candle {
        Candle {
            asset: asset_id("ROLLTEST"),
            timeframe: base_tf_id(),
            timestamp: at(d, h),
            open: 1.0,
            high: 1.0,
            low: 1.0,
            close: 1.0,
            volume: 1.0,
            complete: true,
        }
    }

    fn roll(d: u32, c: &str) -> ContractRoll {
        ContractRoll { from: at(d, 0), contract: c.to_string() }
    }

    #[test]
    fn a_series_is_cut_at_each_roll() {
        let candles = vec![bar(10, 5), bar(13, 23), bar(14, 0), bar(15, 1), bar(20, 0)];
        let rolls = vec![roll(1, "U6"), roll(14, "Z6"), roll(20, "H7")];
        let s = segments(&candles, &rolls);
        assert_eq!(s.len(), 3);
        assert_eq!((s[0].contract.as_deref(), s[0].start, s[0].end), (Some("U6"), 0, 2));
        assert_eq!((s[1].contract.as_deref(), s[1].start, s[1].end), (Some("Z6"), 2, 4));
        assert_eq!((s[2].contract.as_deref(), s[2].start, s[2].end), (Some("H7"), 4, 5));
        assert_eq!(s[1].from, Some(at(14, 0)));
    }

    #[test]
    fn contracts_outside_the_series_are_left_out() {
        let candles = vec![bar(14, 0), bar(15, 1)];
        let rolls = vec![roll(1, "U6"), roll(14, "Z6"), roll(25, "H7")];
        let s = segments(&candles, &rolls);
        assert_eq!(s.len(), 1);
        assert_eq!(s[0].contract.as_deref(), Some("Z6"));
    }

    #[test]
    fn bars_before_the_first_row_have_no_contract() {
        let candles = vec![bar(10, 0), bar(14, 0)];
        let s = segments(&candles, &[roll(14, "Z6")]);
        assert_eq!(s.len(), 2);
        assert_eq!(s[0].contract, None);
        assert_eq!(s[1].contract.as_deref(), Some("Z6"));
    }

    #[test]
    fn no_table_is_one_segment() {
        let candles = vec![bar(10, 0), bar(14, 0)];
        let s = segments(&candles, &[]);
        assert_eq!(s, vec![Segment { contract: None, from: None, start: 0, end: 2 }]);
    }
}
