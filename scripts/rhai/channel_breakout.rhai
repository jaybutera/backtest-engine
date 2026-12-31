// 15m channel breakout: buy a close above the highest high of the last N bars,
// sell a close below the lowest low. ATR stop, fixed R target, flat before the close.
fn init(cfg) {
    #{ s: cfg.script, bar: (), n: 0, prev: (), atr: 0.0, hs: [], ls: [], last: 0 }
}

fn on_bar_close(c, book) {
    if c.tf != "1m" { return; }
    let s = this.s;
    let d = dt_tz(c.ts, s.tz);
    if d.hour * 100 + d.minute >= s.flat_hhmm { for t in book.open() { book.close(t.id); } }

    // build the 15m bar from the 1m stream
    let start = c.ts - c.ts % 900;
    if this.bar == () || this.bar.ts != start {
        this.bar = #{ ts: start, h: c.high, l: c.low };
    } else {
        this.bar.h = fmax(this.bar.h, c.high);
        this.bar.l = fmin(this.bar.l, c.low);
    }
    if (c.ts + 60) % 900 != 0 { return; }
    let high = this.bar.h; let low = this.bar.l;
    let tr = high - low;
    if this.prev != () { tr = fmax(tr, fmax((high - this.prev).abs(), (low - this.prev).abs())); }
    this.n += 1;
    this.atr = if this.n == 1 { tr } else { this.atr + (tr - this.atr) / s.atr_period.to_float() };
    this.prev = c.close;
    let full = this.hs.len() >= s.channel;
    let hi = high; let lo = low;
    if full {
        hi = this.hs[0]; lo = this.ls[0];
        for x in this.hs { hi = fmax(hi, x); }
        for x in this.ls { lo = fmin(lo, x); }
        this.hs.remove(0); this.ls.remove(0);
    }
    this.hs.push(high); this.ls.push(low);
    if !full { return; }
    let side = if c.close > hi { 1 } else if c.close < lo { -1 } else { 0 };
    if side == this.last { side = 0; } else if side != 0 { this.last = side; }
    let d = dt_tz(c.ts + 60, s.tz);
    let hhmm = d.hour * 100 + d.minute;
    if side == 0 || hhmm < s.start_hhmm || hhmm > s.end_hhmm || d.weekday > 4 || book.has_open() { return; }
    let sg = side.to_float();
    let r = s.stop_atr * this.atr;
    let id = "ch" + c.ts;
    book.market_entry(#{ id: id, signal_type: "channel_breakout", direction: if side > 0 { "bull" } else { "bear" },
                         stop: c.close - sg * r, tp: c.close + sg * r * s.target_r });
}
