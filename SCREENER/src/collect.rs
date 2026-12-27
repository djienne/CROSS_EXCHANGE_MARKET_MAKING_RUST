//! `collect`: follows every pair's best bid/offer and trades on both venues, and records only the
//! moments the report can trade on, plus 5-minute summaries.
//!
//! What is recorded follows from `[report]` (a `Recording`, in each file's header) as little as
//! possible, so that one recording answers any order size, latency, gate, hold or cap:
//!
//! - **Taker.** Every state whose edge reaches the pair's `required` (both taker fees plus the
//!   margin) for the smallest order priced ($20), with the 1.5 s before it (the bot's look back for
//!   a jump). The report draws the bot's gate samples, hold and orders from these states.
//! - **XEMM.** A trade is recorded, with the states of the second before it (what a resting quote
//!   was priced from), when it could have filled a quote priced from one of them (`could_fill`).
//! - After either, every state for four seconds: where latency-delayed orders fill.
//! - Both select over every mix of the two legs' states within that second, so the record also
//!   holds the moments other feed delays (the report's scenarios) would trade on.
//!
//! Lines, tab-separated, times in ms since the epoch at arrival on this host (never decreasing),
//! Right-leg prices and sizes in left-leg units (divided and multiplied by the pair's scale). An
//! age is the time minus the venue's engine stamp of that leg's state or print (v3):
//!
//! | kind | fields |
//! |---|---|
//! | `P` | JSON: version 5, the `[collect]` settings, the `Recording`, and the constants below |
//! | `U` | JSON: the pairs (`universe::Pair`) |
//! | `B` | time, qualified pair, left bid, ask, right bid, ask (0 = unknown), `depth_flags`, left age, right age, left and right `Bbo::depth_field` (v5) |
//! | `T` | time, pair, leg `0`/`1` (legacy `A`/`L`), price, size, aggressor `B`/`S`, age: a trade that could fill a quote |
//! | `R` | time, pair, leg, age: that leg changed then, unrecorded, after a recorded state (unknown until its next `B`) |
//! | `G` | time, leg `0`/`1`: the run ended (a connection lost mid-run shows as unknown books) |
//! | `S` | JSON: one pair's 5-minute summary (`Summary::line`) |
//!
//! `B` lines come in time order, except a pre-roll written after later states: sort them by time.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::book::{Bbo, Side, LADDER_USD};
use crate::config::{Config, LighterTier, Report};
use crate::feeds::{self, Wire};
use crate::store::Store;
use crate::universe::{self, Market, Pair, Venue};

/// What a moment records before it: the bot's window for a jump (`max_prior_move_bps`).
pub const PREROLL_MS: i64 = 1_500;
/// A book change arriving this much after its venue stamp is a stall: the moments that other feed
/// delays could pair it into may not be recorded (`Summary::stalls`).
pub const STALL_MS: i64 = 700;
/// What it records after: the longest order latency replayed, plus the feed delay of the books then.
pub const TAIL_MS: i64 = 4_000;
pub const WINDOW_MS: i64 = 300_000;
const DAY_MS: i64 = 86_400_000;
const QUEUE: usize = 50_000;
/// A venue's book at a time arrives here up to this much later (Hyperliquid's p99 in Tokyo is 314 ms).
const FEED_MS: i64 = 350;

pub fn wall_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Position within a pair, independent of the exchange. `a`/`l` book fields below mean left/right.
pub enum Leg {
    Left,
    Right,
}

impl Leg {
    pub fn code(self) -> &'static str {
        match self {
            Leg::Left => "0",
            Leg::Right => "1",
        }
    }
}

/// Which sides hold `depth_usd` at the touch, as bits: 1 left bid, 2 left ask, 4 right bid, 8 right
/// ask. That is all the report asks of the touches' sizes (the XEMM hedge), at the recorded depth
/// (`Recording::check`).
pub fn depth_flags(a: &Bbo, l: &Bbo, depth_usd: f64) -> u8 {
    let sides = [a.bid * a.bid_size, a.ask * a.ask_size, l.bid * l.bid_size, l.ask * l.ask_size];
    sides.iter().enumerate().map(|(i, &usd)| ((usd >= depth_usd) as u8) << i).sum()
}

/// The taker edge of buying left and selling right (or the reverse), bps of the left mid, each leg at
/// its average price over `usd`, as the bot computes it.
pub fn edge(a: &Bbo, l: &Bbo, buy_left: bool, usd: f64) -> Option<f64> {
    let (sell, buy) = if buy_left { (l, a) } else { (a, l) };
    Some((sell.price(false, usd)? - buy.price(true, usd)?) / a.mid() * 1e4)
}

/// Could this trade on `venue` have filled a maker quote there priced from any mix of the states
/// `(left, right)` in `books`, as the report prices one (`simulate_xemm`, fees ≥ 0, required edge
/// ≥ `min_bps`)? Only by printing strictly through one of the venue's own touches (a quote never
/// betters it) and `min_bps` of the lowest mid through one of the other venue's prices, whose side
/// holds `depth_usd` for the hedge.
pub fn could_fill<'a>(venue: Leg, buy: bool, price: f64, books: impl Iterator<Item = (&'a Bbo, &'a Bbo)> + Clone, min_bps: f64, depth_usd: f64) -> bool {
    let sides = move |(a, l): (&'a Bbo, &'a Bbo)| match venue {
        Leg::Left => (a, l),
        Leg::Right => (l, a),
    };
    let low = books.clone().flat_map(|(a, l)| [a, l]).filter(|b| b.known()).map(Bbo::mid).fold(f64::INFINITY, f64::min);
    let min = min_bps / 1e4 * low;
    books.clone().map(sides).any(|(own, _)| own.known() && if buy { price > own.ask } else { price < own.bid })
        && books.map(sides).any(|(_, other)| other.known() && if buy {
            price > other.ask + min && other.ask * other.ask_size >= depth_usd
        } else {
            price < other.bid - min && other.bid * other.bid_size >= depth_usd
        })
}

/// What the data holds. Written in each file's `P` line; the report refuses settings that ask for
/// more (`check`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Recording {
    /// `TAIL_MS` then.
    pub tail_ms: i64,
    /// The depth `depth_flags` tell of: an XEMM hedge needs it at the touch (10 x the clip).
    pub depth_usd: f64,
    /// The lowest XEMM required edge scored; None: no prints.
    pub xemm_min_bps: Option<f64>,
    /// Per pair, the edge a taker state is recorded from: its `required` (at the cheaper Lighter tier).
    pub floors: BTreeMap<String, f64>,
}

impl Recording {
    pub fn new(cfg: &Report, pairs: &[Pair]) -> Recording {
        let (standard, premium) = (&cfg.lighter.standard, &cfg.lighter.premium);
        let cheaper = if standard.taker_bps <= premium.taker_bps { standard } else { premium };
        Recording {
            tail_ms: TAIL_MS,
            depth_usd: cfg.depth_usd(),
            xemm_min_bps: cfg.xemm.enabled.then(|| cfg.xemm_min_bps()),
            floors: pairs.iter().map(|p| (p.name.clone(), cfg.taker_required_bps(p, cheaper))).collect(),
        }
    }

    /// Fails if `cfg`, at the `lighter` tier and with its latencies times `latency`, would trade on
    /// moments this data did not record.
    pub fn check(&self, cfg: &Report, lighter: &LighterTier, latency: f64, pairs: &BTreeMap<String, Pair>) -> Result<()> {
        if cfg.xemm.enabled {
            ensure!(self.xemm_min_bps.is_some_and(|min| cfg.xemm_min_bps() >= min), "recorded for XEMM edges from {:?} bps (none: no prints), not {}", self.xemm_min_bps, cfg.xemm_min_bps());
            ensure!(cfg.depth_usd() == self.depth_usd, "recorded for an XEMM hedge depth of ${}, not ${}", self.depth_usd, cfg.depth_usd());
        }
        for (name, &floor) in &self.floors {
            let Some(pair) = pairs.get(name) else { continue };
            let required = cfg.taker_required_bps(pair, lighter);
            ensure!(required >= floor, "{name}: recorded for a taker required edge from {floor} bps, not {required}");
            let (a, l) = (cfg.costs(&pair.left, lighter), cfg.costs(&pair.right, lighter));
            let after = (a.taker_ms.max(l.taker_ms) + cfg.taker.retry_ms).max(a.notice_ms + l.taker_ms).max(l.notice_ms + a.taker_ms) * latency;
            let before = (a.quote_age_ms * latency + a.print_delay_ms).max(l.quote_age_ms * latency + l.print_delay_ms);
            ensure!(after <= (self.tail_ms - FEED_MS) as f64 && before <= PREROLL_MS as f64,
                "{name}: these latencies (x{latency}) need {after:.0} ms after a decision and {before:.0} before it; {} and {PREROLL_MS} are recorded", self.tail_ms - FEED_MS);
        }
        Ok(())
    }
}

/// `stamp`: the venue's engine time, ms; 0 if it gave none.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Book { pair: usize, venue: Leg, bbo: Bbo, stamp: i64 },
    Trade { pair: usize, venue: Leg, price: f64, size: f64, buy: bool, stamp: i64 },
}

/// Time-weighted over the seconds both venues' states were known ("up").
#[derive(Debug, Default)]
struct Summary {
    up: f64,
    down: f64,
    spread_a: f64,
    spread_l: f64,
    top_a: f64,
    top_l: f64,
    basis: f64,
    basis_min: f64,
    basis_max: f64,
    thin: f64,
    a_trades: u64,
    a_usd: f64,
    l_trades: u64,
    l_usd: f64,
    rows: u64,
    /// From stamp to arrival, the book changes that arrived over `STALL_MS` late, merged.
    stalls: Vec<(i64, i64)>,
}

impl Summary {
    fn line(&self, start_ms: i64, pair: &str) -> String {
        let avg = |sum: f64| (self.up > 0.0).then(|| round(sum / self.up));
        let json = json!({
            "t": start_ms, "p": pair, "up": round(self.up), "down": round(self.down),
            "spread_a": avg(self.spread_a), "spread_l": avg(self.spread_l),
            "top_a": avg(self.top_a), "top_l": avg(self.top_l),
            "basis": avg(self.basis), "basis_min": (self.up > 0.0).then(|| round(self.basis_min)),
            "basis_max": (self.up > 0.0).then(|| round(self.basis_max)), "thin": avg(self.thin),
            "a_trades": self.a_trades, "a_usd": round(self.a_usd), "l_trades": self.l_trades, "l_usd": round(self.l_usd),
            "rows": self.rows, "stalls": self.stalls,
        });
        format!("S\t{json}")
    }
}

fn round(x: f64) -> f64 {
    (x * 1e3).round() / 1e3
}

struct PairState {
    name: String,
    /// A state whose edge reaches this is recorded (`Recording::floors`).
    floor: f64,
    a: Bbo,
    l: Bbo,
    /// Per leg: its state's venue stamp (never decreasing; an unknown book or a venue without one
    /// keeps the last age), that age, and whether its next unrecorded change gets an `R` mark.
    stamp: [i64; 2],
    age: [i64; 2],
    armed: [bool; 2],
    /// States (time, left, right, stamps, written?) from the one in force `PREROLL_MS` ago to now.
    ring: VecDeque<(i64, Bbo, Bbo, [i64; 2], bool)>,
    /// States are written until then.
    hot_until: i64,
    last_t: i64,
    summary: Summary,
}

pub struct Collector {
    rec: Recording,
    pairs: Vec<PairState>,
    window_start: i64,
    now: i64,
}

impl Collector {
    pub fn new(rec: &Recording, pairs: &[Pair], now: i64) -> Collector {
        let pairs = pairs
            .iter()
            .map(|p| {
                let floor = rec.floors[&p.name];
                PairState {
                    name: p.name.clone(),
                    floor,
                    a: Bbo::default(),
                    l: Bbo::default(),
                    stamp: [now; 2],
                    age: [0; 2],
                    armed: [false; 2],
                    // Unknown since the start: a pre-roll reaching back before it says so.
                    ring: VecDeque::from([(now, Bbo::default(), Bbo::default(), [now; 2], false)]),
                    hot_until: i64::MIN,
                    last_t: now,
                    summary: Summary::default(),
                }
            })
            .collect();
        Collector { rec: rec.clone(), pairs, window_start: now - now.rem_euclid(WINDOW_MS), now }
    }

    /// The pair's legs' venue stamps now.
    #[cfg(test)]
    pub fn stamps(&self, pair: usize) -> [i64; 2] {
        self.pairs[pair].stamp
    }

    pub fn on_event(&mut self, t: i64, event: Event, out: &mut impl FnMut(String)) {
        let t = self.tick(t, out);
        match event {
            Event::Book { pair, venue, bbo, stamp } => {
                self.advance(pair, t);
                let p = &mut self.pairs[pair];
                let old = match venue {
                    Leg::Left => std::mem::replace(&mut p.a, bbo),
                    Leg::Right => std::mem::replace(&mut p.l, bbo),
                };
                let k = venue as usize;
                if stamp > 0 && t - stamp > STALL_MS {
                    match p.summary.stalls.last_mut() {
                        Some(last) if stamp <= last.1 => *last = (last.0.min(stamp), t),
                        _ => p.summary.stalls.push((stamp, t)),
                    }
                }
                // A book becoming unknown follows the known one, never ties with it (an `R` mark
                // and a `B` line of one stamp and time are one state, the `B` written later).
                let floor = p.stamp[k] + (old.known() && !bbo.known()) as i64;
                p.stamp[k] = if stamp > 0 { stamp } else { t - p.age[k] }.max(floor);
                p.age[k] = t - p.stamp[k];
                self.changed(pair, venue, t, out);
            }
            Event::Trade { pair, venue, price, size, buy, stamp } => {
                let (min_bps, depth_usd) = (self.rec.xemm_min_bps, self.rec.depth_usd);
                let p = &mut self.pairs[pair];
                let (trades, usd) = match venue {
                    Leg::Left => (&mut p.summary.a_trades, &mut p.summary.a_usd),
                    Leg::Right => (&mut p.summary.l_trades, &mut p.summary.l_usd),
                };
                *trades += 1;
                *usd += price * size;
                if min_bps.is_some_and(|min| could_fill(venue, buy, price, p.ring.iter().map(|(_, a, l, ..)| (a, l)), min, depth_usd)) {
                    let age = if stamp > 0 { t - stamp } else { p.age[venue as usize] };
                    self.write_since(pair, t - PREROLL_MS, out);
                    let p = &mut self.pairs[pair];
                    p.hot_until = t + TAIL_MS;
                    let side = if buy { "B" } else { "S" };
                    out(format!("T\t{t}\t{}\t{}\t{price}\t{size}\t{side}\t{age}", p.name, venue.code()));
                }
            }
        }
    }

    /// `venue`'s connection ended: its states are unknown until they update again.
    pub fn closed(&mut self, venue: Leg, t: i64, out: &mut impl FnMut(String)) {
        let t = self.tick(t, out);
        out(format!("G\t{t}\t{}", venue.code()));
        for pair in 0..self.pairs.len() {
            self.on_event(t, Event::Book { pair, venue, bbo: Bbo::default(), stamp: 0 }, out);
        }
    }

    /// Moves the clock to `t` (never back: stamps from two connections can cross) and writes the
    /// summaries of every window that ended by then. Returns the clock.
    pub fn tick(&mut self, t: i64, out: &mut impl FnMut(String)) -> i64 {
        self.now = self.now.max(t);
        while self.now >= self.window_start + WINDOW_MS {
            self.close_window(self.window_start + WINDOW_MS, out);
        }
        self.now
    }

    /// Ends the run at `t`: both connections close (a tail cut short says so), and the window
    /// running is summarized, cut short there.
    pub fn finish(&mut self, t: i64, out: &mut impl FnMut(String)) {
        // The closing mark must also survive compression, even if the last market move was cold.
        for pair in 0..self.pairs.len() { self.write_since(pair, t, out); }
        self.closed(Leg::Left, t, out);
        self.closed(Leg::Right, t, out);
        let t = self.tick(t, out);
        self.close_window(t, out);
    }

    /// Writes the window's summaries.
    fn close_window(&mut self, end: i64, out: &mut impl FnMut(String)) {
        for pair in 0..self.pairs.len() {
            self.advance(pair, end);
            let p = &mut self.pairs[pair];
            out(p.summary.line(self.window_start, &p.name));
            p.summary = Summary::default();
        }
        self.window_start = end;
    }

    /// Accumulates the summary over the time since the pair's last change.
    fn advance(&mut self, pair: usize, t: i64) {
        let depth_usd = self.rec.depth_usd;
        let p = &mut self.pairs[pair];
        let dt = (t - p.last_t).max(0) as f64 / 1e3;
        p.last_t = p.last_t.max(t);
        let s = &mut p.summary;
        if dt == 0.0 {
            return;
        }
        let (a, l) = (&p.a, &p.l);
        if !(a.known() && l.known()) {
            s.down += dt;
            return;
        }
        let basis = (l.mid() - a.mid()) / a.mid() * 1e4;
        if s.up == 0.0 {
            (s.basis_min, s.basis_max) = (basis, basis);
        }
        s.up += dt;
        s.spread_a += dt * (a.ask - a.bid) / a.mid() * 1e4;
        s.spread_l += dt * (l.ask - l.bid) / l.mid() * 1e4;
        s.top_a += dt * a.top_usd();
        s.top_l += dt * l.top_usd();
        s.basis += dt * basis;
        s.basis_min = s.basis_min.min(basis);
        s.basis_max = s.basis_max.max(basis);
        if [a, l].iter().any(|b| b.held(false).min(b.held(true)) < depth_usd) {
            s.thin += dt;
        }
    }

    /// The pair's `venue` leg changed at `t`: keep the state for the pre-roll, and record it if it
    /// falls in a tail, or if the leg, with any of the other leg's states in the pre-roll (other feed
    /// delays could pair them), reaches the floor: then with the pre-roll. Unrecorded, it marks the leg unknown from its stamp (`R`) if the leg
    /// was recorded since its last mark.
    fn changed(&mut self, pair: usize, venue: Leg, t: i64, out: &mut impl FnMut(String)) {
        let p = &mut self.pairs[pair];
        p.ring.push_back((t, p.a, p.l, p.stamp, false));
        while p.ring.len() >= 2 && p.ring[1].0 <= t - PREROLL_MS {
            p.ring.pop_front();
        }
        // A leg's value and stamp in a ring state.
        let leg = |s: &(i64, Bbo, Bbo, [i64; 2], bool), k: usize| (if k == 0 { s.1 } else { s.2 }, s.3[k]);
        let (k, o) = (venue as usize, 1 - venue as usize);
        let now = leg(p.ring.back().expect("pushed"), k).0;
        let hot = p.ring.iter().any(|s| {
            let other = leg(s, o).0;
            let (a, l) = if k == 0 { (&now, &other) } else { (&other, &now) };
            [true, false].iter().any(|&buy_left| edge(a, l, buy_left, LADDER_USD[0]).is_some_and(|e| e >= p.floor))
        });
        if hot {
            self.write_since(pair, t - PREROLL_MS, out);
            self.pairs[pair].hot_until = t + TAIL_MS;
        } else if t <= p.hot_until {
            self.write_since(pair, t, out);
        }
        let (p, k) = (&mut self.pairs[pair], venue as usize);
        if p.armed[k] && !p.ring.back().is_some_and(|s| s.4) {
            out(format!("R\t{t}\t{}\t{}\t{}", p.name, venue.code(), p.age[k]));
            p.armed[k] = false;
        }
    }

    /// Writes the pair's states in force at `from` or later that are not written yet, from the
    /// first of `from`'s millisecond: other feed delays can make any of them the state in force.
    fn write_since(&mut self, pair: usize, from: i64, out: &mut impl FnMut(String)) {
        let depth_usd = self.rec.depth_usd;
        let p = &mut self.pairs[pair];
        let at = p.ring.iter().rev().map(|s| s.0).find(|&at| at <= from).unwrap_or(i64::MIN);
        let start = p.ring.partition_point(|s| s.0 < at);
        for s in p.ring.range_mut(start..).filter(|s| !s.4) {
            out(state_line(s, &p.name, depth_usd));
            s.4 = true;
            p.summary.rows += 1;
        }
        // The state in force is recorded: both legs' next unrecorded changes are marked.
        p.armed = [true; 2];
    }
}

fn state_line(&(t, a, l, stamp, _): &(i64, Bbo, Bbo, [i64; 2], bool), pair: &str, depth_usd: f64) -> String {
    format!("B\t{t}\t{pair}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}", a.bid, a.ask, l.bid, l.ask, depth_flags(&a, &l, depth_usd), t - stamp[0], t - stamp[1], a.depth_field(), l.depth_field())
}

#[derive(Deserialize)]
struct AsterFrame {
    data: AsterData,
}

#[derive(Deserialize)]
#[serde(tag = "e")]
enum AsterData {
    #[serde(rename = "bookTicker")]
    Book {
        s: String,
        b: String,
        #[serde(rename = "B")]
        bid_size: String,
        a: String,
        #[serde(rename = "A")]
        ask_size: String,
        #[serde(rename = "T", default)]
        stamp: i64,
    },
    #[serde(rename = "aggTrade")]
    Trade {
        s: String,
        p: String,
        q: String,
        m: bool,
        #[serde(rename = "T", default)]
        stamp: i64,
    },
}

/// An Aster combined-stream frame for one of `index`'s symbols, stamped with its transaction time.
pub fn aster_event(text: &str, index: &HashMap<String, usize>) -> Result<Option<Event>> {
    let frame: AsterFrame = serde_json::from_str(text)?;
    Ok(match frame.data {
        AsterData::Book { s, b, bid_size, a, ask_size, stamp } => index.get(&s).map(|&pair| -> Result<Event> {
            // Aster's touch alone (its depth stream is 10 frames a second a symbol): an order larger
            // than it is not priced, so a thin Aster book is still understated.
            let bbo = Bbo::of([(b.parse()?, bid_size.parse()?)], [(a.parse()?, ask_size.parse()?)]);
            Ok(Event::Book { pair, venue: Leg::Left, bbo, stamp })
        }),
        // `m`: the buyer was the maker, so the aggressor sold.
        AsterData::Trade { s, p, q, m, stamp } => index.get(&s).map(|&pair| -> Result<Event> {
            Ok(Event::Trade { pair, venue: Leg::Left, price: p.parse()?, size: q.parse()?, buy: !m, stamp })
        }),
    }
    .transpose()?)
}

#[derive(Deserialize)]
struct LighterFrame {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    channel: String,
    /// ms
    #[serde(default)]
    timestamp: i64,
    /// µs, of the book
    #[serde(default)]
    last_updated_at: i64,
    order_book: Option<LighterUpdate>,
    #[serde(default)]
    trades: Vec<LighterTrade>,
    #[serde(default)]
    liquidation_trades: Vec<LighterTrade>,
}

#[derive(Deserialize)]
struct LighterUpdate {
    #[serde(default)]
    bids: Vec<LighterLevel>,
    #[serde(default)]
    asks: Vec<LighterLevel>,
    begin_nonce: i64,
    nonce: i64,
}

#[derive(Deserialize)]
struct LighterLevel {
    price: String,
    size: String,
}

#[derive(Deserialize)]
struct LighterTrade {
    price: String,
    size: String,
    is_maker_ask: bool,
    /// ms
    #[serde(default)]
    timestamp: i64,
}

/// Lighter's whole books, from a snapshot on subscribing then deltas chained by nonce.
#[derive(Default)]
pub struct Lighter {
    /// By market: its bids and asks, and the nonce they stand at.
    books: HashMap<usize, ([Side; 2], i64)>,
}

impl Lighter {
    /// `market`'s connection opened or ended: its book is gone until the next snapshot.
    pub fn reset(&mut self, market: usize) {
        self.books.remove(&market);
    }

    /// A frame's events for `index`'s markets (id -> market), stamped with the book's last update
    /// (else the frame's time) or the trade's time. The trades sent on subscribing are history and
    /// are skipped; liquidations fill resting orders like any trade. An error is a missed update:
    /// only a new snapshot mends the book.
    pub fn events(&mut self, text: &str, index: &HashMap<u32, usize>) -> Result<Vec<Event>> {
        let frame: LighterFrame = serde_json::from_str(text)?;
        let Some(&pair) = frame.channel.split_once(':').and_then(|(_, id)| id.parse().ok()).and_then(|id: u32| index.get(&id)) else {
            return Ok(Vec::new());
        };
        let mut events = Vec::new();
        match (frame.kind.as_str(), frame.order_book) {
            (kind @ ("subscribed/order_book" | "update/order_book"), Some(update)) => {
                let snapshot = kind.starts_with("subscribed");
                if snapshot {
                    self.books.insert(pair, Default::default());
                }
                // Deltas before their snapshot have nothing to apply to.
                let Some((sides, nonce)) = self.books.get_mut(&pair) else { return Ok(events) };
                if !snapshot && update.nonce <= *nonce {
                    return Ok(events);
                }
                ensure!(snapshot || update.begin_nonce <= *nonce, "market {}: a book update was missed", frame.channel);
                for (side, levels) in sides.iter_mut().zip([&update.bids, &update.asks]) {
                    for l in levels {
                        side.set(l.price.parse()?, l.size.parse()?);
                    }
                }
                *nonce = update.nonce;
                let bbo = Bbo::of(sides[0].ascending().rev(), sides[1].ascending());
                let stamp = if frame.last_updated_at > 0 { frame.last_updated_at / 1000 } else { frame.timestamp };
                events.push(Event::Book { pair, venue: Leg::Right, bbo, stamp });
            }
            ("update/trade", _) => {
                for t in frame.trades.iter().chain(&frame.liquidation_trades) {
                    let (price, size) = (t.price.parse::<f64>()?, t.size.parse::<f64>()?);
                    // The maker was the ask, so the aggressor bought.
                    events.push(Event::Trade { pair, venue: Leg::Right, price, size, buy: t.is_maker_ask, stamp: t.timestamp });
                }
            }
            _ => {}
        }
        Ok(events)
    }
}

/// Records until `stop`: each UTC day is one run (a new file) with that day's pairs.
pub async fn run(cfg: Config, dir: PathBuf, stop: CancellationToken) -> Result<()> {
    while !stop.is_cancelled() {
        // A boot can come before the network: waiting here resumes within seconds of its return.
        let (pairs, mismatched) = loop {
            match universe::discover(&cfg.collect).await {
                Ok(found) => break found,
                Err(e) => tracing::warn!("discovering the pairs: {e:#}"),
            }
            tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        };
        let names: Vec<&str> = pairs.iter().map(|p| p.name.as_str()).collect();
        tracing::info!("{} pairs: {}", pairs.len(), names.join(" "));
        if !mismatched.is_empty() {
            tracing::info!("same name, different price (skipped): {mismatched:?}");
        }
        let rec = Recording::new(&cfg.report, &pairs);
        let now = wall_ms();
        let (store, writer) = Store::open(&dir, header(&cfg, &rec, &pairs)?)?;
        let day_end = now - now.rem_euclid(DAY_MS) + DAY_MS;
        let run = stop.child_token();
        // A venue down at discovery (a boot before its network, a blip at midnight) rejoins within
        // minutes of answering again, in a new run, rather than at the next UTC day.
        let expected = venues_of(&cfg.collect.routes);
        if venues(&pairs) < expected {
            let (collect, run) = (cfg.collect.clone(), run.clone());
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = run.cancelled() => return,
                        _ = tokio::time::sleep(Duration::from_secs(300)) => {}
                    }
                    if universe::discover(&collect).await.is_ok_and(|(pairs, _)| venues(&pairs) == expected) {
                        tracing::info!("every venue answers again: a new run adds its routes");
                        return run.cancel();
                    }
                }
            });
        }
        run_day(Collector::new(&rec, &pairs, now), &pairs, cfg.report.xemm.enabled, &store, day_end, &run).await;
        run.cancel();
        store.stop();
        tokio::task::spawn_blocking(move || writer.join()).await?.map_err(|_| anyhow::anyhow!("the store writer panicked"))??;
    }
    Ok(())
}

/// A data file's first lines.
pub fn header(cfg: &Config, rec: &Recording, pairs: &[Pair]) -> Result<Vec<String>> {
    let params = json!({ "version": crate::report::VERSION, "stamps": "engine", "collect": &cfg.collect, "recording": rec, "preroll_ms": PREROLL_MS, "stall_ms": STALL_MS, "tail_ms": TAIL_MS, "window_ms": WINDOW_MS, "ladder_usd": LADDER_USD,
        "hyperliquid_source": if std::env::var_os("HL_PUBLIC_WS").is_some() { "central_hub" } else { "direct" }, "receipt_clock": "consumer arrival after local relay" });
    Ok(vec![format!("P\t{params}"), format!("U\t{}", serde_json::to_string(pairs)?)])
}

/// How many venues `routes` ("L-H") name.
fn venues_of(routes: &[String]) -> usize {
    routes.iter().flat_map(|r| r.split('-')).collect::<std::collections::HashSet<_>>().len()
}

fn venues(pairs: &[Pair]) -> usize {
    pairs.iter().flat_map(|p| [p.left.venue, p.right.venue]).collect::<std::collections::HashSet<_>>().len()
}

/// Unique venue instruments and their destinations. One subscription supplies several routes.
pub fn routing(pairs: &[Pair]) -> (Vec<Market>, Vec<Vec<(usize, Leg, f64)>>) {
    let mut markets = Vec::new();
    let mut destinations: Vec<Vec<(usize, Leg, f64)>> = Vec::new();
    let mut index = HashMap::new();
    for (pair, p) in pairs.iter().enumerate() {
        for (market, leg, scale) in [(&p.left, Leg::Left, 1.0), (&p.right, Leg::Right, p.scale)] {
            let i = *index.entry((market.venue, market.symbol.clone())).or_insert_with(|| {
                markets.push(market.clone()); destinations.push(Vec::new()); markets.len() - 1
            });
            destinations[i].push((pair, leg, scale));
        }
    }
    (markets, destinations)
}

pub fn deliver(collector: &mut Collector, t: i64, event: Event, destinations: &[Vec<(usize, Leg, f64)>], out: &mut impl FnMut(String)) {
    let market = match event { Event::Book { pair, .. } | Event::Trade { pair, .. } => pair };
    for &(pair, venue, scale) in &destinations[market] {
        let event = match event {
            Event::Book { bbo, stamp, .. } => Event::Book { pair, venue, stamp, bbo: bbo.scaled(scale) },
            Event::Trade { price, size, buy, stamp, .. } => Event::Trade { pair, venue, price: price / scale, size: size * scale, buy, stamp },
        };
        collector.on_event(t, event, out);
    }
}

async fn run_day(mut collector: Collector, pairs: &[Pair], prints: bool, store: &Store, day_end: i64, stop: &CancellationToken) {
    enum Incoming { Opened, Closed, Text(String) }
    let day = stop.child_token();
    let (markets, destinations) = routing(pairs);
    let (tx, mut rx) = mpsc::channel::<(usize, i64, Incoming)>(QUEUE);
    let mut tasks = tokio::task::JoinSet::new();
    let mut connections = Vec::new();
    // Hyperliquid's bbo, l2Book and trades; Lighter's order_book and trade. Only XEMM reads prints.
    let channels = if prints { 3 } else { 2 };
    for venue in [Venue::Aster, Venue::Lighter, Venue::Hyperliquid] {
        let ids: Vec<usize> = markets.iter().enumerate().filter(|(_, m)| m.venue == venue).map(|(i, _)| i).collect();
        let chunk = match venue { Venue::Aster => feeds::ASTER_STREAMS_PER_CONNECTION / 2, Venue::Lighter => feeds::LIGHTER_SUBSCRIPTIONS_PER_CONNECTION / 2, Venue::Hyperliquid => 300 };
        for ids in ids.chunks(chunk) {
            let (url, mut subscribe): (String, Vec<String>) = match venue {
                Venue::Aster => (format!("{}/stream?streams={}", feeds::ASTER_WS, ids.iter().flat_map(|&i| ["bookTicker", "aggTrade"].map(|s| format!("{}@{s}", markets[i].symbol.to_lowercase()))).collect::<Vec<_>>().join("/")), Vec::new()),
                Venue::Lighter => (feeds::LIGHTER_WS.to_string(), ids.iter().map(|&i| markets[i].id.expect("Lighter market id")).flat_map(|id| ["order_book", "trade"][..channels - 1].iter().map(move |c| json!({"type":"subscribe", "channel":format!("{c}/{id}")}).to_string())).collect()),
                Venue::Hyperliquid => (feeds::hyperliquid_ws(), ids.iter().flat_map(|&i| [json!({"type":"bbo","coin":markets[i].symbol}), json!({"type":"l2Book","coin":markets[i].symbol,"fast":true}), json!({"type":"trades","coin":markets[i].symbol})].into_iter().take(channels).map(|subscription| json!({"method":"subscribe", "subscription":subscription}).to_string())).collect()),
            };
            if venue == Venue::Hyperliquid && url != feeds::HYPERLIQUID_WS {
                subscribe.insert(0, json!({"method":"register", "coins":ids.iter().map(|&i| &markets[i].symbol).collect::<Vec<_>>()}).to_string());
            }
            let connection = connections.len();
            let resync = std::sync::Arc::new(tokio::sync::Notify::new());
            connections.push((venue, ids.to_vec(), resync.clone()));
            let (tx, day) = (tx.clone(), day.clone());
            tasks.spawn(async move {
                let mut dropped = 0u64;
                feeds::follow(&url, &format!("{venue:?}"), &subscribe, &day, &resync, |wire| {
                    let message = match wire { Wire::Opened => Incoming::Opened, Wire::Closed => Incoming::Closed, Wire::Text(text) => Incoming::Text(text.to_string()) };
                    if tx.try_send((connection, wall_ms(), message)).is_err() {
                        dropped += 1;
                        if dropped.is_power_of_two() { tracing::warn!("{venue:?}: collector behind; {dropped} frames dropped"); }
                    }
                }).await
            });
        }
    }
    drop(tx);
    let aster_index: HashMap<String, usize> = markets.iter().enumerate().filter(|(_, m)| m.venue == Venue::Aster).map(|(i, m)| (m.symbol.clone(), i)).collect();
    let lighter_index: HashMap<u32, usize> = markets.iter().enumerate().filter(|(_, m)| m.venue == Venue::Lighter).map(|(i, m)| (m.id.unwrap(), i)).collect();
    let hl_index: HashMap<String, usize> = markets.iter().enumerate().filter(|(_, m)| m.venue == Venue::Hyperliquid).map(|(i, m)| (m.symbol.clone(), i)).collect();
    let (mut hl, mut lighter) = (crate::hyperliquid::Feed::default(), Lighter::default());
    let mut out = |line: String| store.line(line);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut traffic = [(0u64, 0u64); 3];
    let mut next_log = wall_ms() + WINDOW_MS;
    loop {
        tokio::select! {
            item = rx.recv() => {
                let Some((connection, t, message)) = item else { break };
                let (venue, ids, resync) = &connections[connection];
                let events = match message {
                    Incoming::Opened | Incoming::Closed => None,
                    Incoming::Text(text) => {
                        let counter = &mut traffic[*venue as usize];
                        *counter = (counter.0 + 1, counter.1 + text.len() as u64);
                        let events = match venue {
                            Venue::Aster => aster_event(&text, &aster_index).map(|e| e.into_iter().collect()),
                            Venue::Lighter => lighter.events(&text, &lighter_index),
                            Venue::Hyperliquid => hl.events(&text, &hl_index, t),
                        };
                        events.inspect_err(|e| {
                            tracing::warn!("{venue:?}: unreadable frame; invalidating affected books: {e:#}");
                            if *venue == Venue::Lighter { resync.notify_one(); }
                        }).ok()
                    }
                };
                match events {
                    Some(events) => events.into_iter().for_each(|e| deliver(&mut collector, t, e, &destinations, &mut out)),
                    // A connection opened or closed, or a frame not understood: its books are unknown.
                    None => {
                        if *venue == Venue::Hyperliquid { hl.reset(); }
                        for &pair in ids {
                            lighter.reset(pair);
                            deliver(&mut collector, t, Event::Book { pair, venue: Leg::Left, bbo: Bbo::default(), stamp: 0 }, &destinations, &mut out);
                        }
                    }
                }
            }
            _ = tick.tick() => {
                let now = wall_ms();
                if now >= day_end { break; }
                for event in hl.expire(now) { deliver(&mut collector, now, event, &destinations, &mut out); }
                collector.tick(now, &mut out);
                if now >= next_log {
                    for (venue, (frames, bytes)) in [Venue::Aster, Venue::Lighter, Venue::Hyperliquid].into_iter().zip(traffic) {
                        tracing::info!("last 5 min: {venue:?} {:.0} frames/s {:.1} KB/s", frames as f64 / 300.0, bytes as f64 / 300_000.0);
                    }
                    tracing::info!("Hyperliquid ignored: {} historical trades, {} duplicates", hl.historical, hl.duplicates);
                    // The memory history, kept by the rotated container logs: a leak is steady growth.
                    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
                    let kb = |key: &str| status.lines().find_map(|l| l.strip_prefix(key)).map_or("?", str::trim);
                    tracing::info!("memory: RSS {} (heap {}, peak {})", kb("VmRSS:"), kb("RssAnon:"), kb("VmHWM:"));
                    traffic = [(0, 0); 3];
                    next_log = now + WINDOW_MS;
                }
            }
            _ = day.cancelled() => break,
        }
    }
    collector.finish(wall_ms().min(day_end), &mut out);
    day.cancel();
    while tasks.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(name: &str) -> Pair {
        Pair {
            name: name.into(), scale: 1.0,
            left: Market { venue: Venue::Aster, symbol: format!("{name}USDT"), id: None, subtypes: vec![], volume_usd: 0.0 },
            right: Market { venue: Venue::Lighter, symbol: name.into(), id: Some(1), subtypes: vec![], volume_usd: 0.0 },
        }
    }

    /// Depth $130, taker states from 6 bps (a crypto pair: Aster 4 + Lighter Standard 0 + 2), XEMM
    /// from 5 bps.
    fn rec() -> Recording {
        Recording { tail_ms: TAIL_MS, depth_usd: 130.0, xemm_min_bps: Some(5.0), floors: BTreeMap::from([("X".into(), 6.0)]) }
    }

    fn bbo(bid: f64, ask: f64) -> Bbo {
        Bbo::of([(bid, 10.0)], [(ask, 10.0)])
    }

    /// A line without the depth fields of a `B`.
    fn head(line: &str) -> String {
        line.split('\t').take(10).collect::<Vec<_>>().join("\t")
    }

    fn book(venue: Leg, bid: f64, ask: f64) -> Event {
        Event::Book { pair: 0, venue, bbo: bbo(bid, ask), stamp: 0 }
    }

    /// Each line's kind and time, as "B1000".
    fn times(lines: &[String]) -> Vec<String> {
        lines.iter().map(|l| l.split('\t').take(2).collect()).collect()
    }

    #[test]
    fn edges_are_bps_of_the_aster_mid_and_need_the_depth() {
        // Aster 100.00/100.02 (mid 100.01), Lighter 100.08/100.10: buying Aster at 100.02 and
        // selling Lighter at 100.08 earns 6 cents; the other way loses 10.
        let (a, l) = (bbo(100.0, 100.02), bbo(100.08, 100.10));
        assert!((edge(&a, &l, true, 130.0).unwrap() - 0.06 / 100.01 * 1e4).abs() < 1e-9);
        assert!((edge(&a, &l, false, 130.0).unwrap() + 0.10 / 100.01 * 1e4).abs() < 1e-9);
        // $1,000 at each top: short of a $2,000 depth, neither direction counts.
        assert_eq!((edge(&a, &l, true, 2_000.0), edge(&a, &l, false, 2_000.0)), (None, None));
        assert_eq!(edge(&Bbo::default(), &l, true, 130.0), None);
        // Only the Lighter bid ($100.08) is short of a $130 depth: flag 4 is off.
        assert_eq!(depth_flags(&a, &Bbo { bid_size: 1.0, ..l }, 130.0), 0b1011);

        // A 5 bps quote on Aster, priced from these books, bids at most 100.08 - 5 bps of 100.01
        // (the lower mid) = 100.0300 and never above Aster's 100.00 bid: only a sale below 100.00
        // could fill it.
        let once = || std::iter::once((&a, &l));
        assert!(!could_fill(Leg::Left, false, 100.0, once(), 5.0, 130.0));
        assert!(could_fill(Leg::Left, false, 99.99, once(), 5.0, 130.0));
        // A 10 bps quote bids at most 99.98: a sale at 99.99 is not through it.
        assert!(!could_fill(Leg::Left, false, 99.99, once(), 10.0, 130.0));
        // On Lighter, a buy must lift its 100.10 ask and clear Aster's 100.02 ask by 5 bps.
        assert!(could_fill(Leg::Right, true, 100.11, once(), 5.0, 130.0));
        assert!(!could_fill(Leg::Right, true, 100.06, once(), 1.0, 130.0));
        // Over a pre-roll the touch of one state and the hedge of another can make a quote, as
        // they would with other feed delays: here each state alone has an unknown leg.
        let unknown = Bbo::default();
        assert!(could_fill(Leg::Left, false, 99.99, [(&a, &unknown), (&unknown, &l)].into_iter(), 5.0, 130.0));
    }

    #[test]
    fn venue_frames_parse_and_lighter_history_is_skipped() {
        let index = HashMap::from([(7u32, 0usize)]);
        let mut lighter = Lighter::default();
        // A snapshot, then deltas chained by nonce, stamped by the book's last update (us).
        let frame = |kind: &str, begin: i64, nonce: i64, at: i64, bids: &str| format!(r#"{{"channel":"order_book:7","last_updated_at":{at},"order_book":{{"code":0,"asks":[{{"price":"2.5","size":"5"}}],"bids":[{bids}],"nonce":{nonce},"begin_nonce":{begin}}},"timestamp":1501,"type":"{kind}/order_book"}}"#);
        let book = |bids: &[(f64, f64)], stamp| vec![Event::Book { pair: 0, venue: Leg::Right, bbo: Bbo::of(bids.to_vec(), [(2.5, 5.0)]), stamp }];
        assert_eq!(lighter.events(&frame("update", 1, 2, 1_400_000, ""), &index).unwrap(), [], "before its snapshot");
        assert_eq!(lighter.events(&frame("subscribed", 0, 10, 1_500_123, r#"{"price":"2.25","size":"4"}"#), &index).unwrap(), book(&[(2.25, 4.0)], 1500));
        assert_eq!(lighter.events(&frame("update", 10, 12, 1_600_000, r#"{"price":"2.26","size":"9"}"#), &index).unwrap(), book(&[(2.26, 9.0), (2.25, 4.0)], 1600));
        assert_eq!(lighter.events(&frame("update", 12, 13, 0, r#"{"price":"2.26","size":"0"}"#), &index).unwrap(), book(&[(2.25, 4.0)], 1501));
        assert!(lighter.events(&frame("update", 14, 15, 1_700_000, ""), &index).is_err(), "nonce 13 to 14 was missed");
        let trade = |kind: &str| format!(r#"{{"channel":"trade:7","trades":[{{"price":"2.25","size":"3","is_maker_ask":true,"timestamp":1600}}],"type":"{kind}"}}"#);
        assert_eq!(lighter.events(&trade("subscribed/trade"), &index).unwrap(), []);
        assert_eq!(
            lighter.events(&trade("update/trade"), &index).unwrap(),
            [Event::Trade { pair: 0, venue: Leg::Right, price: 2.25, size: 3.0, buy: true, stamp: 1600 }]
        );
        let aster = HashMap::from([("NOTUSDT".to_string(), 0usize)]);
        let agg = r#"{"stream":"notusdt@aggTrade","data":{"e":"aggTrade","s":"NOTUSDT","p":"0.0021","q":"100","T":1,"m":true}}"#;
        assert_eq!(aster_event(agg, &aster).unwrap(), Some(Event::Trade { pair: 0, venue: Leg::Left, price: 0.0021, size: 100.0, buy: false, stamp: 1 }));
    }

    #[test]
    fn a_moment_records_its_preroll_and_its_tail_and_the_next_change_is_marked() {
        let mut c = Collector::new(&rec(), &[pair("X")], 0);
        let mut lines = Vec::new();
        let mut out = |l: String| lines.push(l);
        c.on_event(0, book(Leg::Left, 100.0, 100.01), &mut out); // cold
        c.on_event(1_000, book(Leg::Right, 100.0, 100.01), &mut out); // cold
        c.on_event(1_500, book(Leg::Left, 99.99, 100.0), &mut out); // cold
        // 7 bps, over the 6 bps floor: written with the 1.5 s before it, from the state in force then.
        c.on_event(2_000, book(Leg::Right, 100.07, 100.08), &mut out);
        c.on_event(2_400, book(Leg::Right, 100.0, 100.01), &mut out); // in the tail, to 6 s
        // Cold again: Lighter's first change since its last record is marked; then a second state
        // within that millisecond.
        c.on_event(6_001, book(Leg::Right, 100.0, 100.03), &mut out);
        c.on_event(6_001, book(Leg::Right, 100.0, 100.02), &mut out);
        // An Aster sale at 99.98, under its 99.99 bid and over 5 bps (of the lower mid) under the
        // 100.05 Lighter bid of 6.5 s: it could fill a quote. The pre-roll (from 5.1 s) writes the
        // states not yet written since the one in force then (2.4 s). The tail runs to 10.6 s.
        c.on_event(6_500, book(Leg::Right, 100.05, 100.06), &mut out);
        c.on_event(6_600, Event::Trade { pair: 0, venue: Leg::Left, price: 99.98, size: 1.0, buy: false, stamp: 0 }, &mut out);
        c.on_event(10_600, book(Leg::Right, 100.0, 100.01), &mut out);
        c.on_event(10_601, book(Leg::Right, 100.0, 100.02), &mut out);
        assert_eq!(times(&lines), ["B0", "B1000", "B1500", "B2000", "B2400", "R6001", "B6001", "B6001", "B6500", "T6600", "B10600", "R10601"]);
        // Ages: these events carry no stamp, so each leg's is its arrival; Aster last changed at 1.5 s.
        assert!(head(&lines[6]).ends_with("100.03\t15\t4501\t0") && head(&lines[7]).ends_with("100.02\t15\t4501\t0"));
        // $999.9 of bids and $1,000 of asks on Aster; about as much on Lighter.
        assert_eq!(lines[3], "B\t2000\tX\t99.99\t100\t100.07\t100.08\t15\t500\t0\t0,0,0,0,0,0,0,0,0,0,0:999;0,0,0,0,0,0,0,0,0,0,0,0:1000\t0,0,0,0,0,0,0,0,0,0,0,0:1000;0,0,0,0,0,0,0,0,0,0,0,0:1000");
        assert_eq!(lines[9], "T\t6600\tX\t0\t99.98\t1\tS\t0");
    }

    #[test]
    fn lines_carry_venue_ages_and_an_edge_across_arrival_order_triggers() {
        let mut c = Collector::new(&rec(), &[pair("X")], 0);
        let mut lines = Vec::new();
        let mut out = |l: String| lines.push(l);
        let at = |venue, bid, ask, stamp| Event::Book { pair: 0, venue, bbo: bbo(bid, ask), stamp };
        // Aster arrives 10 ms after its stamps, Lighter 10 then 300 ms, then once 900 ms (a stall).
        c.on_event(1_000, at(Leg::Left, 99.99, 100.0, 990), &mut out);
        c.on_event(1_000, at(Leg::Right, 100.0, 100.01, 990), &mut out);
        c.on_event(1_100, at(Leg::Left, 100.05, 100.06, 1_090), &mut out); // 4 bps
        // Lighter's 100.07 bid, stamped before Aster's last change, never met Aster's 100.00 ask
        // here (1 bps) but did on the venues (7 bps): it triggers, with its pre-roll, which adds the
        // start's unknown state.
        c.on_event(1_300, at(Leg::Right, 100.07, 100.08, 1_000), &mut out);
        // A print with its own stamp.
        c.on_event(1_400, Event::Trade { pair: 0, venue: Leg::Right, price: 100.09, size: 1.0, buy: true, stamp: 1_050 }, &mut out);
        // Cold: each leg's first change is marked at its stamp (as an age); the next is not.
        c.on_event(5_500, at(Leg::Left, 100.05, 100.07, 5_490), &mut out);
        c.on_event(5_600, at(Leg::Left, 100.05, 100.08, 5_590), &mut out);
        c.on_event(5_700, at(Leg::Right, 100.07, 100.09, 5_400), &mut out);
        c.on_event(6_000, at(Leg::Right, 100.07, 100.08, 5_100), &mut out);
        c.tick(WINDOW_MS, &mut out);
        assert_eq!(lines[..8].iter().map(|l| head(l)).collect::<Vec<_>>(), [
            "B\t0\tX\t0\t0\t0\t0\t0\t0\t0",
            "B\t1000\tX\t99.99\t100\t0\t0\t3\t10\t1000",
            "B\t1000\tX\t99.99\t100\t100\t100.01\t15\t10\t10",
            "B\t1100\tX\t100.05\t100.06\t100\t100.01\t15\t10\t110",
            "B\t1300\tX\t100.05\t100.06\t100.07\t100.08\t15\t210\t300",
            "T\t1400\tX\t1\t100.09\t1\tB\t350",
            "R\t5500\tX\t0\t10",
            "R\t5700\tX\t1\t300",
        ]);
        let s: serde_json::Value = serde_json::from_str(lines[8].strip_prefix("S\t").unwrap()).unwrap();
        assert_eq!(s["stalls"], json!([[5100, 6000]]));
    }

    #[test]
    fn the_ring_keeps_only_its_preroll() {
        let mut c = Collector::new(&rec(), &[pair("X")], 0);
        for t in (0..3_600_000).step_by(100) {
            c.on_event(t, book(Leg::Right, 100.0, 100.01), &mut |_| {});
        }
        assert!(c.pairs[0].ring.len() <= 17, "{} states in the ring", c.pairs[0].ring.len());
    }

    #[test]
    fn summaries_weight_by_time_and_close_on_window_bounds() {
        let mut c = Collector::new(&rec(), &[pair("X")], 0);
        let mut lines = Vec::new();
        let mut out = |l: String| lines.push(l);
        c.on_event(0, book(Leg::Left, 100.0, 100.02), &mut out);
        c.on_event(0, book(Leg::Right, 100.0, 100.02), &mut out); // basis 0 for 100 s
        c.on_event(100_000, book(Leg::Right, 100.02, 100.04), &mut out); // basis 2 bps for 200 s
        c.tick(WINDOW_MS, &mut out);
        let s: serde_json::Value = serde_json::from_str(lines.last().unwrap().strip_prefix("S\t").unwrap()).unwrap();
        assert_eq!(s["up"], 300.0);
        assert_eq!(s["basis"], round(0.02 / 100.01 * 1e4 * 200.0 / 300.0));
        assert_eq!(s["basis_min"], 0.0);
        // Top of book: $1,000 per side, above the $130 depth: never thin.
        assert_eq!(s["thin"], 0.0);
    }

    #[test]
    fn a_run_ends_its_tails_unknown_and_the_next_starts_unknown() {
        let unknown = |t: i64| format!("B\t{t}\tX\t0\t0\t0\t0\t0\t0\t0");
        let mut c = Collector::new(&rec(), &[pair("X")], 0);
        let mut lines = Vec::new();
        c.on_event(0, book(Leg::Left, 99.99, 100.0), &mut |l| lines.push(l));
        c.on_event(100, book(Leg::Right, 100.07, 100.08), &mut |l| lines.push(l)); // 7 bps: a tail to 4.1 s
        c.finish(500, &mut |l| lines.push(l));
        assert_eq!(lines.iter().filter(|l| l.starts_with('B')).last().map(|l| head(l)), Some(unknown(500)));

        // A pre-roll reaching back before the start says the books were unknown then.
        let mut c = Collector::new(&rec(), &[pair("X")], 1_000);
        let mut lines = Vec::new();
        c.on_event(1_100, book(Leg::Left, 99.99, 100.0), &mut |l| lines.push(l));
        c.on_event(1_200, book(Leg::Right, 100.05, 100.06), &mut |l| lines.push(l));
        c.on_event(1_300, Event::Trade { pair: 0, venue: Leg::Left, price: 99.98, size: 1.0, buy: false, stamp: 0 }, &mut |l| lines.push(l));
        assert_eq!(head(&lines[0]), unknown(1_000));
    }

    #[test]
    fn one_feed_fans_out_with_notional_preserved_and_gaps_are_local() {
        let mut al = pair("A-L:X");
        al.scale = 1000.0;
        let h = Market { venue: Venue::Hyperliquid, symbol: "kX".into(), id: None, subtypes: vec![], volume_usd: 0.0 };
        let ah = Pair { name: "A-H:kX".into(), left: al.left.clone(), right: h.clone(), scale: 1000.0 };
        let lh = Pair { name: "L-H:kX".into(), left: al.right.clone(), right: h, scale: 1.0 };
        let pairs = [al, ah, lh];
        let (markets, destinations) = routing(&pairs);
        assert_eq!(markets.len(), 3);
        let cfg = Config::load(std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/screener.toml")), &[]).unwrap();
        let rec = Recording::new(&cfg.report, &pairs);
        let mut c = Collector::new(&rec, &pairs, 0);
        for (i, m) in markets.iter().enumerate() {
            let px = if m.venue == Venue::Aster { 0.1 } else { 100.0 };
            deliver(&mut c, 1, Event::Book { pair: i, venue: Leg::Left, bbo: bbo(px, px), stamp: 0 }, &destinations, &mut |_| {});
        }
        assert_eq!(c.pairs[0].l.bid, 0.1);
        assert_eq!(c.pairs[1].l.bid, 0.1);
        assert_eq!(c.pairs[2].l.bid, 100.0);
        assert_eq!(c.pairs[1].l.top_usd(), c.pairs[2].l.top_usd());
        let hi = markets.iter().position(|m| m.venue == Venue::Hyperliquid).unwrap();
        deliver(&mut c, 2, Event::Trade { pair: hi, venue: Leg::Left, price: 100.0, size: 2.0, buy: true, stamp: 0 }, &destinations, &mut |_| {});
        assert_eq!((c.pairs[1].summary.l_usd, c.pairs[2].summary.l_usd), (200.0, 200.0));
        deliver(&mut c, 3, Event::Book { pair: hi, venue: Leg::Left, bbo: Bbo::default(), stamp: 0 }, &destinations, &mut |_| {});
        assert!(c.pairs[0].a.known() && c.pairs[0].l.known());
        assert!(!c.pairs[1].l.known() && !c.pairs[2].l.known());
    }
}
