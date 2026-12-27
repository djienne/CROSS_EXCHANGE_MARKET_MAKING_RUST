//! `report`: ranks pairs using a simplified replay model derived from the bot's rules.
//! Fills that move no book, queue-free XEMM fills, the XEMM inventory cap and reverse-maker routes are model
//! assumptions, not identical bot execution paths (see README.md, Known limits).
//!
//! - **Taker-taker**, as `taker/arb.rs` and `entry_gate.rs` decide, on the books as they arrived: the
//!   order is the clip, cut to the position's room and to a `depth_multiple`-th of what both books
//!   hold; its edge is priced over that multiple; the percentile gate reads the samples the bot
//!   would have taken; then the hold (`confirm_ms`), the jump guard, the cooldown. Each leg fills at
//!   the order's average price on its venue's book after its latency. PnL is the trades' cash plus
//!   the leftover hedged inventory closed at the last window's mean basis.
//! - **XEMM**, maker on one venue and a taker hedge on the other, as `quote_engine.rs` prices it:
//!   the quote is priced from the state `quote_age` before the trade (an Aster print is moved back
//!   to the book change it made); the prints of one ms *through* it fill min(their sum, clip)
//!   (queue position ignored); both sides quote, the one that would grow the inventory past the cap
//!   full; a fill pauses the market for the cooldown; the hedge fills at the recorded state after
//!   the fill notice and the hedge latency, and a fill below the hedge's minimum, held then
//!   corrected by the bot, at the same time (one that grew the inventory, flattened on the maker
//!   venue); the leftover inventory closes as the taker's. Run in both directions with the bot's
//!   settings (required edge, distance gate, skipped behind a thin maker top), and as a sweep of the
//!   required edge without the gate.
//! - **Timing.** By default the states and prints replay at their arrival here, as recorded.
//!   `--scenario` rebuilds them on the venues' clocks (`timeline`): decisions and quotes on the bot's
//!   view (each venue a constant delay after its stamp), fills and hedges on the venues' books.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{bail, ensure, Context, Result};
use chrono::{Days, NaiveDate};
use serde::Serialize;
use serde_json::Value;

use crate::book::Bbo;
use crate::collect::{edge, Recording, Leg, PREROLL_MS, STALL_MS, TAIL_MS};
use crate::config::{Report, Scenario};
use crate::universe::{self, Pair};

#[derive(clap::Args)]
pub struct Args {
    #[arg(long, default_value = "data")]
    data: PathBuf,
    /// First UTC day scored (YYYY-MM-DD); the gate also reads the days before it.
    #[arg(long)]
    since: Option<String>,
    /// Last UTC day scored (YYYY-MM-DD).
    #[arg(long)]
    until: Option<String>,
    /// Lighter account tier, standard or premium (default: screener.toml).
    #[arg(long)]
    lighter: Option<String>,
    /// Multiplies every latency: a sensitivity check (0 = none).
    #[arg(long, default_value_t = 1.0)]
    latency: f64,
    /// Replays the books on the venues' clocks with a scenario's feed delays (`[report.scenario.*]`).
    /// Default: arrival times here, as recorded.
    #[arg(long)]
    scenario: Option<String>,
    /// JSON instead of a table.
    #[arg(long)]
    json: bool,
    /// Scores the pairs in N passes over the files, each holding 1/N of them: the same report (each
    /// pair is scored on its own), N times the read time, less memory. Default: enough for `PASS_BYTES`.
    #[arg(long)]
    pair_groups: Option<u64>,
    /// Only the pairs whose name starts with this: L-H:, or L-H:CASHCAT.
    #[arg(long, default_value = "")]
    pairs: String,
    /// Only the taker (no XEMM, prints not read), each of its trades in the JSON (`log`).
    #[arg(long)]
    taker_only: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct State {
    pub t: i64,
    pub a: Bbo,
    pub l: Bbo,
    /// Each leg's age against its venue's stamp (`t` minus the stamp; v3, else 0).
    pub age: [i32; 2],
}

#[derive(Debug, Clone, Copy)]
pub struct Trade {
    pub t: i64,
    pub venue: Leg,
    pub price: f64,
    pub size: f64,
    pub buy: bool,
    /// As `State::age`.
    pub age: i32,
}

#[derive(Debug, Default)]
struct Series {
    states: Vec<State>,
    trades: Vec<Trade>,
    /// `R` marks: (time, leg, age).
    marks: Vec<(i64, Leg, i32)>,
    summaries: Vec<Value>,
}

/// The last recorded state at or before `t`. Callers only ask within a recorded moment (at most
/// the pre-roll before, or the tail after, a trigger), where every change was recorded.
pub fn state_at(states: &[State], t: i64) -> Option<&State> {
    states.partition_point(|s| s.t <= t).checked_sub(1).map(|i| &states[i])
}

/// `leg`'s book on its venue's own clock at `t`, for an order decided at `states[i]`: its last state
/// stamped by then, which arrives here a feed delay later (Hyperliquid's ~250 ms). On 16 live
/// CASHCAT hedges of 2026-12-01 to 12-06 the touch by the venue's clock was 1.3 bps from the real
/// fill on average, the touch arrived here by then 4.6.
fn venue_book(states: &[State], i: usize, leg: Leg, t: i64) -> Option<Bbo> {
    let k = leg as usize;
    let recorded = states[i..].iter().take_while(|s| s.t <= states[i].t + TAIL_MS);
    let s = recorded.take_while(|s| s.t - s.age[k] as i64 <= t).last()?;
    Some(if k == 0 { s.a } else { s.l }).filter(Bbo::known)
}

/// The window the bot looks back for a jump (PRIOR_MOVE_WINDOW_MS).
const PRIOR_MOVE_MS: i64 = 1_500;

/// As the bot's `prior_move_bps`: the larger move toward the gap, bps, of the two touches it trades
/// over the window before `t`, `states[i]` in force (its pre-roll: every state of it is recorded).
fn prior_move_bps(states: &[State], i: usize, t: i64, buy_left: bool) -> f64 {
    let now = &states[i];
    let from = states.partition_point(|s| s.t <= t - PRIOR_MOVE_MS).saturating_sub(1).min(i);
    let Some(old) = states[from..=i].iter().find(|s| s.a.known() && s.l.known()) else { return 0.0 };
    let bps = |new: f64, old: f64| (new - old) / old * 1e4;
    if buy_left { (-bps(now.a.ask, old.a.ask)).max(bps(now.l.bid, old.l.bid)) } else { bps(now.a.bid, old.a.bid).max(-bps(now.l.ask, old.l.ask)) }
}

fn day(t: i64) -> i64 {
    t.div_euclid(86_400_000)
}

/// Where the replay places the books and prints (`--scenario`).
#[derive(Clone, Copy)]
enum Timing<'a> {
    /// As recorded, at arrival here.
    Arrival,
    /// Rebuilt at the venue stamps plus a scenario's feed delays.
    Delays(&'a Scenario),
}

/// The pair's books rebuilt from the venue stamps: as the bot sees them (`view`: each leg at its
/// stamp plus its `delays` ms) and as they stood on the venues (`venue`), its prints at their
/// stamps, and the ms left out around stalls. From an `R` mark a leg is unrecorded (NaN) until its
/// next state.
fn timeline(s: &Series, delays: [i64; 2]) -> (Vec<State>, Vec<State>, Vec<Trade>, i64) {
    let unrecorded = Bbo { bid: f64::NAN, ask: f64::NAN, ..Bbo::default() };
    // One leg's entries (time, arrival, line, book) in time order. On a tie a mark comes first: a
    // state of its stamp and arrival is the one it marked, written later.
    let leg = |k: usize, delay: i64| {
        let marks = s.marks.iter().filter(|m| m.1 as usize == k).map(|&(t, _, age)| (t - age as i64 + delay, t, usize::MAX, unrecorded));
        let states = s.states.iter().enumerate().map(|(i, st)| (st.t - st.age[k] as i64 + delay, st.t, i, if k == 0 { st.a } else { st.l }));
        let mut entries: Vec<_> = marks.chain(states).collect();
        entries.sort_by_key(|e| (e.0, e.1));
        entries
    };
    // Both legs in time order; a line's two legs at one time make one state.
    let merge = |legs: [Vec<(i64, i64, usize, Bbo)>; 2]| {
        let (mut next, mut books, mut out) = ([0, 0], [Bbo::default(); 2], Vec::new());
        while let Some(k) = (0..2).filter(|&k| next[k] < legs[k].len()).min_by_key(|&k| { let e = &legs[k][next[k]]; (e.0, e.1, e.2) }) {
            let (t, _, line, book) = legs[k][next[k]];
            (books[k], next[k]) = (book, next[k] + 1);
            if let Some(&(_, _, _, other)) = legs[1 - k].get(next[1 - k]).filter(|e| e.0 == t && e.2 == line) {
                (books[1 - k], next[1 - k]) = (other, next[1 - k] + 1);
            }
            out.push(State { t, a: books[0], l: books[1], age: [0, 0] });
        }
        out
    };
    let mut trades: Vec<Trade> = s.trades.iter().map(|tr| Trade { t: tr.t - tr.age as i64, ..*tr }).collect();
    trades.sort_by_key(|tr| tr.t);
    let mut view = merge([0, 1].map(|k| leg(k, delays[k])));
    let venue = merge([0, 1].map(|k| leg(k, 0)));
    // The collector pairs each leg's state with the other's of the pre-roll before (`changed`), which
    // covers the scenario while the feeds here lag less than `STALL_MS` (and its delays differ by
    // at most the rest of the pre-roll, `run`). Around a stall (`Summary::stalls`) it may have
    // missed what the scenario trades: those spans, widened by the pre-roll, are left out (an
    // unknown view, as in a gap, then the books in force again; no prints).
    let mut stalls: Vec<(i64, i64)> = s.summaries.iter().filter_map(|w| w["stalls"].as_array()).flatten()
        .filter_map(|r| Some((r[0].as_i64()? - PREROLL_MS, r[1].as_i64()? + PREROLL_MS))).collect();
    stalls.sort_by_key(|r| r.0);
    let mut spans: Vec<(i64, i64)> = Vec::new();
    for r in stalls {
        match spans.last_mut() {
            Some(last) if r.0 <= last.1 => last.1 = last.1.max(r.1),
            _ => spans.push(r),
        }
    }
    let uncovered = spans.iter().map(|r| r.1 - r.0).sum();
    let out = |t: i64| spans.partition_point(|r| r.0 <= t).checked_sub(1).is_some_and(|i| t < spans[i].1);
    let unknown = State { t: 0, a: Bbo::default(), l: Bbo::default(), age: [0, 0] };
    let edges: Vec<State> = spans.iter().flat_map(|r| [Some(State { t: r.0, ..unknown }), state_at(&view, r.1).map(|st| State { t: r.1, ..*st })]).flatten().collect();
    for st in view.iter_mut().filter(|st| out(st.t)) {
        (st.a, st.l) = (unknown.a, unknown.l);
    }
    view.extend(edges);
    view.sort_by_key(|st| st.t);
    trades.retain(|tr| !out(tr.t));
    (view, venue, trades, uncovered)
}

/// Everything loaded: the pairs (as last listed), each one's series, and each file's recording.
#[derive(Default)]
struct Data {
    pairs: BTreeMap<String, Pair>,
    series: HashMap<String, Series>,
    recordings: Vec<(String, Recording)>,
    /// The scored span [from, to) in ms: `--since` 00:00 to the day after `--until`, UTC. A day's
    /// file closes a few seconds past midnight, and a pre-roll can reach before it.
    scored: Option<(i64, i64)>,
    /// How long before it the taker's gate samples count.
    history_ms: i64,
    /// (group, groups): only the pairs of one `--pair-groups` pass; None for all.
    group: Option<(u64, u64)>,
    /// `--pairs` and `--taker-only`.
    prefix: String,
    taker_only: bool,
}

/// A pair's group of `n` (FNV-1a: the same in every pass and on every platform).
fn group_of(pair: &str, n: u64) -> u64 {
    pair.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100_0000_01b3)) % n
}

impl Data {
    fn mine(&self, pair: &str) -> bool {
        pair.starts_with(&self.prefix) && self.group.is_none_or(|(g, n)| group_of(pair, n) == g)
    }

    fn series(&mut self, pair: &str) -> &mut Series {
        if !self.series.contains_key(pair) {
            self.series.insert(pair.to_string(), Series::default());
        }
        self.series.get_mut(pair).unwrap()
    }

    /// Adds one line of `file`.
    fn add(&mut self, file: &str, line: &str) -> Result<()> {
        // Most lines are another pair's: they are left before the split and the numbers.
        let (kind, rest) = line.split_once('\t').unwrap_or((line, ""));
        let mut pair = "";
        if matches!(kind, "B" | "T" | "R") {
            if kind == "T" && self.taker_only {
                return Ok(());
            }
            let mut head = rest.splitn(3, '\t');
            let t = head.next().unwrap_or("");
            pair = head.next().with_context(|| format!("{file}: a {kind} line without its pair"))?;
            if !self.mine(pair) || !self.reads(t.parse()?) {
                return Ok(());
            }
        }
        // On the stack: 13 slots tell a longest line (12 fields) from a longer one.
        let mut f = [""; 13];
        let fields = f.iter_mut().zip(line.split('\t')).map(|(slot, field)| *slot = field).count();
        match kind {
            "P" => {
                let params: Value = serde_json::from_str(f[1])?;
                let rec = serde_json::from_value(params["recording"].clone()).with_context(|| format!("{file}: not written by this screener version"))?;
                self.recordings.push((file.to_string(), rec));
            }
            "U" => {
                for p in serde_json::from_str::<Vec<Pair>>(f[1])? {
                    self.pairs.insert(p.name.clone(), p);
                }
            }
            "B" => {
                ensure!(fields == 12, "{file}: a B line of {fields} fields, not 12");
                let flags: u8 = f[7].parse()?;
                // A side holding the recorded depth (`depth_flags`) gets an infinite size, the
                // others none: `px * size >= depth_usd` answers as it did on the live book.
                let size = |bit: u8| if flags >> bit & 1 == 1 { f64::INFINITY } else { 0.0 };
                let book = |i: usize| -> Result<Bbo> {
                    let mut b = Bbo { bid: f[3 + 2 * i].parse()?, bid_size: size(2 * i as u8), ask: f[4 + 2 * i].parse()?, ask_size: size(2 * i as u8 + 1), ..Bbo::default() };
                    b.set_depth(f[10 + i])?;
                    Ok(b)
                };
                let state = State { t: f[1].parse()?, a: book(0)?, l: book(1)?, age: [f[8].parse()?, f[9].parse()?] };
                self.series(pair).states.push(state);
            }
            "T" => {
                ensure!(fields == 8, "{file}: a T line of {fields} fields, not 8");
                let trade = Trade { t: f[1].parse()?, venue: leg(file, f[3])?, price: f[4].parse()?, size: f[5].parse()?, buy: f[6] == "B", age: f[7].parse()? };
                self.series(pair).trades.push(trade);
            }
            "R" => {
                ensure!(fields == 5, "{file}: an R line of {fields} fields, not 5");
                self.series(pair).marks.push((f[1].parse()?, leg(file, f[3])?, f[4].parse()?));
            }
            "S" => {
                let s: Value = serde_json::from_str(f[1])?;
                let pair = s["p"].as_str().context("summary without pair")?.to_string();
                if self.mine(&pair) && self.scores(s["t"].as_i64().context("a summary without its time")?) {
                    self.series(&pair).summaries.push(s);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn scores(&self, t: i64) -> bool {
        self.scored.is_none_or(|(from, to)| from <= t && t < to)
    }

    /// Whether a state or print at `t` counts: the scored days, and the gate's history before.
    fn reads(&self, t: i64) -> bool {
        self.scored.is_none_or(|(from, to)| from.saturating_sub(self.history_ms) <= t && t < to)
    }

    /// Adds a later file's data.
    fn append(&mut self, later: Data) {
        self.pairs.extend(later.pairs);
        self.recordings.extend(later.recordings);
        for (pair, mut s) in later.series {
            let all = self.series(&pair);
            all.states.append(&mut s.states);
            all.trades.append(&mut s.trades);
            all.marks.append(&mut s.marks);
            all.summaries.append(&mut s.summaries);
        }
    }

    /// Puts each series in time order (a pre-roll can be written after later states).
    fn sorted(mut self) -> Data {
        for s in self.series.values_mut() {
            s.states.sort_by_key(|s| s.t);
            s.trades.sort_by_key(|t| t.t);
            s.marks.sort_by_key(|m| m.0);
        }
        self
    }
}

fn leg(file: &str, code: &str) -> Result<Leg> {
    Ok(match code { "A" | "0" => Leg::Left, "L" | "1" => Leg::Right, _ => bail!("{file}: invalid leg {code}") })
}

/// `f` of each item, on every CPU this process may use (a container's limit counts), in the items'
/// order.
fn parallel<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> Result<R> + Sync) -> Result<Vec<R>> {
    let next = AtomicUsize::new(0);
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get()).min(items.len());
    let mut done: Vec<(usize, Result<R>)> = std::thread::scope(|scope| {
        let work = || std::iter::from_fn(|| { let i = next.fetch_add(1, Ordering::Relaxed); items.get(i).map(|item| (i, f(item))) }).collect::<Vec<_>>();
        let workers: Vec<_> = (0..threads).map(|_| scope.spawn(work)).collect();
        workers.into_iter().flat_map(|w| w.join().expect("a worker panicked")).collect()
    });
    done.sort_by_key(|d| d.0);
    done.into_iter().map(|d| d.1).collect()
}

/// The format this version writes and reads. Before it (to 2026-12-27) only the touch was recorded,
/// not what an order pays behind it: git 0b3cbda scores those files.
pub const VERSION: u64 = 5;

fn version(header: &str) -> u64 {
    header.strip_prefix("P\t").and_then(|p| serde_json::from_str::<Value>(p).ok()).and_then(|p| p["version"].as_u64()).unwrap_or(1)
}

/// The data of the days `--since..=--until`, plus the states of the gate's window before `since`;
/// with a `group`, only its pairs' series.
/// What a pass should hold: the container has 8 GB, and passes are uneven.
const PASS_BYTES: u64 = 3_000_000_000;
/// A file's states in memory, times its size (HYPE, 32 days: 9.2 GB for 0.43).
const EXPANSION: u64 = 21;

/// The files of the days scored and of the gate's window before them, in this version's format.
fn files(cfg: &Report, args: &Args) -> Result<Vec<PathBuf>> {
    let history_days = ((cfg.taker.gate_window_hours * 3.6e6) as u64).div_ceil(86_400_000);
    let first = args.since.as_deref().map(|s| -> Result<String> { Ok((NaiveDate::parse_from_str(s, "%Y-%m-%d")? - Days::new(history_days)).to_string()) }).transpose()?;
    let all = crate::store::files(&args.data, first.as_deref(), args.until.as_deref())?;
    let n = all.len();
    let mut ours = Vec::new();
    for file in all {
        if crate::store::read(&file)?.next().is_some_and(|header| version(&header) == VERSION) { ours.push(file); }
    }
    if ours.len() < n {
        eprintln!("{} files in another format, not scored (git 0b3cbda scores the older one)", n - ours.len());
    }
    Ok(ours)
}

fn load(cfg: &Report, args: &Args, files: &[PathBuf], group: Option<(u64, u64)>) -> Result<Data> {
    let history_ms = (cfg.taker.gate_window_hours * 3.6e6) as i64;
    let (since, until) = (args.since.as_deref(), args.until.as_deref());
    let midnight = |day: &str| -> Result<i64> { Ok(NaiveDate::parse_from_str(day, "%Y-%m-%d")?.and_time(chrono::NaiveTime::MIN).and_utc().timestamp_millis()) };
    let from = since.map(midnight).transpose()?.unwrap_or(i64::MIN);
    let to = until.map(|u| midnight(u).map(|t| t + 86_400_000)).transpose()?.unwrap_or(i64::MAX);
    let empty = || Data { scored: Some((from, to)), history_ms, group, prefix: args.pairs.clone(), taker_only: args.taker_only, ..Data::default() };
    let days = parallel(files, |file| {
        let mut data = empty();
        let name = file.file_name().unwrap_or_default().to_string_lossy().to_string();
        crate::store::each(file, |line| data.add(&name, line))?;
        Ok(data)
    })?;
    let mut data = empty();
    days.into_iter().for_each(|day| data.append(day));
    Ok(data.sorted())
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct TakerResult {
    pub trades: usize,
    /// Trades whose fill met an unknown book (a connection gap) or an unrecorded one: left out.
    pub unresolved: usize,
    /// Trades with an order that slipped past its limit and went again.
    pub retried: usize,
    /// Gate samples taken, the window before `--since` included.
    pub samples: u64,
    /// Too few samples for the gate ever to open.
    pub warmup: bool,
    /// The mean order: under the clip where the books or the cap leave less.
    pub order_usd: f64,
    /// Gross, weighted by the orders' USD.
    pub expected_bps: f64,
    pub realized_bps: f64,
    pub pnl_usd: f64,
    pub inventory_clips: f64,
    /// Buying the left leg (selling the right), then the reverse: trades, their cash (after fees,
    /// before the inventory closes), their realized gross bps summed, and the gaps that cleared the
    /// gate but ended before `confirm_ms` confirmed them.
    pub by_direction: [(usize, f64, f64, usize); 2],
    #[serde(skip)]
    pub by_day: BTreeMap<i64, f64>,
    /// With `--taker-only`, each trade: time (ms), left base bought (sold if negative), mid, its
    /// cash after fees, its expected gross bps.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub log: Vec<(i64, f64, f64, f64, f64)>,
}

pub struct TakerSim<'a> {
    pub rules: &'a crate::config::Taker,
    pub required_bps: f64,
    pub clip_usd: f64,
    /// The bot prices an order over this many times its size.
    pub depth_multiple: f64,
    /// Results count from then: before, the bot trades to have its inventory and its gate's samples.
    pub from: i64,
    /// Right mid over left mid then, bps: what the inventory it came with was worth.
    pub open_basis_bps: Option<f64>,
    pub fee_a: f64,
    pub fee_l: f64,
    pub lag_a: i64,
    pub lag_l: i64,
    pub retry: i64,
    /// Where the leftover inventory is closed: right mid vs left mid, bps.
    pub close_basis_bps: Option<f64>,
    /// `states` and `fills` were rebuilt from the stamps (`timeline`).
    pub rebuilt: bool,
    /// `R` marks, on the clock of `states`: an unrecorded change there ends a held gap.
    pub marks: &'a [(i64, Leg, i32)],
}

/// The bot looks again this often while nothing changes (FULL_EVAL_FLOOR).
const SCAN_MS: i64 = 250;

/// The bot's entry gate: a percentile (nearest rank) of the samples of a rolling window, to 0.05 bps.
#[derive(Default)]
struct Gate {
    samples: VecDeque<(i64, usize)>,
    count: Vec<u32>,
    /// The percentile's bin, and the samples in the bins below it.
    at: usize,
    below: usize,
}

impl Gate {
    const BIN_BPS: f64 = 0.05;

    fn push(&mut self, t: i64, bps: f64) {
        let bin = (bps / Self::BIN_BPS) as usize;
        self.count.resize(self.count.len().max(bin + 1), 0);
        self.count[bin] += 1;
        self.below += (bin < self.at) as usize;
        self.samples.push_back((t, bin));
    }

    /// The percentile over the samples from `since` on; None under `min_samples`.
    fn level(&mut self, since: i64, percentile: f64, min_samples: usize) -> Option<f64> {
        while let Some(&(_, bin)) = self.samples.front().filter(|s| s.0 < since) {
            self.samples.pop_front();
            self.count[bin] -= 1;
            self.below -= (bin < self.at) as usize;
        }
        let n = self.samples.len();
        if n == 0 || n < min_samples {
            return None;
        }
        let rank = ((percentile / 100.0 * n as f64).ceil() as usize).clamp(1, n);
        while self.below >= rank {
            self.at -= 1;
            self.below -= self.count[self.at] as usize;
        }
        while self.below + (self.count[self.at] as usize) < rank {
            self.below += self.count[self.at] as usize;
            self.at += 1;
        }
        Some(self.at as f64 * Self::BIN_BPS)
    }
}

/// The bot's gated taker deciding on `states` (its view) and filling on the venues' books: the same
/// states by their stamps, or `fills` when they were rebuilt.
pub fn simulate_taker(states: &[State], fills: &[State], sim: &TakerSim) -> TakerResult {
    let rules = sim.rules;
    let window = (rules.gate_window_hours * 3.6e6) as i64;
    let mut r = TakerResult::default();
    let mut gate = Gate::default();
    let (mut last_trade, mut last_sample) = (i64::MIN / 2, i64::MIN / 2);
    // Left base position (long: bought left, sold right) and cash.
    let (mut position, mut cash, mut volume, mut expected, mut realized) = (0.0f64, 0.0f64, 0.0, 0.0, 0.0);
    // The first state from `from` on: its time, the left base held then and the left mid.
    let mut opening = None::<(i64, f64, f64)>;
    // The better way by expected net: (buy left?, its edge in bps, the order in USD).
    let opportunity = |s: &State, position: f64| {
        let mut best = None::<(bool, f64, f64)>;
        for buy_left in [true, false] {
            let room = rules.max_position_usd - if buy_left { position } else { -position } * s.a.mid();
            let order = sim.clip_usd.min(room).min(s.a.held(buy_left).min(s.l.held(!buy_left)) / sim.depth_multiple);
            if order < rules.min_order_usd { continue; }
            let Some(edge) = edge(&s.a, &s.l, buy_left, order * sim.depth_multiple).filter(|&e| e >= sim.required_bps) else { continue };
            let net = |edge: f64, order: f64| (edge - (sim.fee_a + sim.fee_l) * 1e4) * order;
            if best.is_none_or(|b| net(edge, order) > net(b.1, b.2)) {
                best = Some((buy_left, edge, order));
            }
        }
        best
    };
    // As the bot's `confirm_ms`: a gap is first seen at its books' latest venue stamp and trades once
    // a right-leg (hedge venue) book stamped `confirm_ms` later still shows it. (way, since, waited?)
    let (mut held, mut mark, mut last) = (None::<(bool, i64, bool)>, 0, i64::MIN);
    for (i, s) in states.iter().enumerate() {
        let next = mark + sim.marks[mark..].partition_point(|m| m.0 < s.t);
        if sim.marks[mark..next].iter().any(|m| m.0 > last) {
            // An unrecorded change since: the gap had ended.
            if let Some((way, _, true)) = held.take() { r.by_direction[!way as usize].3 += 1; }
        }
        (mark, last) = (next, s.t);
        if opening.is_none() && s.t >= sim.from && s.a.known() { opening = Some((s.t, position, s.a.mid())); }
        let until = states.get(i + 1).map_or(s.t + 1, |n| n.t.max(s.t + 1));
        let stamp = s.age.map(|age| s.t - age as i64);
        for t in (s.t..until).step_by(SCAN_MS as usize) {
            let fresh = stamp.iter().all(|at| t - at <= rules.max_book_age_ms);
            let gap = if fresh && t - last_trade >= rules.cooldown_ms { opportunity(s, position) } else { None };
            held = match (held, gap) {
                (Some(h), Some((buy_left, ..))) if h.0 == buy_left => Some(h),
                (old, gap) => {
                    if let Some((way, _, true)) = old { r.by_direction[!way as usize].3 += 1; }
                    gap.map(|(buy_left, ..)| (buy_left, stamp[0].max(stamp[1]), false))
                }
            };
            let Some((buy_left, edge, order)) = gap else {
                // Nothing before the next change, but the end of the cooldown.
                if fresh && t - last_trade < rules.cooldown_ms { continue; }
                break;
            };
            let level = gate.level(t - window, rules.gate_percentile, rules.gate_min_samples);
            let mut trade = level.is_some_and(|g| edge >= g.max(sim.required_bps + rules.gate_extra_bps));
            if let Some((_, since, waited)) = held.as_mut().filter(|_| trade) {
                *waited = rules.confirm_ms > 0 && stamp[1] - *since < rules.confirm_ms;
                trade = !*waited;
            }
            trade = trade && (rules.max_prior_move_bps <= 0.0 || prior_move_bps(states, i, t, buy_left) <= rules.max_prior_move_bps);
            if trade || t - last_sample >= rules.sample_interval_ms {
                gate.push(t, edge);
                (last_sample, r.samples) = (t, r.samples + 1);
            }
            if !trade { continue; }
            (last_trade, held) = (t, None);
            // A rebuilt timeline already stands on the venues' clocks, with its own `fills`.
            let at = |leg: Leg, lag: i64| if sim.rebuilt {
                state_at(fills, t + lag).map(|f| if leg == Leg::Left { f.a } else { f.l }).filter(Bbo::known)
            } else {
                venue_book(states, i, leg, t + lag)
            };
            // Each order is limited to `max_slippage_bps` past the price decided on; past it, it finds
            // nothing and goes again `retry` later, at the price then.
            let price = |leg: Leg, lag: i64, buy: bool| {
                let decided = if leg == Leg::Left { s.a } else { s.l }.price(buy, order * sim.depth_multiple)?;
                let slipped = |p: f64| (p / decided - 1.0) * if buy { 1e4 } else { -1e4 } > rules.max_slippage_bps;
                let first = at(leg, lag)?.price(buy, order);
                if first.is_none_or(slipped) { at(leg, lag + sim.retry)?.price(buy, order).map(|p| (p, true)) } else { first.map(|p| (p, false)) }
            };
            let (Some((pa, late_a)), Some((pl, late_l))) = (price(Leg::Left, sim.lag_a, buy_left), price(Leg::Right, sim.lag_l, !buy_left)) else {
                r.unresolved += (t >= sim.from) as usize;
                continue;
            };
            let mid = s.a.mid();
            let qty = order / mid;
            let signed = if buy_left { qty } else { -qty };
            let gross = if buy_left { pl - pa } else { pa - pl };
            let net = qty * gross - qty * pa * sim.fee_a - qty * pl * sim.fee_l;
            position += signed;
            if t < sim.from { continue; }
            cash += net;
            r.retried += (late_a || late_l) as usize;
            volume += order;
            expected += edge * order;
            realized += gross / mid * 1e4 * order;
            r.trades += 1;
            let d = &mut r.by_direction[!buy_left as usize];
            (d.0, d.1, d.2) = (d.0 + 1, d.1 + net, d.2 + gross / mid * 1e4);
            *r.by_day.entry(day(t)).or_default() += net;
            r.log.push((t, signed, mid, net, edge));
        }
    }
    r.warmup = r.samples < rules.gate_min_samples as u64;
    if let Some((way, _, true)) = held {
        r.by_direction[!way as usize].3 += 1;
    }
    if r.trades > 0 {
        (r.order_usd, r.expected_bps, r.realized_bps) = (volume / r.trades as f64, expected / volume, realized / volume);
    }
    let (clips, cost) = close(position, states, sim.close_basis_bps, sim.clip_usd, &mut r.by_day);
    let (at, held, mid) = opening.unwrap_or_default();
    let opened = held * mid * sim.open_basis_bps.unwrap_or(0.0) / 1e4;
    if opened != 0.0 { *r.by_day.entry(day(at)).or_default() += opened; }
    (r.inventory_clips, r.pnl_usd) = (clips, cash - cost + opened);
    r
}

/// A hedged inventory of `position` left base (long: bought left, sold right), in clips, and
/// the cost of closing it: its left leg at the left mid, its right leg at the right mid,
/// `basis_bps` apart, free of fees, booked on the last day both books were known.
fn close(position: f64, states: &[State], basis_bps: Option<f64>, clip_usd: f64, by_day: &mut BTreeMap<i64, f64>) -> (f64, f64) {
    let mid = states.iter().rev().find(|s| s.a.known()).map_or(0.0, |s| s.a.mid());
    let cost = position * mid * basis_bps.unwrap_or(0.0) / 1e4;
    if let Some(last) = states.iter().rev().find(|s| s.a.known() && s.l.known()).filter(|_| cost != 0.0) {
        *by_day.entry(day(last.t)).or_default() -= cost;
    }
    (position * mid / clip_usd, cost)
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct XemmResult {
    pub required_bps: f64,
    pub fills: usize,
    /// Fills whose quote met an unrecorded book, or whose hedge an unknown one (a connection gap)
    /// or an unrecorded one: left out.
    pub unresolved: usize,
    /// Mean hedge (or flatten) price minus quote price, bps of the reference (before fees).
    pub edge_bps: f64,
    pub pnl_usd: f64,
    pub inventory_clips: f64,
    /// The largest inventory held, in clips: at the cap, the side that grows it was full.
    pub peak_inventory_clips: f64,
    #[serde(skip)]
    pub by_day: BTreeMap<i64, f64>,
}

pub struct XemmSim {
    pub maker: Leg,
    pub required_bps: f64,
    /// The bot's distance gate (min, max bps behind the maker touch); None to quote anywhere.
    pub distance: Option<(f64, f64)>,
    pub fee_maker: f64,
    pub fee_hedge: f64,
    /// The maker venue's taker fee, paid to flatten a fill too small to hedge.
    pub fee_flatten: f64,
    pub clip_usd: f64,
    pub depth_usd: f64,
    /// The hedge venue's minimum order: a smaller fill is held `pending_age`, then corrected.
    pub min_hedge_usd: f64,
    pub pending_age: i64,
    pub quote_age: i64,
    /// A maker-venue print arrives this much after the book change it made: its time is moved back.
    pub print_delay: i64,
    pub notice: i64,
    pub hedge_lag: i64,
    pub cooldown: i64,
    /// The inventory cap, either way: a side that would grow past it is full.
    pub max_position_usd: f64,
    /// As in `TakerSim`.
    pub close_basis_bps: Option<f64>,
}

/// As `simulate_taker`: quotes priced from `states`, hedges filled on `fills`.
pub fn simulate_xemm(states: &[State], fills: &[State], trades: &[Trade], sim: &XemmSim) -> XemmResult {
    let mut r = XemmResult { required_bps: sim.required_bps, ..Default::default() };
    let (mut last_fill, mut edge_sum, mut position) = (i64::MIN / 2, 0.0, 0.0f64);
    let books = |s: &State| match sim.maker {
        Leg::Left => (s.a, s.l),
        Leg::Right => (s.l, s.a),
    };
    let trades: Vec<&Trade> = trades.iter().filter(|t| t.venue == sim.maker).collect();
    for (i, trade) in trades.iter().enumerate() {
        let t = trade.t - sim.print_delay;
        // A buyer lifts our ask: we sell on the maker venue and buy the hedge. Our left leg:
        let signed = if trade.buy == (sim.maker == Leg::Left) { -1.0 } else { 1.0 };
        // As the bot: a fill pauses the market ([maker.live] cooldown_scope).
        if t - last_fill < sim.cooldown {
            continue;
        }
        let Some(quoted) = state_at(states, t - sim.quote_age) else { continue };
        let (maker, hedge) = books(quoted);
        if maker.bid.is_nan() || hedge.bid.is_nan() {
            r.unresolved += 1;
            continue;
        }
        if !(maker.known() && hedge.known()) {
            continue;
        }
        let reference = (quoted.a.mid() + quoted.l.mid()) / 2.0;
        // The growing side has what is left under the cap, the other unwinds to the opposite cap;
        // under the hedge's minimum a side is full (`quote_engine.rs`'s cap reject).
        let headroom = sim.max_position_usd / reference - signed * position;
        if headroom * reference < sim.min_hedge_usd {
            continue;
        }
        let required = sim.required_bps / 1e4 * reference;
        // The bot's price, joining the touch at best (post-only).
        let price = if trade.buy {
            ((hedge.ask * (1.0 + sim.fee_hedge) + required) / (1.0 - sim.fee_maker)).max(maker.ask)
        } else {
            ((hedge.bid * (1.0 - sim.fee_hedge) - required) / (1.0 + sim.fee_maker)).min(maker.bid)
        };
        let hedge_depth = if trade.buy { hedge.ask * hedge.ask_size } else { hedge.bid * hedge.bid_size };
        if hedge_depth < sim.depth_usd {
            continue;
        }
        if let Some((min_bps, max_bps)) = sim.distance {
            // The bot measures from where the maker side's depth reaches the bot's: unknown behind a thin top.
            let (touch, touch_usd) = if trade.buy { (maker.ask, maker.ask * maker.ask_size) } else { (maker.bid, maker.bid * maker.bid_size) };
            let distance = (price - touch).abs() / reference * 1e4;
            if touch_usd < sim.depth_usd || distance < min_bps || distance > max_bps {
                continue;
            }
        }
        // A taker sweeping levels prints once per level, in one ms: we fill from all that pass our price.
        let through: f64 = trades[i..].iter().take_while(|u| u.t == trade.t)
            .filter(|u| u.buy == trade.buy && if u.buy { u.price > price } else { u.price < price }).map(|u| u.size).sum();
        if through == 0.0 {
            continue;
        }
        let qty = through.min(sim.clip_usd / reference).min(headroom);
        // Below the hedge venue's minimum the bot holds the fill ([maker.live.partials]); `pending_age`
        // later it freezes and corrects it by a taker order on the leg the fill grew: the maker's if
        // it grew the inventory (or from flat), the hedge's if it reduced it. Priced at the hedge's
        // time: the recording ends 2 s after a print.
        let small = qty * reference < sim.min_hedge_usd;
        let flatten = small && position * signed >= 0.0;
        let exit = |s: &State| if flatten { books(s).0 } else { books(s).1 };
        let Some(hedged) = state_at(fills, t + sim.notice + sim.hedge_lag).map(exit).filter(Bbo::known) else {
            r.unresolved += 1;
            continue;
        };
        let hedge_price = if trade.buy { hedged.ask } else { hedged.bid };
        let fee_exit = if flatten { sim.fee_flatten } else { sim.fee_hedge };
        let gross = if trade.buy { price - hedge_price } else { hedge_price - price };
        let net = qty * gross - qty * price * sim.fee_maker - qty * hedge_price * fee_exit;
        r.fills += 1;
        r.pnl_usd += net;
        edge_sum += gross / reference * 1e4;
        *r.by_day.entry(day(t)).or_default() += net;
        // Frozen until the correction, then the cooldown stands in for the reconciliation that unfreezes it.
        last_fill = if small { t + sim.pending_age } else { t };
        if !flatten {
            position += signed * qty;
            r.peak_inventory_clips = r.peak_inventory_clips.max(position.abs() * reference / sim.clip_usd);
        }
    }
    if r.fills > 0 {
        r.edge_bps = edge_sum / r.fills as f64;
    }
    let (clips, cost) = close(position, states, sim.close_basis_bps, sim.clip_usd, &mut r.by_day);
    (r.inventory_clips, r.pnl_usd) = (clips, r.pnl_usd - cost);
    r
}

#[derive(Debug, Serialize)]
pub struct Score {
    pub pair: String,
    pub left_venue: universe::Venue,
    pub right_venue: universe::Venue,
    pub left_costs: crate::config::Costs,
    pub right_costs: crate::config::Costs,
    pub down_days: f64,
    /// The first and last 5-minute windows recorded, ms.
    pub span_ms: (i64, i64),
    /// Days both venues were followed, less a scenario's left-out stall time: the $/day denominator.
    pub days: f64,
    pub left_usd_day: f64,
    pub right_usd_day: f64,
    pub spread_a_bps: Option<f64>,
    pub spread_l_bps: Option<f64>,
    /// Share of the time either top of book held less than the bot's depth.
    pub thin: Option<f64>,
    pub basis_bps: Option<f64>,
    pub taker_gated: TakerResult,
    /// Left maker, right hedge, with the bot's required edge and distance gate.
    pub xemm_fixed: XemmResult,
    pub xemm_reverse_fixed: XemmResult,
    /// Left maker, right hedge, best required edge of the sweep, no gate.
    pub xemm_best: XemmResult,
    /// Right maker, left hedge, best required edge of the sweep, no gate.
    pub xemm_reverse_best: XemmResult,
    /// The best strategy's PnL per day, and on how many days it was positive.
    pub best_usd_day: f64,
    pub best: &'static str,
    pub best_days_positive: usize,
    pub best_by_day: BTreeMap<i64, f64>,
    /// With a scenario, the days left out around stalls here (`timeline`).
    pub uncovered_days: f64,
}

fn sum(summaries: &[Value], key: &str) -> f64 {
    summaries.iter().filter_map(|s| s[key].as_f64()).sum()
}

/// Mean of `key` weighted by each summary's seconds up.
fn weighted(summaries: &[Value], key: &str) -> Option<f64> {
    let (w, x) = summaries.iter().fold((0.0, 0.0), |(w, x), s| match (s["up"].as_f64(), s[key].as_f64()) {
        (Some(up), Some(v)) => (w + up, x + up * v),
        _ => (w, x),
    });
    (w > 0.0).then(|| x / w)
}

fn score(cfg: &Report, latency: f64, pair: &Pair, series: &Series, from: i64, timing: Timing, taker_only: bool) -> Result<Score> {
    let lighter = cfg.lighter()?;
    let built;
    let (states, fills, trades, uncovered_days) = match timing {
        Timing::Arrival => (&series.states[..], &series.states[..], &series.trades[..], 0.0),
        Timing::Delays(s) => {
            built = timeline(series, [&pair.left, &pair.right].map(|m| s.ms(m.venue).round() as i64));
            (&built.0[..], &built.1[..], &built.2[..], built.3 as f64 / 86_400_000.0)
        }
    };
    let ms = |ms: f64| (ms * latency).round() as i64;
    let left = cfg.costs(&pair.left, lighter);
    let right = cfg.costs(&pair.right, lighter);
    let (fee_a, fee_l) = (left.taker_bps / 1e4, right.taker_bps / 1e4);
    let depth_usd = cfg.depth_usd();
    // A scenario's left-out stall time is an unknown view, as a gap: not time both books were known.
    // 2026-10-10 on this PC: 20% of Hyperliquid routes' time, 1% of Aster-Lighter's.
    let days = (sum(&series.summaries, "up") / 86_400.0 - uncovered_days).max(0.0);
    let per_day = |x: f64| if days > 0.0 { x / days } else { 0.0 };
    let close_basis_bps = series.summaries.iter().rev().find_map(|s| s["basis"].as_f64());
    let open_basis_bps = series.summaries.iter().find_map(|s| s["basis"].as_f64());

    let mut taker = simulate_taker(
        states,
        fills,
        &TakerSim {
            rules: &cfg.taker,
            required_bps: cfg.taker_required_bps(pair, lighter),
            clip_usd: cfg.clip_usd,
            depth_multiple: cfg.depth_multiple,
            from,
            open_basis_bps,
            fee_a,
            fee_l,
            lag_a: ms(left.taker_ms),
            lag_l: ms(right.taker_ms),
            retry: ms(cfg.taker.retry_ms),
            close_basis_bps,
            rebuilt: !matches!(timing, Timing::Arrival),
            marks: &series.marks,
        },
    );
    if !taker_only {
        taker.log.clear();
    }
    let xemm = |maker: Leg, required_bps: f64, distance: Option<(f64, f64)>| {
        if taker_only {
            return XemmResult::default();
        }
        let (own, hedge) = match maker { Leg::Left => (left, right), Leg::Right => (right, left) };
        let sim = XemmSim {
            maker,
            required_bps,
            distance,
            fee_maker: own.maker_bps / 1e4,
            fee_hedge: hedge.taker_bps / 1e4,
            fee_flatten: own.taker_bps / 1e4,
            clip_usd: cfg.clip_usd,
            depth_usd,
            min_hedge_usd: cfg.xemm.min_hedge_usd,
            pending_age: cfg.xemm.pending_age_ms,
            quote_age: ms(own.quote_age_ms),
            // On venue time a print is at its own stamp.
            print_delay: if matches!(timing, Timing::Delays(_)) { 0 } else { own.print_delay_ms.round() as i64 },
            notice: ms(own.notice_ms),
            hedge_lag: ms(hedge.taker_ms),
            cooldown: cfg.xemm.cooldown_ms,
            max_position_usd: cfg.xemm.max_position_usd,
            close_basis_bps,
        };
        simulate_xemm(states, fills, trades, &sim)
    };
    let best_of = |maker: Leg| {
        cfg.xemm.sweep_bps.iter().map(|&req| xemm(maker, req, None)).max_by(|x, y| x.pnl_usd.total_cmp(&y.pnl_usd)).unwrap_or_default()
    };
    let x = &cfg.xemm;
    let window = |s: Option<&Value>| s.and_then(|s| s["t"].as_i64()).unwrap_or(0);
    let mut s = Score {
        pair: pair.name.clone(),
        left_venue: pair.left.venue, right_venue: pair.right.venue,
        left_costs: left, right_costs: right,
        down_days: sum(&series.summaries, "down") / 86_400.0,
        span_ms: (window(series.summaries.first()), window(series.summaries.last())),
        days,
        left_usd_day: per_day(sum(&series.summaries, "a_usd")),
        right_usd_day: per_day(sum(&series.summaries, "l_usd")),
        spread_a_bps: weighted(&series.summaries, "spread_a"),
        spread_l_bps: weighted(&series.summaries, "spread_l"),
        thin: weighted(&series.summaries, "thin"),
        basis_bps: weighted(&series.summaries, "basis"),
        taker_gated: taker,
        xemm_fixed: xemm(Leg::Left, x.required_bps, Some((x.min_touch_distance_bps, x.max_quote_distance_bps))),
        xemm_reverse_fixed: xemm(Leg::Right, x.required_bps, Some((x.min_touch_distance_bps, x.max_quote_distance_bps))),
        xemm_best: best_of(Leg::Left),
        xemm_reverse_best: best_of(Leg::Right),
        best_usd_day: 0.0,
        best: "",
        best_days_positive: 0,
        best_by_day: BTreeMap::new(),
        uncovered_days,
    };
    let candidates = [
        ("taker", s.taker_gated.pnl_usd, &s.taker_gated.by_day),
        ("xemm_fixed", s.xemm_fixed.pnl_usd, &s.xemm_fixed.by_day),
        ("xemm_reverse_fixed", s.xemm_reverse_fixed.pnl_usd, &s.xemm_reverse_fixed.by_day),
    ];
    let (best, pnl, by_day) = candidates.into_iter().take(if taker_only { 1 } else { 3 }).max_by(|a, b| a.1.total_cmp(&b.1)).unwrap();
    let by_day = by_day.clone();
    (s.best, s.best_usd_day, s.best_days_positive) = (best, per_day(pnl), by_day.values().filter(|&&v| v > 0.0).count());
    s.best_by_day = by_day;
    Ok(s)
}

/// Spearman rank correlation of `x` and `y` (average ranks for ties).
fn spearman(x: &[f64], y: &[f64]) -> Option<f64> {
    fn ranks(v: &[f64]) -> Vec<f64> {
        let mut order: Vec<usize> = (0..v.len()).collect();
        order.sort_by(|&i, &j| v[i].total_cmp(&v[j]));
        let mut r = vec![0.0; v.len()];
        let mut i = 0;
        while i < order.len() {
            let mut j = i;
            while j + 1 < order.len() && v[order[j + 1]] == v[order[i]] {
                j += 1;
            }
            for k in i..=j {
                r[order[k]] = (i + j) as f64 / 2.0;
            }
            i = j + 1;
        }
        r
    }
    let (rx, ry) = (ranks(x), ranks(y));
    let n = x.len() as f64;
    let mean = (n - 1.0) / 2.0;
    let cov: f64 = rx.iter().zip(&ry).map(|(a, b)| (a - mean) * (b - mean)).sum();
    let var = |r: &[f64]| r.iter().map(|a| (a - mean).powi(2)).sum::<f64>();
    let d = (var(&rx) * var(&ry)).sqrt();
    (x.len() >= 3 && d > 0.0).then(|| cov / d)
}

pub fn run(cfg: &Report, args: &Args) -> Result<()> {
    let mut cfg = cfg.clone();
    if let Some(tier) = &args.lighter {
        cfg.lighter_tier = tier.clone();
    }
    let lighter = cfg.lighter()?;
    cfg.validate()?;
    ensure!(args.latency.is_finite() && args.latency >= 0.0, "latency must be finite and nonnegative");
    let timing = match args.scenario.as_deref() {
        None => Timing::Arrival,
        Some(name) => {
            let s = cfg.scenario.get(name).with_context(|| format!("no [report.scenario.{name}] in screener.toml"))?;
            let d = [s.aster_ms, s.lighter_ms, s.hyperliquid_ms];
            let spread = d.iter().copied().fold(f64::MIN, f64::max) - d.iter().copied().fold(f64::MAX, f64::min);
            ensure!(spread <= (PREROLL_MS - STALL_MS) as f64, "scenario {name}: its delays differ by {spread} ms; the recording covers up to {} ms", PREROLL_MS - STALL_MS);
            Timing::Delays(s)
        }
    };
    // A scenario's view keeps no venue stamps (`timeline`).
    ensure!(cfg.taker.confirm_ms <= 0 || matches!(timing, Timing::Arrival), "confirm_ms counts in the venue stamps of the arrival replay: score it without --scenario");
    let (scores, stability, delays) = rank(&cfg, lighter, args, timing)?;
    let scenario = match timing { Timing::Delays(s) => serde_json::to_value(s)?, _ => Value::String(args.scenario.clone().unwrap_or("arrival".into())) };

    if args.json {
        let out = serde_json::json!({ "lighter_tier": cfg.lighter_tier, "latency": args.latency, "confirm_ms": cfg.taker.confirm_ms, "scenario": scenario, "feed_delays_here": delays, "clip_usd": cfg.clip_usd, "max_position_usd": cfg.taker.max_position_usd, "hyperliquid_assumptions": cfg.hyperliquid, "ranking": "fixed strategies; sweeps exploratory", "funding_included": false, "stablecoin_parity_assumed": true, "day_to_day_rank_correlation": stability, "pairs": scores });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!("Lighter {}, latency x{}, clip ${}, timing {scenario}; $/day while both books known. A=Aster L=Lighter H=Hyperliquid.", cfg.lighter_tier, args.latency, cfg.clip_usd);
    for (venue, d) in &delays {
        println!("Feed delay here, venue stamp to arrival, p50/p99 ms: {venue:?} books {}/{}, prints {}/{} ({} / {} samples).",
            d["books"][0], d["books"][1], d["prints"][0], d["prints"][1], d["books"][2], d["prints"][2]);
    }
    println!("Ranked by fixed strategies. XEMM 0->1 / 1->0 means maker->hedge; sweeps are exploratory, fitted on these data.");
    println!("Hyperliquid assumptions: maker {} / taker {} bps, execution {} / notice {} / quote age {} ms (before latency multiplier).", cfg.hyperliquid.maker_bps, cfg.hyperliquid.taker_bps, cfg.hyperliquid.taker_ms, cfg.hyperliquid.fill_notice_ms, cfg.hyperliquid.quote_age_ms);
    println!("Funding excluded; stablecoin parity assumed. Compare the same UTC dates (--since/--until), after warmup, over >=7 days; routes are alternatives, not additive profits.");
    println!("{:<23} {:>5} {:>5} | {:>6} {:>6} {:>6} {:>7} | {:>6} {:>7} {:>6} {:>7} | {:>4} {:>7} {:>4} {:>7} | {:<19} {:>5} {:>5}",
        "pair", "days", "down%", "tk/d", "order$", "kept", "tk$/d", "xf0/d", "xf0$/d", "xf1/d", "xf1$/d", "req0", "sweep0", "req1", "sweep1", "best fixed", "+days", "unres");
    for s in &scores {
        let t = &s.taker_gated;
        let kept = if t.expected_bps > 0.0 { format!("{:.0}%", 100.0 * t.realized_bps / t.expected_bps) } else { "-".into() };
        let d = |x: f64| x / s.days;
        let unresolved = t.unresolved + s.xemm_fixed.unresolved + s.xemm_reverse_fixed.unresolved;
        println!("{:<23} {:>5.2} {:>5.1} | {:>6.1} {:>6.0} {:>6} {:>7.2} | {:>6.1} {:>7.2} {:>6.1} {:>7.2} | {:>4} {:>7.2} {:>4} {:>7.2} | {:<19} {:>2}/{:<2} {:>5}",
            s.pair, s.days, 100.0 * s.down_days / (s.days + s.down_days + s.uncovered_days), d(t.trades as f64), t.order_usd, kept, d(t.pnl_usd),
            d(s.xemm_fixed.fills as f64), d(s.xemm_fixed.pnl_usd), d(s.xemm_reverse_fixed.fills as f64), d(s.xemm_reverse_fixed.pnl_usd),
            s.xemm_best.required_bps, d(s.xemm_best.pnl_usd), s.xemm_reverse_best.required_bps, d(s.xemm_reverse_best.pnl_usd),
            s.best, s.best_days_positive, s.best_by_day.len(), unresolved);
    }
    match stability {
        Some(rho) => println!("Day-to-day rank correlation of the best $/day: {rho:.2} (1 = the same ranking every day, 0 = noise)."),
        None => println!("Day-to-day rank correlation: needs two days of data."),
    }
    let warmup = scores.iter().filter(|s| s.taker_gated.warmup).count();
    if warmup > 0 {
        println!("{warmup} pairs never gave the taker gate its {} samples.", cfg.taker.gate_min_samples);
    }
    let unresolved: usize = scores.iter().map(|s| s.taker_gated.unresolved + s.xemm_fixed.unresolved + s.xemm_reverse_fixed.unresolved).sum();
    if unresolved > 0 {
        println!("{unresolved} fills met an unknown book (a connection gap) or an unrecorded one (with a scenario, also a quote older than the pre-roll before its print's arrival): their PnL is left out.");
    }
    let unconfirmed: usize = scores.iter().flat_map(|s| s.taker_gated.by_direction).map(|d| d.3).sum();
    if unconfirmed > 0 {
        println!("{unconfirmed} taker gaps cleared the gate but ended before a hedge book stamped {} ms after they were first seen (confirm_ms): not traded.", cfg.taker.confirm_ms);
    }
    let uncovered: f64 = scores.iter().map(|s| s.uncovered_days).sum();
    if uncovered > 0.0 {
        let share = uncovered / scores.iter().map(|s| s.days + s.down_days + s.uncovered_days).sum::<f64>();
        println!("{:.1}% of the pair time was around a feed here over {STALL_MS} ms late (a stall): left out.", 100.0 * share);
    }
    Ok(())
}

/// The scores, best first, the day-to-day rank correlation and the feed delays here, in
/// `--pair-groups` passes.
fn rank(cfg: &Report, lighter: &crate::config::LighterTier, args: &Args, timing: Timing) -> Result<(Vec<Score>, Option<f64>, BTreeMap<universe::Venue, Value>)> {
    let files = files(cfg, args)?;
    let bytes = files.iter().map(|f| Ok(std::fs::metadata(f)?.len())).sum::<Result<u64>>()?;
    // One coin asked for (`--pairs L-H:HYPE`) is one pass.
    let one = args.pairs.split_once(':').is_some_and(|(_, coin)| !coin.is_empty());
    let passes = args.pair_groups.unwrap_or(if one { 1 } else { (bytes * EXPANSION).div_ceil(PASS_BYTES).max(1) });
    ensure!(passes >= 1, "--pair-groups must be at least 1");
    // Across passes only what the ranking needs: per pair, its days and whether both books were
    // known on each (the full summaries of every pass added up: 15 days at 7 passes went over 8 GB).
    let (mut scores, mut up_days, mut ages) = (Vec::new(), BTreeMap::<String, BTreeMap<i64, bool>>::new(), BTreeMap::new());
    for g in 0..passes {
        let data = load(cfg, args, &files, (passes > 1).then_some((g, passes)))?;
        for (file, rec) in data.recordings.iter().filter(|_| g == 0) {
            rec.check(cfg, lighter, args.latency, &data.pairs).with_context(|| format!("{file}: these settings would trade on moments it did not record"))?;
        }
        let empty = Series::default();
        let mine: Vec<&Pair> = data.pairs.values().filter(|p| data.mine(&p.name)).collect();
        scores.extend(parallel(&mine, |p| score(cfg, args.latency, p, data.series.get(&p.name).unwrap_or(&empty), data.scored.map_or(i64::MIN, |s| s.0), timing, args.taker_only || !cfg.xemm.enabled))?);
        feed_ages(&data, &mut ages);
        for (name, s) in data.series {
            let days = up_days.entry(name).or_default();
            for v in &s.summaries {
                if let Some(t) = v["t"].as_i64() {
                    *days.entry(day(t)).or_default() |= v["up"].as_f64().unwrap_or(0.0) > 0.0;
                }
            }
        }
    }
    scores.retain(|s| s.days > 0.0);
    // Equal $/day keep the pairs' name order, whatever the passes.
    scores.sort_by(|a, b| b.best_usd_day.total_cmp(&a.best_usd_day).then_with(|| a.pair.cmp(&b.pair)));

    // Does the ranking hold from one day to the next? Mean Spearman over consecutive days.
    let all_days: std::collections::BTreeSet<i64> = scores.iter().flat_map(|s| up_days[&s.pair].keys().copied()).collect();
    let days: Vec<i64> = all_days.into_iter().collect();
    let correlations: Vec<f64> = days
        .windows(2)
        .filter_map(|w| {
            // Newly collected routes have no result on earlier days, rather than zero PnL.
            let shared: Vec<_> = scores.iter().filter(|s| w.iter().all(|d| up_days[&s.pair].get(d) == Some(&true))).collect();
            let at = |d: i64| shared.iter().map(|s| s.best_by_day.get(&d).copied().unwrap_or(0.0)).collect::<Vec<_>>();
            spearman(&at(w[0]), &at(w[1]))
        })
        .collect();
    let stability = (!correlations.is_empty()).then(|| correlations.iter().sum::<f64>() / correlations.len() as f64);
    Ok((scores, stability, feed_delays(ages)))
}

/// Per venue, how many book changes and prints arrived each feed delay here, in ms.
type Ages = BTreeMap<universe::Venue, [BTreeMap<i32, u64>; 2]>;

/// Adds `data`'s feed delays here, per venue, to `ages` (book changes, prints): counts per ms,
/// so they stay small over any number of days and passes.
fn feed_ages(data: &Data, ages: &mut Ages) {
    for (name, s) in &data.series {
        let Some(pair) = data.pairs.get(name) else { continue };
        for (k, (market, leg)) in [(&pair.left, Leg::Left), (&pair.right, Leg::Right)].into_iter().enumerate() {
            let [books, prints] = ages.entry(market.venue).or_default();
            let mut last = None;
            for st in &s.states {
                let (stamp, book) = (st.t - st.age[k] as i64, if k == 0 { st.a } else { st.l });
                if st.age[k] != 0 && book.known() && last != Some(stamp) {
                    *books.entry(st.age[k]).or_default() += 1;
                }
                last = Some(stamp);
            }
            for t in s.trades.iter().filter(|t| t.venue == leg && t.age != 0) {
                *prints.entry(t.age).or_default() += 1;
            }
        }
    }
}

/// Per venue, the feed delay here of its book changes and of its prints (arrival minus the
/// venue's stamp, v3 lines; 0 means none): [p50, p99, samples] ms, nearest rank below. The
/// difference between a venue's prints and books is what `aster_print_delay_ms` models on
/// arrival time.
fn feed_delays(ages: Ages) -> BTreeMap<universe::Venue, Value> {
    let quantiles = |h: &BTreeMap<i32, u64>| {
        let n: u64 = h.values().sum();
        let at = |q: f64| {
            let (rank, mut seen) = (((n as f64 * q) as u64).min(n.saturating_sub(1)), 0);
            h.iter().find(|(_, count)| { seen += **count; seen > rank }).map(|(age, _)| *age)
        };
        serde_json::json!([at(0.5), at(0.99), n])
    };
    ages.into_iter().filter(|(_, [b, p])| !b.is_empty() || !p.is_empty())
        .map(|(venue, [b, p])| (venue, serde_json::json!({ "books": quantiles(&b), "prints": quantiles(&p) }))).collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::collect::{Collector, Event};
    use crate::universe::{Market, Venue};

    fn args(dir: &Path, pair_groups: u64) -> Args {
        Args { data: dir.into(), since: None, until: None, lighter: None, latency: 1.0, scenario: None, json: true, pair_groups: Some(pair_groups), pairs: String::new(), taker_only: false }
    }

    fn cfg() -> Report {
        let mut cfg = crate::config::Config::load(Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/screener.toml")), &[]).unwrap().report;
        (cfg.xemm.enabled, cfg.taker.confirm_ms) = (true, 0);
        cfg
    }

    fn pair(name: &str, venues: (Venue, Venue)) -> Pair {
        let market = |venue, id| Market { venue, symbol: name.into(), id, subtypes: vec![], volume_usd: 0.0 };
        Pair { name: format!("{}-{}:{name}", venues.0.code(), venues.1.code()), left: market(venues.0, None), right: market(venues.1, Some(1)), scale: 1.0 }
    }

    fn header(pairs: &[Pair]) -> [String; 2] {
        [format!("P\t{}", serde_json::json!({ "version": VERSION, "recording": Recording::new(&cfg(), pairs) })), format!("U\t{}", serde_json::to_string(pairs).unwrap())]
    }

    fn write(dir: &Path, name: &str, lines: &[String]) {
        std::fs::write(dir.join(name), zstd::bulk::compress((lines.join("\n") + "\n").as_bytes(), 3).unwrap()).unwrap();
    }

    fn bbo(bid: f64, ask: f64) -> Bbo {
        Bbo::of([(bid, 101.0)], [(ask, 101.0)])
    }

    fn rules(min_samples: usize) -> crate::config::Taker {
        crate::config::Taker {
            margin_bps: 2.0,
            gate_percentile: 90.0,
            gate_window_hours: 72.0,
            gate_min_samples: min_samples,
            gate_extra_bps: 0.5,
            sample_interval_ms: 1000,
            cooldown_ms: 60_000,
            min_order_usd: 10.5,
            max_position_usd: 200.0,
            max_book_age_ms: 2_000,
            max_slippage_bps: 30.0,
            retry_ms: 800.0,
            confirm_ms: 0,
            max_prior_move_bps: 0.0,
        }
    }

    fn sim(rules: &crate::config::Taker) -> TakerSim<'_> {
        TakerSim { rules, required_bps: 6.0, clip_usd: 100.0, depth_multiple: 10.0, from: 0, open_basis_bps: None, fee_a: 4e-4, fee_l: 0.0, lag_a: 100, lag_l: 300, retry: 800, close_basis_bps: None, rebuilt: false, marks: &[] }
    }

    /// States before 0 ms giving the gate one sample of each edge, bps, then none.
    fn history(edges: impl IntoIterator<Item = f64>) -> Vec<State> {
        let a = bbo(100.0, 100.0);
        let mut states: Vec<State> = edges.into_iter().enumerate().map(|(i, e)| State { t: -200_000 + 1_000 * i as i64, a, l: bbo(100.0 + e / 100.0, 100.2), age: [0, 0] }).collect();
        states.push(State { t: states.last().unwrap().t + 1_000, a, l: a, age: [0, 0] });
        states
    }

    #[test]
    fn a_round_trip_earns_its_two_realized_edges_less_fees() {
        // Aster steady at 100.00/100.02 (mid 100.01).
        let a = bbo(100.0, 100.02);
        // 50 samples at 6.01 bps: the gate is 6.5 bps (required + 0.5).
        let mut states = history([6.01; 50]);
        states.extend([
            // Lighter bid 100.12: buying Aster at 100.02 and selling Lighter earns 10 bps...
            State { t: 0, a, l: bbo(100.12, 100.14), age: [0, 0] },
            // ...but by the Lighter fill (300 ms) the bid is 100.10: 8 bps realized.
            State { t: 200, a, l: bbo(100.10, 100.12), age: [0, 0] },
            // 100 s later Lighter's ask is 99.90: selling Aster at 100.00 earns 10 bps, and holds.
            State { t: 100_000, a, l: bbo(99.88, 99.90), age: [0, 0] },
        ]);
        let rules = rules(50);
        let r = simulate_taker(&states, &states, &sim(&rules));
        assert_eq!(r.trades, 2);
        let qty = 100.0 / 100.01;
        // Cash: (100.10 - 100.02) + (100.00 - 99.90) per unit, less 4 bps on each Aster leg.
        let fees = qty * (100.02 + 100.00) * 4e-4;
        assert!((r.pnl_usd - (qty * (0.08 + 0.10) - fees)).abs() < 1e-9);
        assert!(r.inventory_clips.abs() < 1e-12);
        // One each way: buying Aster first, then selling it.
        assert_eq!(r.by_direction.map(|d| (d.0, d.3)), [(1, 0), (1, 0)]);
        assert!((r.by_direction[0].1 - (qty * 0.08 - qty * 100.02 * 4e-4)).abs() < 1e-9 && (r.by_direction[1].2 - 0.10 / 100.01 * 1e4).abs() < 1e-9);
        assert!((r.expected_bps - (0.10 / 100.01 * 1e4 + 0.10 / 100.01 * 1e4) / 2.0).abs() < 1e-9);
        assert!((r.realized_bps - (0.08 / 100.01 * 1e4 + 0.10 / 100.01 * 1e4) / 2.0).abs() < 1e-9);
        // The 100.10 bid stamped 301 ms or later (arrived then or not) is not yet the venue's at the fill.
        let mut late = states.clone();
        (late[52].t, late[52].age) = (450, [450, 149]);
        assert!((simulate_taker(&late, &late, &sim(&rules)).by_direction[0].2 - 0.10 / 100.01 * 1e4).abs() < 1e-9);
        (late[52].t, late[52].age) = (450, [450, 150]);
        assert!((simulate_taker(&late, &late, &sim(&rules)).by_direction[0].2 - 0.08 / 100.01 * 1e4).abs() < 1e-9);
    }

    #[test]
    fn an_order_is_cut_to_the_room_and_the_depth_and_pays_the_levels_it_takes() {
        let a = bbo(100.0, 100.0);
        let run = |l: Bbo, rules: crate::config::Taker, clip_usd: f64| {
            let mut states = history([6.01; 50]);
            states.push(State { t: 0, a, l, age: [0, 0] });
            simulate_taker(&states, &states, &TakerSim { clip_usd, ..sim(&rules) }).log.first().map(|t| ((t.1 * t.2).round(), (t.4 * 10.0).round() / 10.0, ((t.3 / t.1 / t.2 * 1e4 + 4.0) * 10.0).round() / 10.0))
        };
        // Bids of $300 at 20 bps over Aster, then $3,000 at 10: a $100 order is priced over $1,000,
        // (300 x 20 + 700 x 10) / 1,000 = 13 bps, and pays the first level's 20; a $400 one
        // 300 at 20 and 100 at 10.
        let l = Bbo::of([(100.2, 300.0 / 100.2), (100.1, 3_000.0 / 100.1)], [(100.3, 101.0)]);
        assert_eq!(run(l, rules(50), 100.0), Some((100.0, 13.0, 20.0)));
        let wide = || crate::config::Taker { max_position_usd: 1_000.0, ..rules(50) };
        assert_eq!(run(l, wide(), 400.0).map(|t| t.0), Some(330.0), "a tenth of the $3,300 held");
        assert_eq!(run(l, crate::config::Taker { max_position_usd: 60.0, ..rules(50) }, 100.0).map(|t| t.0), Some(60.0));
        // $104 held: a tenth is under the smallest order. A book stamped 2 s ago: none either.
        assert_eq!(run(Bbo::of([(100.2, 1.04)], [(100.3, 101.0)]), rules(50), 100.0), None);
        assert_eq!(run(l, crate::config::Taker { max_book_age_ms: -1, ..rules(50) }, 100.0), None);
    }

    #[test]
    fn an_order_past_its_limit_goes_again_later_at_the_price_then() {
        let a = bbo(100.0, 100.0);
        let at = |t: i64, bid: f64| State { t, a, l: bbo(bid, bid + 0.1), age: [0, 0] };
        // Decided on a 100.2 bid; at the fill (300 ms) it is 29 or 31 bps lower, at the retry (1.1 s) 40.
        let run = |dropped: f64| {
            let mut states = history([6.01; 50]);
            states.extend([at(0, 100.2), at(200, 100.2 * (1.0 - dropped / 1e4)), at(1_000, 100.2 * (1.0 - 40e-4)), at(1_200, 100.0)]);
            let r = simulate_taker(&states, &states, &sim(&rules(50)));
            (r.trades, r.retried, ((20.0 - r.realized_bps) / 1.002).round())
        };
        assert_eq!((run(29.0), run(31.0)), ((1, 0, 29.0), (1, 1, 40.0)));
    }

    #[test]
    fn the_days_before_only_give_the_inventory_and_its_worth_then() {
        let a = bbo(100.0, 100.0);
        let mut states = history([6.01; 50]);
        // Buys left at 0 (Lighter 10 bps over), sells it back at 100 s (10 bps under).
        states.extend([State { t: 0, a, l: bbo(100.1, 100.2), age: [0, 0] }, State { t: 100_000, a, l: bbo(99.8, 99.9), age: [0, 0] }]);
        let run = |from: i64, open_basis_bps: f64| {
            let rules = rules(50);
            let r = simulate_taker(&states, &states, &TakerSim { from, open_basis_bps: Some(open_basis_bps), close_basis_bps: Some(3.0), fee_a: 0.0, ..sim(&rules) });
            assert!((r.by_day.values().sum::<f64>() - r.pnl_usd).abs() < 1e-9);
            (r.trades, r.inventory_clips.abs() < 1e-9, (r.pnl_usd * 1e6).round() / 1e6)
        };
        // Both trades: 10 bps each on $100. From 50 s: the second's, and the inventory it came with
        // (long left, short right) was worth its basis then, 5 bps, owed back at the close.
        assert_eq!((run(0, 5.0), run(50_000, 5.0)), ((2, true, 0.2), (1, true, 0.15)));
    }

    #[test]
    fn the_gate_reads_the_samples_before_and_trades_only_their_top_decile() {
        // Ten samples: 7.12..=16.12 bps, whose P90 is the 9th, 15.12, to its 0.05 bps bin: 15.1.
        let mut states = history((0..10).map(|i| 7.12 + i as f64));
        let at = |t: i64, edge_bps: f64| State { t, a: bbo(100.0, 100.0), l: bbo(100.0 + edge_bps / 100.0, 100.2), age: [0, 0] };
        // 14.8 waits (a sample), 15.2 trades (another), then the 60 s cooldown holds.
        states.extend([at(1_000, 14.8), at(2_000, 15.2), at(3_000, 16.0)]);
        let r = simulate_taker(&states, &states, &sim(&rules(11)));
        assert_eq!((r.samples, r.trades, r.warmup), (12, 1, false));
        assert!((r.expected_bps - 15.2).abs() < 1e-9);
        // Past the window it has forgotten; too few never open it.
        let short = crate::config::Taker { gate_window_hours: 0.01, ..rules(11) };
        assert_eq!(simulate_taker(&states, &states, &sim(&short)).trades, 0);
        let never = simulate_taker(&states, &states, &sim(&rules(50)));
        assert_eq!((never.trades, never.warmup), (0, true));
        // The rolling percentile is a sort's.
        let (mut gate, mut all, mut x) = (Gate::default(), Vec::new(), 7u64);
        for t in 0..3_000i64 {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            let bin = (x >> 33) % if t < 1_500 { 400 } else { 90 };
            gate.push(t, (bin as f64 + 0.5) * Gate::BIN_BPS);
            all.push(bin);
            let mut window = all[all.len().saturating_sub(500)..].to_vec();
            window.sort();
            let rank = (0.9 * window.len() as f64).ceil() as usize;
            assert_eq!(gate.level(t - 499, 90.0, 1), Some(window[rank - 1] as f64 * Gate::BIN_BPS));
        }
    }

    #[test]
    fn confirm_ms_trades_a_gap_once_a_hedge_book_stamped_that_much_later_still_shows_it() {
        // The gate is 6.5 bps, as above; Lighter's bid 100.12 over Aster's ask 100.02 is 10 bps.
        let (a, gap, none) = (bbo(100.0, 100.02), bbo(100.12, 100.14), bbo(100.0, 100.02));
        // Aster stamped -10 ms throughout; the right (hedge) leg at t minus its age.
        let at = |t: i64, l: Bbo, right_age: i32| State { t, a, l, age: [t as i32 + 10, right_age] };
        // First seen at 0 ms, at the later stamp (-10); hedge books stamped -300, -50, 250 and 450 ms.
        let held = [at(0, gap, 300), at(200, gap, 250), at(500, gap, 250), at(700, gap, 250)];
        let run = |after: &[State], confirm_ms: i64, marks: &[(i64, Leg, i32)]| {
            let rules = crate::config::Taker { confirm_ms, ..rules(50) };
            let states = [history([6.01; 50]), after.to_vec()].concat();
            let r = simulate_taker(&states, &states, &TakerSim { marks, ..sim(&rules) });
            (r.trades, r.by_direction[0].3)
        };
        // At once without the hold; at 700 ms with 460 ms of it (450 - -10), not with 461.
        assert_eq!((run(&held, 0, &[]), run(&held, 460, &[]), run(&held, 461, &[])), ((1, 0), (1, 0), (0, 1)));
        // Gone at 500 ms: one gap unconfirmed, though traded at once without the hold.
        let gone = [held[0], held[1], at(500, none, 250)];
        assert_eq!((run(&gone, 0, &[]), run(&gone, 400, &[])), ((1, 0), (0, 1)));
        // A 200 ms hold trades at 500 ms; after an unrecorded change at 300 ms (the gap ended,
        // unconfirmed), it is first seen again at 500 ms (stamp 250) and holds 200 ms by 700.
        let mark = [(300, Leg::Right, 250)];
        assert_eq!((run(&held, 200, &[]), run(&held, 200, &mark), run(&held, 201, &mark)), ((1, 0), (1, 1), (0, 2)));
        // The jump guard: Lighter's bid came up 12 bps in the 1.5 s before; 1.5 s later it has not.
        let jump = |max_prior_move_bps: f64, after: &[State]| {
            let states = [history([6.01; 50]), vec![at(-100, none, 0)], after.to_vec()].concat();
            simulate_taker(&states, &states, &sim(&crate::config::Taker { max_prior_move_bps, ..rules(50) })).log.first().map(|t| t.0)
        };
        let later = [held[0], at(1_300, gap, 250), at(1_500, gap, 250)];
        assert_eq!((jump(13.0, &later), jump(11.0, &later)), (Some(0), Some(1_500)));
        // Also when nothing changes meanwhile: the bot looks again every 250 ms, from its clock.
        assert_eq!(jump(11.0, &[held[0], at(1_300, gap, 250), at(1_700, none, 250)]), Some(1_550));
    }

    #[test]
    fn an_xemm_fill_needs_a_trade_through_the_quote_and_pays_the_hedge_markout() {
        // Aster maker 100.00/100.02, Lighter hedge 100.00/100.02: reference 100.01.
        let states = [
            State { t: 0, a: bbo(100.0, 100.02), l: bbo(100.0, 100.02), age: [0, 0] },
            // The Lighter bid falls 1 cent before the hedge sells into it, 400 ms after the fill.
            State { t: 1_200, a: bbo(99.8, 100.02), l: bbo(99.99, 100.01), age: [0, 0] },
        ];
        let sim = XemmSim {
            maker: Leg::Left,
            required_bps: 10.0,
            distance: None,
            fee_maker: 0.0,
            fee_hedge: 0.0,
            fee_flatten: 4e-4,
            clip_usd: 100.0,
            depth_usd: 1_000.0,
            min_hedge_usd: 10.0,
            pending_age: 6_000,
            quote_age: 250,
            print_delay: 0,
            notice: 100,
            hedge_lag: 300,
            cooldown: 3_000,
            max_position_usd: 200.0,
            close_basis_bps: None,
        };
        // Our bid: 100.00 - 10 bps x 100.01 = 99.89999. A sale at 99.90 is not through it.
        let at = |t: i64, price: f64| Trade { t, venue: Leg::Left, price, size: 5.0, buy: false, age: 0 };
        let buy = |t: i64, price: f64| Trade { buy: true, ..at(t, price) };
        assert_eq!(simulate_xemm(&states, &states, &[at(1_000, 99.90)], &sim).fills, 0);
        let r = simulate_xemm(&states, &states, &[at(1_000, 99.85), at(2_000, 99.8)], &sim);
        // One fill (the second trade is inside the 3 s cooldown), hedged at 99.99.
        let price = 100.0 - 10e-4 * 100.01;
        let qty = 100.0 / 100.01;
        assert_eq!(r.fills, 1);
        assert!((r.pnl_usd - qty * (99.99 - price)).abs() < 1e-9);
        // The prints of one ms through our bid fill together (99.95 is not through it).
        let sized = |size: f64, price: f64| Trade { size, ..at(1_000, price) };
        let swept = simulate_xemm(&states, &states, &[sized(0.4, 99.85), sized(5.0, 99.95), sized(0.4, 99.8)], &sim);
        assert_eq!(swept.fills, 1);
        assert!((swept.pnl_usd - 0.8 * (99.99 - price)).abs() < 1e-9);
        // A $5 fill is under the $10 hedge minimum: the bot holds it, then flattens it on Aster (bid
        // 99.80, 4 bps taker), frozen for the 6 s wait and the 3 s cooldown after it.
        let small = simulate_xemm(&states, &states, &[sized(0.05, 99.85)], &sim);
        assert_eq!(small.inventory_clips, 0.0);
        assert!((small.pnl_usd - 0.05 * (99.8 - price - 99.8 * 4e-4)).abs() < 1e-9);
        let paused = |t| simulate_xemm(&states, &states, &[sized(0.05, 99.85), at(t, 99.7)], &sim).fills;
        assert_eq!((paused(9_900), paused(10_000)), (1, 2));
        // A print arriving 300 ms after the book change it made (Aster's) is moved back: the hedge
        // sells at 1,100 ms, before the Lighter bid fell.
        let late = simulate_xemm(&states, &states, &[at(1_000, 99.85)], &XemmSim { print_delay: 300, ..sim });
        assert!((late.pnl_usd - qty * (100.0 - price)).abs() < 1e-9);
        // Left open, that inventory (bought on Aster, sold on Lighter) closes at the given basis:
        // Lighter 10 bps over Aster's last mid, 99.91.
        let open = simulate_xemm(&states, &states, &[at(1_000, 99.85)], &XemmSim { close_basis_bps: Some(10.0), ..sim });
        assert!((open.pnl_usd - qty * (99.99 - price - 99.91 * 10e-4)).abs() < 1e-9);
        assert!((open.by_day.values().sum::<f64>() - open.pnl_usd).abs() < 1e-9);
        // The same sale on Lighter, with Lighter as the maker, leaves the opposite inventory.
        let lighter = XemmSim { maker: Leg::Right, ..sim };
        let mirror = simulate_xemm(&states, &states, &[Trade { venue: Leg::Right, ..at(1_000, 99.85) }], &lighter);
        assert!(open.inventory_clips > 0.0 && (mirror.inventory_clips + open.inventory_clips).abs() < 1e-12);
        // Holding it, both sides quote, not in the cooldown: a purchase at 2 s does not fill; a sale
        // at 4.5 s through our bid (Aster's 99.80, priced at 4.25 s) buys a clip more.
        let qty2 = 100.0 / 99.955;
        let r = simulate_xemm(&states, &states, &[at(1_000, 99.85), buy(2_000, 100.2), at(4_500, 99.5)], &sim);
        assert_eq!(r.fills, 2);
        assert!((r.pnl_usd - qty * (99.99 - price) - qty2 * (99.99 - 99.8)).abs() < 1e-9);
        assert!((r.inventory_clips - (qty + qty2) * 99.91 / 100.0).abs() < 1e-9);
        assert!((r.peak_inventory_clips - (qty + qty2) * 99.955 / 100.0).abs() < 1e-9);
        // At a one-clip cap that bid is full ($0.05 left under it); a purchase at 5 s through our ask
        // (100.01 + 10 bps x 99.955) sells a full clip, leaving a sliver short.
        let ask = 100.01 + 10e-4 * 99.955;
        let prints = [at(1_000, 99.85), buy(2_000, 100.2), at(4_500, 99.5), buy(5_000, 100.2)];
        let capped = simulate_xemm(&states, &states, &prints, &XemmSim { max_position_usd: 100.0, ..sim });
        assert_eq!(capped.fills, 2);
        assert!((capped.pnl_usd - qty * (99.99 - price) - qty2 * (ask - 100.01)).abs() < 1e-9);
        assert!((capped.inventory_clips - (qty - qty2) * 99.91 / 100.0).abs() < 1e-9);
        // A $5 sale at 4.5 s grows the inventory under the hedge minimum: held, then flattened on
        // Aster (bid 99.80, 4 bps taker); the inventory stays one clip.
        let grown = simulate_xemm(&states, &states, &[at(1_000, 99.85), Trade { size: 0.05, ..at(4_500, 99.5) }], &sim);
        assert_eq!(grown.fills, 2);
        assert!((grown.pnl_usd - qty * (99.99 - price) + 0.05 * 99.8 * 4e-4).abs() < 1e-9);
        assert!((grown.inventory_clips - qty * 99.91 / 100.0).abs() < 1e-9);
        // The bot's gate: our bid sits 10 bps behind Aster's 100.00 bid, inside the 18 bps minimum;
        // within a 5 bps one it fills, unless that bid is thinner than the bot's depth.
        let gate = |min_bps: f64, bid_size: f64| {
            let thin = [State { a: Bbo { bid_size, ..states[0].a }, ..states[0] }, states[1]];
            simulate_xemm(&thin, &thin, &[at(1_000, 99.85)], &XemmSim { distance: Some((min_bps, 50.0)), ..sim }).fills
        };
        assert_eq!((gate(18.0, 100.0), gate(5.0, 100.0), gate(5.0, 1.0)), (0, 1, 0));
    }

    /// The collector keeps every moment the report trades on: scoring what it wrote gives the same
    /// trades as scoring every state and trade it saw, with the shipped settings and with stricter
    /// ones (the pricier Lighter tier, slower orders, another percentile, a hold, larger orders),
    /// across a restart; at arrival here, and on the venues' clocks with the Tokyo delays, though the
    /// feeds here jitter and one stalls.
    #[test]
    fn the_recording_holds_every_moment_the_report_trades_on() {
        use Venue::{Aster, Lighter, Hyperliquid};
        for venues in [(Aster, Lighter), (Aster, Hyperliquid), (Lighter, Hyperliquid)] { recording_case(venues); }
    }

    fn recording_case(venues: (Venue, Venue)) {
        let cfg = cfg();
        let pair = pair("X", venues);
        let pairs = [pair.clone()];
        let rec = Recording::new(&cfg, &pairs);
        let mut collector = Collector::new(&rec, &pairs, 0);
        let lines = std::cell::RefCell::new(header(&pairs).to_vec());
        let mut out = |l: String| lines.borrow_mut().push(l);
        let mut full = Series::default();
        // 40 minutes of a market whose basis swings ±10 bps every 8 minutes (the inventory fills both
        // ways and unwinds), wanders and now and then jumps, with 1 and 1.5 bps spreads, each side
        // thin now and then, trades at or through the touch, connection gaps, several events within a
        // millisecond, and a restart mid-window every 7.5 minutes (no prints in its first second: a
        // new run cannot see the quotes priced before it). Feed delays here: left 30-70 ms,
        // right 200-300 ms, which for 6 s stalls, its delay growing to 3.2 s.
        let mut seed = 1u64;
        let mut rand = move || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 11) as f64 / (1u64 << 53) as f64
        };
        let (mut t, mut mid, mut basis, mut started, mut restart) = (0i64, 100.0, 0.0, 0, 480_000);
        let (mut a, mut l) = (Bbo::default(), Bbo::default());
        // Every state, with the collector's stamps for it (it keeps them from going backwards).
        let state = |c: &Collector, t: i64, a: Bbo, l: Bbo| State { t, a, l, age: c.stamps(0).map(|s| (t - s) as i32) };
        while t < 40 * 60_000 {
            t += (rand() * 120.0) as i64;
            let stall = if (1_000_000..1_006_000).contains(&t) { (t - 1_000_000) / 2 } else { 0 };
            let delay = [30 + (rand() * 40.0) as i64, 200 + (rand() * 100.0) as i64 + stall];
            if t >= restart {
                // The new run's books start from scratch.
                collector.finish(t, &mut out);
                full.states.push(state(&collector, t, Bbo::default(), Bbo::default()));
                collector = Collector::new(&rec, &pairs, t);
                (a, l, started, restart) = (Bbo::default(), Bbo::default(), t, restart + 450_000);
            }
            mid *= 1.0 + (rand() - 0.5) * 1e-4;
            let swing = 10.0 * (t as f64 / 480_000.0 * std::f64::consts::TAU).sin();
            basis += 0.05 * (swing - basis) + (rand() - 0.5) * 2.0 + if rand() < 0.002 { 20.0 * (rand() - 0.5) } else { 0.0 };
            // A touch, thin now and then, and a level 2 bps behind it.
            let thin = |r: f64| if r < 0.05 { 1.0 } else { 100.0 };
            let book = |mid: f64, half: f64, sizes: [f64; 2]| Bbo::of([half, half + 2e-4].map(|b| mid * (1.0 - b)).into_iter().zip([sizes[0], 60.0]), [half, half + 2e-4].map(|b| mid * (1.0 + b)).into_iter().zip([sizes[1], 60.0]));
            let r = rand();
            if r < 0.495 {
                a = book(mid, 0.5e-4, [thin(rand()), thin(rand())]);
                collector.on_event(t, Event::Book { pair: 0, venue: Leg::Left, bbo: a, stamp: (t - delay[0]).max(1) }, &mut out);
            } else if r < 0.99 {
                let m = mid * (1.0 + basis / 1e4);
                l = book(m, 0.75e-4, [thin(rand()), thin(rand())]);
                collector.on_event(t, Event::Book { pair: 0, venue: Leg::Right, bbo: l, stamp: (t - delay[1]).max(1) }, &mut out);
            } else if r < 0.9905 {
                l = Bbo::default();
                collector.closed(Leg::Right, t, &mut out);
            } else {
                let (venue, book) = if rand() < 0.5 { (Leg::Left, a) } else { (Leg::Right, l) };
                let buy = rand() < 0.5;
                let through = if rand() < 0.3 { 1.0 + rand() * 30e-4 } else { 1.0 };
                if book.known() && t - started >= PREROLL_MS {
                    let price = if buy { book.ask * through } else { book.bid / through };
                    let stamp = (t - delay[venue as usize] - 20).max(1);
                    full.trades.push(Trade { t, venue, price, size: 0.5, buy, age: (t - stamp) as i32 });
                    collector.on_event(t, Event::Trade { pair: 0, venue, price, size: 0.5, buy, stamp }, &mut out);
                }
                continue;
            }
            full.states.push(state(&collector, t, a, l));
        }
        collector.finish(t, &mut out);
        full.states.push(state(&collector, t, Bbo::default(), Bbo::default()));

        let mut data = Data::default();
        for line in lines.borrow().iter() {
            data.add("test", line).unwrap();
        }
        let data = data.sorted();
        let recorded = &data.series[&pair.name];
        full.summaries = recorded.summaries.clone();
        // Selective even in this busy market.
        assert!(recorded.states.len() * 10 < full.states.len() * 9, "{} of {} states recorded", recorded.states.len(), full.states.len());

        // Scenarios stay within the actual recording coverage, including HL maker quote age.
        for (tier, latency, percentile, clip, confirm_ms) in [("standard", 0.5, 90.0, 20.0, 0), ("standard", 1.0, 90.0, 20.0, 0), ("premium", 1.0, 90.0, 20.0, 0),
            ("standard", 2.0, 90.0, 20.0, 0), ("standard", 1.0, 60.0, 20.0, 500), ("standard", 1.0, 90.0, 500.0, 0), ("standard", 1.0, 90.0, 1_000.0, 300)] {
            let mut cfg = cfg.clone();
            (cfg.lighter_tier, cfg.taker.gate_percentile, cfg.taker.confirm_ms) = (tier.into(), percentile, confirm_ms);
            (cfg.clip_usd, cfg.taker.max_position_usd, cfg.xemm.enabled) = (clip, 4.5 * clip, clip == 20.0);
            rec.check(&cfg, cfg.lighter().unwrap(), latency, &data.pairs).unwrap();
            let score = |series: &Series, timing| score(&cfg, latency, &pair, series, i64::MIN, timing, !cfg.xemm.enabled).unwrap();
            let taker = |s: &Score| (s.taker_gated.trades, s.taker_gated.unresolved, s.taker_gated.by_day.clone());
            let xemm = |s: &Score| [&s.xemm_fixed, &s.xemm_reverse_fixed, &s.xemm_best, &s.xemm_reverse_best].map(|x| (x.fills, x.unresolved, x.required_bps, x.by_day.clone()));
            // On venue time a quote reaches back its age plus the print's delay here (up to 0.3 s),
            // past the pre-roll at x2: those fills are unresolved, not mispriced.
            let tokyo = (latency <= 1.0 && confirm_ms == 0).then(|| Timing::Delays(&cfg.scenario["tokyo"]));
            for timing in [Some(Timing::Arrival), tokyo].into_iter().flatten() {
                let (r, f) = (score(recorded, timing), score(&full, timing));
                let arrival = matches!(timing, Timing::Arrival);
                let case = format!("{venues:?} {tier} x{latency} P{percentile} ${clip} {confirm_ms} ms, {}", if arrival { "arrival" } else { "tokyo" });
                assert_eq!(taker(&r), taker(&f), "taker, {case}");
                assert_eq!(xemm(&r), xemm(&f), "xemm, {case}");
                assert!(r.uncovered_days == f.uncovered_days && (r.uncovered_days > 0.0) != arrival, "{case}");
                assert!((r.days + r.uncovered_days - sum(&recorded.summaries, "up") / 86_400.0).abs() < 1e-12, "the rates' days leave out the uncovered time, {case}");
                assert!(r.taker_gated.trades > 0 && (!cfg.xemm.enabled || r.xemm_best.fills > 0 && r.xemm_reverse_best.fills > 0), "the market must trade, {case}");
            }
        }
        // A lower required edge, or orders too slow, would trade on moments not recorded: refused.
        let mut lower = cfg.clone();
        lower.taker.margin_bps = 1.0;
        assert!(rec.check(&lower, lower.lighter().unwrap(), 1.0, &data.pairs).is_err());
        assert!(rec.check(&cfg, cfg.lighter().unwrap(), 9.0, &data.pairs).is_err());
    }

    #[test]
    fn on_the_venues_clocks_a_lighter_change_can_lead_one_that_arrived_before_it() {
        let mut data = Data::default();
        // Aster 99.99/100 (stamp 990), Lighter 100.00/100.01 (700); Aster moves to 100.05/100.06
        // (1,090); then Lighter's 100.07/100.08, stamped 1,000, arrives last: here it never met
        // Aster's 100 ask, on the venues it did. Lighter changes unrecorded at 1,200.
        let depth = "\t0,0,0:400;0,0,0:400\t0,0,0:400;0,0,0:400";
        for line in ["B\t1000\tX\t99.99\t100\t100\t100.01\t15\t10\t300", "B\t1100\tX\t100.05\t100.06\t100\t100.01\t15\t10\t400",
            "B\t1300\tX\t100.05\t100.06\t100.07\t100.08\t15\t210\t300"] {
            data.add("test", &format!("{line}{depth}")).unwrap();
        }
        data.add("test", "R\t1500\tX\t1\t300").unwrap();
        let s = &data.sorted().series["X"];
        let best = |st: &State| [true, false].iter().filter_map(|&way| edge(&st.a, &st.l, way, 130.0)).max_by(f64::total_cmp);
        let edges = |states: &[State]| states.iter().filter_map(best).map(f64::round).collect::<Vec<_>>();
        assert_eq!(edges(&s.states), [0.0, 4.0, 1.0]);
        // With Aster seen 10 ms after its stamps and Lighter at once, the 7 bps edge shows at
        // 1,000 ms (a leg's unchanged copies add states that change nothing).
        let (view, venue, _, _) = timeline(s, [10, 0]);
        assert_eq!(view.iter().map(|st| st.t).collect::<Vec<_>>(), [700, 700, 1000, 1000, 1100, 1100, 1200]);
        assert_eq!(edges(&view), [0.0, 7.0, 1.0, 1.0]);
        // From 1,200 ms Lighter is unrecorded, on the venues and in the view.
        assert!(state_at(&venue, 1_250).unwrap().l.bid.is_nan() && state_at(&view, 1_250).unwrap().l.bid.is_nan());
        assert_eq!(state_at(&venue, 1_050).unwrap().a.ask, 100.0);
        // A stall at 0-50 ms leaves the view out until 1,550 ms; then the books in force are back.
        let stalled = Series { states: s.states.clone(), marks: s.marks.clone(), summaries: vec![serde_json::json!({"stalls": [[0, 50]]})], ..Default::default() };
        let (view, _, _, uncovered) = timeline(&stalled, [10, 0]);
        assert!(uncovered == 3_050 && !state_at(&view, -1_400).unwrap().a.known() && !state_at(&view, 1_540).unwrap().a.known());
        assert_eq!(state_at(&view, 1_560).unwrap().a.ask, 100.06);
    }

    #[test]
    fn spearman_is_one_for_the_same_order_and_minus_one_reversed() {
        assert_eq!(spearman(&[1.0, 2.0, 3.0, 4.0], &[10.0, 20.0, 30.0, 40.0]), Some(1.0));
        assert_eq!(spearman(&[1.0, 2.0, 3.0], &[3.0, 2.0, 1.0]), Some(-1.0));
        assert_eq!(spearman(&[1.0, 1.0, 1.0], &[1.0, 2.0, 3.0]), None);
    }

    #[test]
    fn a_report_scores_only_its_days() {
        // 2026-10-11 00:00 UTC; that day's file runs 6 s past midnight and pre-rolls 1 ms before it.
        const DAY: i64 = 1_791_676_800_000;
        let dir = std::env::temp_dir().join(format!("screener-days-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let depth = "0:9;0:9\t0:9;0:9";
        let file = |name: &str, head: &[String], times: &[i64]| {
            let lines = times.iter().flat_map(|t| [format!("B\t{t}\tA-L:X\t100\t101\t100\t101\t15\t5\t5\t{depth}"), format!("T\t{t}\tA-L:X\t1\t101\t1\tB\t5")]);
            write(&dir, name, &head.iter().cloned().chain(lines).collect::<Vec<_>>());
        };
        let head = header(&[pair("X", (Venue::Aster, Venue::Lighter))]);
        file("2026-10-07T000000Z.screen.zst", &head, &[DAY - 3 * 86_400_000 - 1]);
        file("2026-10-10T000000Z.screen.zst", &head, &[DAY - 43_200_000]);
        // The format of before 2026-12-27 is left out.
        file("2026-10-10T120000Z.screen.zst", &[r#"P	{"version":4}"#.to_string()], &[DAY - 40_000_000]);
        file("2026-10-11T000000Z.screen.zst", &head, &[DAY - 1, DAY, DAY + 43_200_000, DAY + 86_400_000 + 6_000]);
        let day = || Some("2026-10-11".to_string());
        let args = Args { since: day(), until: day(), ..args(&dir, 1) };
        let data = load(&cfg(), &args, &files(&cfg(), &args).unwrap(), None).unwrap();
        let x = &data.series["A-L:X"];
        // Its day, after the 72 h the gate's samples come from.
        assert_eq!(x.states.iter().map(|s| s.t).collect::<Vec<_>>(), [DAY - 43_200_000, DAY - 1, DAY, DAY + 43_200_000]);
        assert_eq!((x.trades.len(), data.scored.unwrap().0), (4, DAY));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn pair_groups_give_the_same_report() {
        // 2026-10-11 00:00 UTC; five pairs over two days, Lighter's bid wandering over Aster's ask.
        const DAY: i64 = 1_791_676_800_000;
        let dir = std::env::temp_dir().join(format!("screener-groups-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let names = ["X", "Y", "Z", "W", "V"];
        let pairs = names.map(|n| pair(n, (Venue::Aster, Venue::Lighter)));
        for d in 0..2i64 {
            let t0 = DAY + d * 86_400_000;
            let mut lines = header(&pairs).to_vec();
            for (i, n) in names.iter().enumerate() {
                lines.push(format!("S\t{{\"t\":{t0},\"p\":\"A-L:{n}\",\"up\":3600}}"));
                for k in 0..200i64 {
                    let t = t0 + k * 7_000 + i as i64;
                    // Wider swings on later pairs: they rank apart, so the stability is defined.
                    // Lighter over Aster, then the next day under: the inventory unwinds.
                    let swing = 0.01 * (i as f64 + 2.0) * ((k * (1 + d)) % 7) as f64;
                    let bid = if d == 0 { 100.0 + swing } else { 100.0 - swing };
                    lines.push(format!("B\t{t}\tA-L:{n}\t100\t100.01\t{bid:.2}\t{:.2}\t15\t{}\t{}\t0,0,0:900;0,0,0:900\t0,0,0:900;0,0,0:900", bid + 0.01, 20 + k % 5, 30 + (k * (i as i64 + 1)) % 11));
                    lines.push(format!("T\t{}\tA-L:{n}\t1\t{bid:.2}\t5\tB\t{}", t + 3, 40 + k % 3));
                }
            }
            write(&dir, &format!("2026-10-{}T000000Z.screen.zst", 11 + d), &lines);
        }
        let cfg = cfg();
        let report = |pair_groups| {
            let (scores, stability, delays) = rank(&cfg, cfg.lighter().unwrap(), &args(&dir, pair_groups), Timing::Arrival).unwrap();
            (serde_json::to_value(&scores).unwrap(), scores.iter().map(|s| s.best_by_day.clone()).collect::<Vec<_>>(), stability, delays)
        };
        let groups: std::collections::BTreeSet<u64> = pairs.iter().map(|p| group_of(&p.name, 3)).collect();
        assert!(groups.len() > 1, "the test pairs must span several groups");
        let one = report(1);
        assert_eq!(one.0.as_array().unwrap().len(), names.len());
        assert!(one.1.iter().any(|by_day| by_day.values().any(|&v| v != 0.0)), "some pair should trade");
        assert!(one.2.is_some() && one.3.len() == 2, "the stability and both venues' delays are compared: {:?} {:?}", one.2, one.3);
        assert_eq!(report(3), one);
        // --pairs and --taker-only: that pair's same taker, with its trades.
        let only = Args { pairs: "A-L:V".into(), taker_only: true, ..args(&dir, 1) };
        let (v, ..) = rank(&cfg, cfg.lighter().unwrap(), &only, Timing::Arrival).unwrap();
        assert_eq!(v.iter().map(|s| (s.pair.as_str(), s.best)).collect::<Vec<_>>(), [("A-L:V", "taker")]);
        let mut taker = v[0].taker_gated.clone();
        assert!(taker.trades > 0 && taker.log.len() == taker.trades);
        taker.log.clear();
        assert_eq!(serde_json::to_value(&taker).unwrap(), one.0.as_array().unwrap().iter().find(|s| s["pair"] == "A-L:V").unwrap()["taker_gated"]);
        // The delays' quantiles from counts are those of the sorted samples 1 3 3 5 9.
        let counts: BTreeMap<i32, u64> = [(1, 1), (3, 2), (5, 1), (9, 1)].into();
        let delays = feed_delays([(universe::Venue::Aster, [counts, BTreeMap::new()])].into());
        assert_eq!(delays[&universe::Venue::Aster], serde_json::json!({ "books": [3, 9, 5], "prints": [null, null, 0] }));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
