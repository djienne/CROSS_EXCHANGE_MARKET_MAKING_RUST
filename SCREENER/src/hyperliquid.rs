//! Public native-perp frames. No SDK, account access or order endpoints.
use std::collections::{HashMap, HashSet};

use anyhow::{ensure, Result};
use serde::Deserialize;

use crate::book::Bbo;
use crate::collect::{Event, Leg};

#[derive(Deserialize)]
struct Level { px: String, sz: String }

type Levels = [Vec<(f64, f64)>; 2];

fn levels(sides: [Vec<Level>; 2]) -> Result<Levels> {
    let side = |rows: Vec<Level>| rows.iter().map(|l| Ok((l.px.parse()?, l.sz.parse()?))).collect::<Result<Vec<(f64, f64)>>>();
    let [bids, asks] = sides;
    Ok([side(bids)?, side(asks)?])
}

#[derive(Deserialize)]
#[serde(tag = "channel", content = "data")]
enum Frame {
    #[serde(rename = "bbo")]
    Bbo { coin: String, time: i64, bbo: [Option<Level>; 2] },
    #[serde(rename = "l2Book")]
    Book { coin: String, time: i64, levels: [Vec<Level>; 2], spread: Option<serde::de::IgnoredAny> },
    #[serde(rename = "trades")]
    Trades(Vec<Print>),
    // activeAssetCtx: the bot's tapes hold it (`backfill`).
    #[serde(rename = "subscriptionResponse", alias = "hubStatus", alias = "activeAssetCtx")]
    Subscribed(serde::de::IgnoredAny),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct Print { coin: String, time: i64, tid: u64, px: String, sz: String, side: String }

/// A snapshot further behind the touch than this has stopped coming (the bot's limit).
const DEPTH_KEPT_MS: i64 = 2_000;

#[derive(Default)]
struct MarketState {
    /// The last books in price buckets of 4 and 3 digits (`nSigFigs`) and their times: the depth past
    /// the 5 levels of the full one.
    coarse: [(Levels, i64); 2],
    first_book: i64,
    last_book: i64,
    received: i64,
    /// The last l2Book (5 levels every ~0.5 s) and its time: what a newer bbo has behind it.
    depth: Levels,
    depth_time: i64,
    /// One minute is enough for within-session retransmits; reconnect history is filtered by
    /// the first book's exchange time. No growing lifetime trade-ID set.
    seen: HashSet<(i64, u64)>,
    newest_trade: i64,
}

#[derive(Default)]
pub struct Feed {
    markets: HashMap<usize, MarketState>,
    pub historical: u64,
    pub duplicates: u64,
}

/// Adds to a side's levels, best first, what the coarser book holds past the last one. A bucket holds
/// every order from the one before down to its own price, so its running total there is the book's.
fn extend(levels: &mut Vec<(f64, f64)>, coarse: &[(f64, f64)]) {
    let Some(&(last, _)) = levels.last() else { return };
    let away = if coarse.first() < coarse.last() { 1.0 } else { -1.0 };
    let (mut held, mut total) = (levels.iter().map(|l| l.1).sum::<f64>(), 0.0);
    for &(px, size) in coarse {
        total += size;
        if (px - last) * away > 0.0 && total > held {
            levels.push((px, total - held));
            held = total;
        }
    }
}

impl Feed {
    pub fn reset(&mut self) { self.markets.clear(); }

    pub fn events(&mut self, text: &str, index: &HashMap<String, usize>, now: i64) -> Result<Vec<Event>> {
        let mut events = Vec::new();
        let book = match serde_json::from_str::<Frame>(text)? {
            Frame::Bbo { coin, time, bbo: [bid, ask] } => Some((coin, time, [Vec::from_iter(bid), Vec::from_iter(ask)], false)),
            // Only a book in price buckets has a `spread`. It waits for the next full one, 0.5 s at most.
            Frame::Book { coin, time, levels: sides, spread: Some(_) } => {
                let digits = |l: &Level| l.px.trim_matches(['0', '.']).bytes().filter(u8::is_ascii_digit).count();
                let slot = sides.iter().flatten().map(digits).max().unwrap_or(0) <= 3;
                if let Some(&pair) = index.get(&coin) {
                    self.markets.entry(pair).or_default().coarse[slot as usize] = (levels(sides)?, time);
                }
                None
            }
            Frame::Book { coin, time, levels, .. } => Some((coin, time, levels, true)),
            Frame::Trades(trades) => {
                for t in trades {
                    let Some(&pair) = index.get(&t.coin) else { continue };
                    let Some(state) = self.markets.get_mut(&pair) else { self.historical += 1; continue };
                    // Initial recent-trade batches have no isSnapshot flag and can span frames.
                    // A fresh book supplies a venue-clock boundary, avoiding host clock skew.
                    if state.first_book == 0 || t.time <= state.first_book || t.time < state.newest_trade - 60_000 {
                        self.historical += 1; continue;
                    }
                    let price: f64 = t.px.parse()?;
                    let size: f64 = t.sz.parse()?;
                    ensure!(price.is_finite() && price > 0.0 && size.is_finite() && size > 0.0, "invalid Hyperliquid trade");
                    let buy = match t.side.as_str() { "B" => true, "A" => false, _ => anyhow::bail!("invalid Hyperliquid aggressor") };
                    if !state.seen.insert((t.time, t.tid)) { self.duplicates += 1; continue; }
                    if t.time > state.newest_trade {
                        state.newest_trade = t.time;
                        state.seen.retain(|(time, _)| *time >= t.time - 60_000);
                    }
                    events.push(Event::Trade { pair, venue: Leg::Left, price, size, buy, stamp: t.time });
                }
                None
            }
            Frame::Subscribed(_) | Frame::Other => None,
        };
        if let Some((coin, time, sides, deep)) = book {
            let Some(&pair) = index.get(&coin) else { return Ok(events) };
            ensure!(time > 0, "missing Hyperliquid book time");
            let state = self.markets.entry(pair).or_default();
            if time < state.last_book { return Ok(events); }
            let mut now_at = levels(sides)?;
            if deep {
                for (coarse, _) in state.coarse.iter().filter(|c| time - c.1 <= DEPTH_KEPT_MS) {
                    now_at.iter_mut().zip(coarse).for_each(|(levels, coarse)| extend(levels, coarse));
                }
                (state.depth, state.depth_time) = (now_at.clone(), time);
            } else if let ([Some(&bid), Some(&ask)], true) = ([now_at[0].first(), now_at[1].first()], time - state.depth_time <= DEPTH_KEPT_MS) {
                // As the bot's: the new touch, then the last snapshot's levels behind it.
                now_at[0].extend(state.depth[0].iter().filter(|l| l.0 < bid.0));
                now_at[1].extend(state.depth[1].iter().filter(|l| l.0 > ask.0));
            }
            let [bids, asks] = now_at;
            let bbo = Bbo::of(bids, asks);
            if !bbo.known() { state.first_book = 0; }
            else if state.first_book == 0 { state.first_book = time; }
            state.last_book = time;
            state.received = now;
            events.push(Event::Book { pair, venue: Leg::Left, bbo, stamp: time });
        }
        Ok(events)
    }

    /// Pongs prove socket health, not book health. Periodic L2 snapshots refresh quiet BBOs.
    pub fn expire(&mut self, now: i64) -> Vec<Event> {
        self.markets.iter_mut().filter_map(|(&pair, s)| {
            if s.received != 0 && now - s.received > 30_000 {
                s.received = 0;
                s.first_book = 0;
                Some(Event::Book { pair, venue: Leg::Left, bbo: Bbo::default(), stamp: 0 })
            } else { None }
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;


    #[test]
    fn snapshots_replays_duplicates_and_quiet_books() {
        let index = HashMap::from([("BTC".to_string(), 0)]);
        let mut f = Feed::default();
        assert!(f.events(r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"bbo","coin":"BTC"}}}"#, &index, 1000).unwrap().is_empty());
        let print = |time, tid| format!(r#"{{"channel":"trades","data":[{{"coin":"BTC","time":{time},"tid":{tid},"px":"100","sz":"2","side":"A"}}]}}"#);
        let book = |time| format!(r#"{{"channel":"bbo","data":{{"coin":"BTC","time":{time},"bbo":[{{"px":"99","sz":"2"}},{{"px":"101","sz":"3"}}]}}}}"#);
        assert!(f.events(&print(90, 1), &index, 1000).unwrap().is_empty());
        assert_eq!(f.events(&book(100), &index, 1000).unwrap().len(), 1);
        assert!(f.events(&print(99, 2), &index, 1001).unwrap().is_empty());
        assert!(f.events(&print(100, 3), &index, 1002).unwrap().is_empty());
        assert!(matches!(f.events(&print(101, 4), &index, 1003).unwrap()[0], Event::Trade { buy: false, .. }));
        assert!(f.events(&print(101, 4), &index, 1004).unwrap().is_empty());
        assert_eq!(f.events(&print(101, 5), &index, 1005).unwrap().len(), 1);
        assert!(f.events(&book(99), &index, 1006).unwrap().is_empty());
        let null = r#"{"channel":"bbo","data":{"coin":"BTC","time":102,"bbo":[null,null]}}"#;
        assert!(matches!(f.events(null, &index, 1007).unwrap()[0], Event::Book { bbo, .. } if !bbo.known()));
        let snapshot = r#"{"channel":"l2Book","data":{"coin":"BTC","time":103,"levels":[[{"px":"99","sz":"2"}],[{"px":"101","sz":"3"}]]}}"#;
        assert_eq!(f.events(snapshot, &index, 20_000).unwrap().len(), 1);
        assert!(f.expire(40_000).is_empty());
        f.events(r#"{"channel":"pong"}"#, &index, 50_000).unwrap();
        assert!(f.events(r#"{"channel":"hubStatus","data":{"registered":["BTC"]}}"#, &index, 50_000).unwrap().is_empty());
        assert_eq!(f.expire(50_001).len(), 1);
        f.reset();
        assert!(f.events(&print(101, 5), &index, 50_002).unwrap().is_empty());
        assert!(f.events(&book(200).replace("99", "NaN"), &index, 50_003).unwrap().iter().all(|e| matches!(e, Event::Book { bbo, .. } if !bbo.known())));
    }

    #[test]
    fn a_newer_touch_keeps_the_snapshots_levels_behind_it() {
        let index = HashMap::from([("X".to_string(), 0)]);
        let mut f = Feed::default();
        let mut bbo = |text: &str| match f.events(text, &index, 0).unwrap()[..] { [Event::Book { bbo, .. }] => bbo, _ => panic!() };
        // $198 of bids, $1,010 of asks.
        let deep = bbo(r#"{"channel":"l2Book","data":{"coin":"X","time":1000,"levels":[[{"px":"100","sz":"1"},{"px":"98","sz":"1"}],[{"px":"101","sz":"10"}]]}}"#);
        assert_eq!((deep.held(false), deep.price(false, 50.0)), (198.0, Some(100.0)));
        // The 100 bid is gone and $49.5 stand at 99: 98 is still behind it.
        let touch = |time: i64| format!(r#"{{"channel":"bbo","data":{{"coin":"X","time":{time},"bbo":[{{"px":"99","sz":"0.5"}},{{"px":"101","sz":"10"}}]}}}}"#);
        let top = bbo(&touch(1100));
        assert_eq!((top.bid, top.bid_size), (99.0, 0.5));
        assert_eq!((top.held(false), top.price(false, 20.0)), (147.0, Some(99.0)));
        assert!(top.price(false, 100.0).unwrap() < 98.8);
        assert_eq!(bbo(&touch(3001)).held(false), 49.0, "a snapshot over 2 s older is no depth");
    }

    #[test]
    fn coarser_books_add_only_what_lies_past_the_full_ones_levels() {
        let index = HashMap::from([("X".to_string(), 0)]);
        let mut f = Feed::default();
        // Bids 1 at 1.2345, 2 at 1.2338, then 4 at 1.2331, 8 at 1.2290 and 16 at 1.2110 that only the
        // buckets show; asks alike. 4 digits: 1.234 holds 1, 1.233 the next 6, 1.229 8. 3 digits:
        // 1.23 holds 7, 1.22 8, 1.21 16.
        let book = |time: i64, spread: &str, bids: &str, asks: &str| format!(r#"{{"channel":"l2Book","data":{{"coin":"X","time":{time},{spread}"levels":[[{bids}],[{asks}]]}}}}"#);
        let rows = |r: &[(&str, u32)]| r.iter().map(|(px, sz)| format!(r#"{{"px":"{px}","sz":"{sz}"}}"#)).collect::<Vec<_>>().join(",");
        let coarse = r#""spread":"0.0005","#;
        assert!(f.events(&book(990, coarse, &rows(&[("1.23", 7), ("1.22", 8), ("1.21", 16)]), &rows(&[("1.24", 7), ("1.25", 8)])), &index, 0).unwrap().is_empty());
        assert!(f.events(&book(1000, coarse, &rows(&[("1.234", 1), ("1.233", 6), ("1.229", 8)]), &rows(&[("1.236", 3), ("1.237", 1)])), &index, 0).unwrap().is_empty());
        let full = |time: i64| book(time, "", &rows(&[("1.2345", 1), ("1.2338", 2)]), &rows(&[("1.2351", 1), ("1.2359", 2)]));
        f.events(&full(1000), &index, 0).unwrap();
        assert_eq!(f.markets[&0].depth, [vec![(1.2345, 1.0), (1.2338, 2.0), (1.233, 4.0), (1.229, 8.0), (1.21, 16.0)],
            vec![(1.2351, 1.0), (1.2359, 2.0), (1.237, 1.0), (1.24, 3.0), (1.25, 8.0)]]);
        f.events(&full(3001), &index, 0).unwrap();
        assert_eq!(f.markets[&0].depth[0].len(), 2, "buckets over 2 s older are no depth");
    }
}
