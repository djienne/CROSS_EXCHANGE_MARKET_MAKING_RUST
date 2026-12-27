//! A venue's book as the report needs it: the touch, and what an order of any size up to $10,000
//! pays past it. That is enough to replay any order size without keeping the levels.

use std::collections::BTreeMap;

use anyhow::{Context, Result};

/// Each side is priced for orders of these sizes; `Bbo::price` reads the sizes between.
pub const LADDER_USD: [f64; 16] = [20.0, 30.0, 50.0, 75.0, 100.0, 130.0, 200.0, 300.0, 500.0, 750.0, 1_000.0, 1_500.0, 2_000.0, 3_000.0, 5_000.0, 10_000.0];
const RUNGS: usize = LADDER_USD.len();
/// The bot reads this many levels a side ([taker.arb.depth_guard] max_levels).
const LEVELS: usize = 20;

/// A best bid and offer, and the depth behind; zeros mean unknown.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Bbo {
    pub bid: f64,
    pub bid_size: f64,
    pub ask: f64,
    pub ask_size: f64,
    /// Per side (bid, ask), how far behind its touch an order of each `LADDER_USD` size fills on
    /// average, tenths of a bps; past `held`, the average over all of it.
    pub behind: [[u16; RUNGS]; 2],
    /// Per side, the USD its levels hold; infinite from the top of the ladder.
    pub held: [f32; 2],
}

impl Bbo {
    pub fn known(&self) -> bool {
        self.bid.is_finite() && self.ask.is_finite() && self.bid > 0.0 && self.ask >= self.bid
    }

    pub fn mid(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }

    /// The smaller of the two sides' notional.
    pub fn top_usd(&self) -> f64 {
        (self.bid * self.bid_size).min(self.ask * self.ask_size)
    }

    /// What the side a market order takes holds, USD.
    pub fn held(&self, buy: bool) -> f64 {
        self.held[buy as usize] as f64
    }

    /// The average price of a market order of `usd` (a purchase, or a sale into the bids); None if
    /// the book holds less. Its cost past the touch, in USD, is linear between two sizes known.
    pub fn price(&self, buy: bool, usd: f64) -> Option<f64> {
        let (held, behind) = (self.held(buy), &self.behind[buy as usize]);
        if !self.known() || usd > held.min(LADDER_USD[RUNGS - 1]) * (1.0 + 1e-6) {
            return None;
        }
        let (mut from, mut bps) = ((0.0, 0.0), 0.0);
        for (&size, &b) in LADDER_USD.iter().zip(behind) {
            let to = (size.min(held), b as f64 / 10.0);
            bps = to.1;
            if usd <= to.0 {
                let cost = |p: (f64, f64)| p.0 * p.1;
                bps = (cost(from) + (cost(to) - cost(from)) * (usd - from.0) / (to.0 - from.0)) / usd;
                break;
            }
            from = to;
        }
        Some(if buy { self.ask * (1.0 + bps / 1e4) } else { self.bid * (1.0 - bps / 1e4) })
    }

    /// The book of these levels (price, base size), best first. Unknown without two sound sides.
    pub fn of(bids: impl IntoIterator<Item = (f64, f64)>, asks: impl IntoIterator<Item = (f64, f64)>) -> Bbo {
        let side = |levels: &mut dyn Iterator<Item = (f64, f64)>| {
            let (mut touch, mut usd, mut base, mut behind, mut rung) = ((0.0, 0.0), 0.0, 0.0, [0; RUNGS], 0);
            let off = |touch: f64, px: f64| ((px / touch - 1.0).abs() * 1e5).round() as u16;
            for (px, size) in levels.filter(|l| l.0.is_finite() && l.1.is_finite() && l.0 > 0.0 && l.1 > 0.0).take(LEVELS) {
                if base == 0.0 {
                    touch = (px, size);
                }
                let until = usd + px * size;
                while rung < RUNGS && LADDER_USD[rung] <= until {
                    behind[rung] = off(touch.0, LADDER_USD[rung] / (base + (LADDER_USD[rung] - usd) / px));
                    rung += 1;
                }
                (usd, base) = (until, base + size);
                if rung == RUNGS {
                    break;
                }
            }
            if rung < RUNGS && base > 0.0 {
                behind[rung..].fill(off(touch.0, usd / base));
            }
            (touch, behind, if rung == RUNGS { f32::INFINITY } else { usd.floor() as f32 })
        };
        let ((bid, bid_size), b, bids_held) = side(&mut bids.into_iter());
        let ((ask, ask_size), a, asks_held) = side(&mut asks.into_iter());
        let book = Bbo { bid, bid_size, ask, ask_size, behind: [b, a], held: [bids_held, asks_held] };
        if book.known() { book } else { Bbo::default() }
    }

    /// The same book in units `scale` times larger.
    pub fn scaled(&self, scale: f64) -> Bbo {
        Bbo { bid: self.bid / scale, ask: self.ask / scale, bid_size: self.bid_size * scale, ask_size: self.ask_size * scale, ..*self }
    }

    /// The depth as a data file holds it, bids then asks: tenths of a bps behind the touch at each
    /// size held, then, short of the ladder's top, the USD held and theirs (`0,3,41:350`).
    pub fn depth_field(&self) -> String {
        let side = |s: usize| {
            let rungs = LADDER_USD.iter().filter(|&&usd| usd <= self.held[s] as f64).count();
            let mut field = (0..rungs).map(|i| self.behind[s][i].to_string()).collect::<Vec<_>>().join(",");
            if rungs == RUNGS {
                // `set_depth` repeats the last price: "0" for a touch that holds it all.
                while let Some(shorter) = field.rsplit_once(',').filter(|(head, last)| head.rsplit(',').next() == Some(*last)).map(|(head, _)| head.len()) {
                    field.truncate(shorter);
                }
            } else {
                field += &format!("{}{}:{}", if rungs > 0 { "," } else { "" }, self.behind[s][rungs], self.held[s]);
            }
            field
        };
        format!("{};{}", side(0), side(1))
    }

    /// Reads `depth_field` back into a book whose touch is known.
    pub fn set_depth(&mut self, field: &str) -> Result<()> {
        let sides = field.split_once(';').context("one side's depth")?;
        for (s, side) in [sides.0, sides.1].into_iter().enumerate() {
            let (rungs, held) = side.split_once(':').unwrap_or((side, "inf"));
            self.held[s] = held.parse()?;
            let mut last = 0;
            let mut rungs = rungs.split(',');
            for slot in &mut self.behind[s] {
                if let Some(tenths) = rungs.next() {
                    last = tenths.parse()?;
                }
                *slot = last;
            }
        }
        Ok(())
    }
}

/// One side's levels by price. A positive f64's bits sort as its value.
#[derive(Default)]
pub struct Side(BTreeMap<u64, f64>);

impl Side {
    pub fn set(&mut self, px: f64, size: f64) {
        if size > 0.0 { self.0.insert(px.to_bits(), size); } else { self.0.remove(&px.to_bits()); }
    }

    pub fn ascending(&self) -> impl DoubleEndedIterator<Item = (f64, f64)> + '_ {
        self.0.iter().map(|(px, size)| (f64::from_bits(*px), *size))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_book_prices_any_size_as_its_levels_do_and_survives_its_file() {
        // Ten asks of $130, 5 bps apart; $90 of bids.
        let asks: Vec<(f64, f64)> = (0..10).map(|i| 100.0 * (1.0 + 5e-4 * i as f64)).map(|px| (px, 130.0 / px)).collect();
        let b = Bbo::of([(99.9, 90.0 / 99.9)], asks.clone());
        let walk = |usd: f64| {
            let (mut left, mut base) = (usd, 0.0);
            for (px, size) in &asks {
                let take = left.min(px * size);
                (left, base) = (left - take, base + take / px);
            }
            usd / base
        };
        for usd in [10.5, 20.0, 50.0, 130.0, 200.0, 500.0, 1_000.0, 1_299.0] {
            assert!((b.price(true, usd).unwrap() / walk(usd) - 1.0).abs() < 0.35e-4, "${usd}: {:?}, not {}", b.price(true, usd), walk(usd));
        }
        assert_eq!((b.price(true, 1_301.0), b.price(false, 91.0), b.price(false, 90.0)), (None, None, Some(99.9)));
        assert_eq!((b.held(false), b.held(true)), (90.0, 1_300.0));
        let mut read = Bbo { behind: Default::default(), held: [0.0; 2], ..b };
        read.set_depth(&b.depth_field()).unwrap();
        assert_eq!((read, b.depth_field().as_str()), (b, "0,0,0,0,0:90;0,0,0,0,0,0,17,35,72,120,168,225:1300"));
        let deep = Bbo::of([(99.9, 1e6)], [(100.0, 1e6)]);
        assert_eq!((deep.depth_field().as_str(), deep.price(true, 10_000.0)), ("0;0", Some(100.0)));
        assert_eq!(Bbo::of([(100.0, 1.0)], []), Bbo::default());
        assert_eq!(Bbo::of([(f64::NAN, 1.0)], [(101.0, 1.0)]), Bbo::default());
    }
}
