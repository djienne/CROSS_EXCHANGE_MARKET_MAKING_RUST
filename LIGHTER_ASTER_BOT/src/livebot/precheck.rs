//! Fast integer precheck: emit cheap, risk-reducing cancels before falling through to the
//! exact Decimal quote engine. It deliberately does NOT fast-hold: a top-of-book distance
//! check cannot prove edge after fees, buffers, rounding, and hedge depth/VWAP.

use crate::hot_types::HotBook;
use crate::types::Side;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HotPrecheck {
    CancelFast(&'static str),
    NeedExactQuote,
}

#[derive(Debug, Clone, Copy)]
pub struct HotCurrentOrder {
    pub px_ticks: i64,
}

#[derive(Debug, Clone)]
pub struct HotPrecheckConfig {
    pub max_book_stale_ns: i64,
}

pub fn hot_precheck_side(
    aster: &HotBook,
    hl: &HotBook,
    side: Side,
    current: Option<HotCurrentOrder>,
    now_ns: i64,
    cfg: &HotPrecheckConfig,
) -> HotPrecheck {
    let aster_touch = match side {
        Side::Buy => aster.best_bid_ticks(),
        Side::Sell => aster.best_ask_ticks(),
    };
    // Maker Buy hedges by selling into Lighter bids; Maker Sell hedges by buying Lighter asks.
    let hl_hedge_touch = match side {
        Side::Buy => hl.best_bid_ticks(),
        Side::Sell => hl.best_ask_ticks(),
    };
    if aster_touch.is_none() || hl_hedge_touch.is_none() {
        return HotPrecheck::CancelFast("missing_bbo");
    }

    if aster.is_crossed() || hl.is_crossed() {
        return HotPrecheck::CancelFast("crossed");
    }

    if now_ns.saturating_sub(aster.recv_ns) > cfg.max_book_stale_ns {
        return HotPrecheck::CancelFast("stale_aster");
    }
    if now_ns.saturating_sub(hl.recv_ns) > cfg.max_book_stale_ns {
        return HotPrecheck::CancelFast("stale_hl");
    }

    let current = match current {
        Some(c) => c,
        None => return HotPrecheck::NeedExactQuote,
    };

    match side {
        Side::Buy => {
            if let Some(ask) = aster.best_ask_ticks() {
                if current.px_ticks >= ask {
                    return HotPrecheck::CancelFast("would_cross_postonly");
                }
            }
        }
        Side::Sell => {
            if let Some(bid) = aster.best_bid_ticks() {
                if current.px_ticks <= bid {
                    return HotPrecheck::CancelFast("would_cross_postonly");
                }
            }
        }
    }

    HotPrecheck::NeedExactQuote
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hot_types::*;
    use crate::livebot::scale::{MarketScale, build_hot_book};
    use crate::book::OrderBook;
    use chrono::Utc;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn scale() -> MarketScale {
        MarketScale { tick: dec!(0.1), step: dec!(0.001), hl_qty_step: dec!(0.001) }
    }

    fn hot(bids: &[(Decimal, Decimal)], asks: &[(Decimal, Decimal)], recv_ns: i64) -> HotBook {
        let now = Utc::now();
        let book = OrderBook::from_levels(
            bids.iter().map(|&(p, q)| (p, q)),
            asks.iter().map(|&(p, q)| (p, q)),
            now, now,
        );
        build_hot_book(&book, &scale(), recv_ns)
    }

    fn pcfg() -> HotPrecheckConfig {
        HotPrecheckConfig { max_book_stale_ns: 5_000_000_000 }
    }

    #[test]
    fn only_a_book_or_an_order_plainly_wrong_is_cancelled_without_the_exact_quote() {
        let level = |px: Decimal| vec![(px, dec!(1))];
        let hl = level(dec!(100));
        let late = 10_000_000_000i64;
        // Aster's bid and ask, both books' receive times, now, the resting order, the verdict.
        for (bid, ask, aster_ns, hl_ns, now_ns, side, resting, expected) in [
            (vec![], level(dec!(101)), 0, 0, 0, Side::Buy, None, HotPrecheck::CancelFast("missing_bbo")),
            (level(dec!(101)), level(dec!(100)), 0, 0, 0, Side::Buy, Some(1000), HotPrecheck::CancelFast("crossed")),
            (level(dec!(100)), level(dec!(101)), 0, late, late, Side::Buy, Some(1000), HotPrecheck::CancelFast("stale_aster")),
            (level(dec!(100)), level(dec!(101)), late, 0, late, Side::Buy, Some(1000), HotPrecheck::CancelFast("stale_hl")),
            (level(dec!(100)), level(dec!(101)), 100, 100, 100, Side::Buy, None, HotPrecheck::NeedExactQuote),
            (level(dec!(100)), level(dec!(100.1)), 100, 100, 100, Side::Buy, Some(1001), HotPrecheck::CancelFast("would_cross_postonly")),
            (level(dec!(100)), level(dec!(100.1)), 100, 100, 100, Side::Sell, Some(1000), HotPrecheck::CancelFast("would_cross_postonly")),
            // One tick below the ask is the closest bid that does not cross.
            (level(dec!(100)), level(dec!(100.1)), 100, 100, 100, Side::Buy, Some(1000), HotPrecheck::NeedExactQuote),
        ] {
            let (aster, hl) = (hot(&bid, &ask, aster_ns), hot(&hl, &level(dec!(101)), hl_ns));
            let resting = resting.map(|px_ticks| HotCurrentOrder { px_ticks });
            assert_eq!(hot_precheck_side(&aster, &hl, side, resting, now_ns, &pcfg()), expected);
        }
    }
}
