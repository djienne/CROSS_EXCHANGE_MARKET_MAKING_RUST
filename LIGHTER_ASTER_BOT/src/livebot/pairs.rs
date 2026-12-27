//! Pair eligibility classification and the strict-mode filter — one of the
//! most important live risks. The danger: an Aster maker order can partial-fill an
//! amount BELOW Lighter's minimum hedge notional, leaving a temporary unhedged leg.
//!
//! At startup we classify every market against a reference price and the configured quote
//! size, then the partial policy decides which pairs may trade live.

use rust_decimal::Decimal;

use crate::config::PartialPolicy;
use crate::decimal::floor_to_step;
use crate::inventory::{hl_min_hedge_qty, HedgeabilityRules};
use crate::markets::MarketSpec;

/// Pair classes, best → worst.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairClass {
    /// Every possible Aster fill (down to a single lot/step) is Lighter-hedgeable.
    A,
    /// The full quote is hedgeable, but a small partial fill may be sub-minimum on Lighter.
    B,
    /// The desired quote size itself is below the Lighter minimum hedge — un-hedgeable as quoted.
    C,
    /// Degenerate / un-sizeable (non-positive reference, zero step, or no valid min order).
    D,
}

impl PairClass {
    pub fn as_str(self) -> &'static str {
        match self {
            PairClass::A => "A",
            PairClass::B => "B",
            PairClass::C => "C",
            PairClass::D => "D",
        }
    }
}

/// The sizing facts behind a classification, surfaced for logging / the eligibility report.
#[derive(Debug, Clone)]
pub struct PairClassification {
    pub class: PairClass,
    /// Smallest Aster execution increment (one lot/step) — the smallest a partial can be.
    pub aster_min_fill_qty: Decimal,
    /// Minimum Lighter-hedgeable quantity at the reference price.
    pub hl_min_hedge_qty: Decimal,
}

/// Classify a market at `ref_px` for a `desired_notional` quote.
pub fn classify(spec: &MarketSpec, ref_px: Decimal, desired_notional: Decimal) -> PairClassification {
    if ref_px <= Decimal::ZERO || spec.step <= Decimal::ZERO {
        return PairClassification {
            class: PairClass::D,
            aster_min_fill_qty: Decimal::ZERO,
            hl_min_hedge_qty: Decimal::ZERO,
        };
    }
    let rules = HedgeabilityRules {
        hedge_min_notional: spec.hl_min_notional,
        hedge_qty_step: spec.hl_qty_step,
        hedge_min_qty: spec.hl_min_qty,
    };
    let hl_min = hl_min_hedge_qty(&rules, ref_px);
    // The smallest possible Aster fill is one lot (a large order can partial-fill a single
    // step); `aster_min_qty` floors the order itself but not a partial, so the step governs.
    let aster_min_fill = spec.step.max(Decimal::ZERO);
    let desired_qty = floor_to_step(desired_notional / ref_px, spec.step);

    let class = if desired_qty < hl_min {
        // Even the whole intended quote can't be hedged on Lighter.
        PairClass::C
    } else if aster_min_fill >= hl_min {
        // Every conceivable partial (≥ one step) already clears the Lighter minimum.
        PairClass::A
    } else {
        // Full quote hedgeable, but a sub-min partial is possible.
        PairClass::B
    };

    PairClassification {
        class,
        aster_min_fill_qty: aster_min_fill,
        hl_min_hedge_qty: hl_min,
    }
}

/// Whether a class is eligible for live trading under `policy`:
/// - **strict**: only Class A (every fill hedgeable).
/// - **accumulate**: Class A and B (B's sub-min partials flow into pending inventory).
/// - C and D are never eligible.
pub fn is_eligible(class: PairClass, policy: PartialPolicy) -> bool {
    match policy {
        PartialPolicy::StrictEveryFillMustBeHedgeable => class == PairClass::A,
        PartialPolicy::AccumulateSubMin => matches!(class, PairClass::A | PairClass::B),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn spec(step: Decimal, hl_min_notional: Decimal, hl_qty_step: Decimal) -> MarketSpec {
        MarketSpec {
            market_id: "X".into(),
            aster_symbol: "XUSDT".into(),
            hl_coin: "X".into(),
            hedge: Default::default(),
            lighter_market_id: 1,
            lighter_price_decimals: 2,
            lighter_size_decimals: 3,
            lighter_price_tick: dec!(0.01),
            tick: dec!(0.01),
            step,
            aster_min_qty: step,
            aster_min_notional: dec!(5),
            hl_sz_decimals: 3,
            hl_qty_step,
            hl_min_notional,
            hl_min_qty: hl_qty_step,
        }
    }

    #[test]
    fn a_pair_is_classed_by_what_its_partial_fills_can_hedge() {
        use PartialPolicy::{AccumulateSubMin, StrictEveryFillMustBeHedgeable};
        // Aster step, Lighter minimum notional, reference price, quote notional.
        for (step, min, px, notional, class, strict, accumulate) in [
            (dec!(0.1), dec!(10), dec!(100), dec!(100), PairClass::A, true, true), // every step hedges
            (dec!(0.001), dec!(10), dec!(100), dec!(100), PairClass::B, false, true), // a $0.10 partial is under $10
            (dec!(0.001), dec!(50), dec!(100), dec!(20), PairClass::C, false, false), // the whole quote is under it
            (dec!(0), dec!(10), dec!(100), dec!(100), PairClass::D, false, false),
            (dec!(0.1), dec!(10), dec!(0), dec!(100), PairClass::D, false, false),
        ] {
            let c = classify(&spec(step, min, dec!(0.001)), px, notional).class;
            assert_eq!((c, is_eligible(c, StrictEveryFillMustBeHedgeable), is_eligible(c, AccumulateSubMin)), (class, strict, accumulate));
        }
    }

}
