//! The funding guard of a Lighter/Hyperliquid pair (`[taker.arb] funding_guard`): a pair that pays
//! funding must earn it back to grow, and closes once waiting costs more than leaving.
//!
//! The forecast is the last 24 h: over 78 coins and 38 days (to 2026-12-26) the 72 h after them
//! paid 1.2x as much, in the same direction 85-92% of the time past 5 bps. Counting 1x of it, the
//! guard gained $5.5 over 71 coins in 33 days of paper trading (25 coins better, 18 worse).

use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::time::Instant;
use tracing::{info, warn};

use super::arb::Direction;
use super::markets::MarketSpec;
use crate::hyperliquid::client::{info as hyperliquid_info, MAINNET};

/// Real rates in a dry run too, whose venues are simulated.
const LIGHTER: &str = "https://mainnet.zklighter.elliot.ai";
/// Both venues settle hourly.
const POLL: Duration = Duration::from_secs(600);
const DAY_S: i64 = 86_400;
/// Older rates forecast nothing: the bot then trades as without the guard.
const MAX_AGE_S: i64 = 7_200;

/// Bps a pair long Lighter and short Hyperliquid received over the last 24 h, once known.
pub(super) struct Funding(watch::Receiver<Option<(Instant, Decimal)>>);

impl Funding {
    /// Follows `spec`'s rates until dropped.
    pub fn follow(spec: &MarketSpec) -> Self {
        let (tx, rx) = watch::channel(None);
        let (market, coin, lighter_id) = (spec.market_id.clone(), spec.lighter_symbol.clone(), spec.first_market_index);
        tokio::spawn(async move {
            let http = reqwest::Client::new();
            loop {
                match fetch(&http, &coin, lighter_id).await {
                    Ok(Some(net)) => {
                        info!("funding guard: market={market} long Lighter / short Hyperliquid received {net}bps in 24 h");
                        tx.send_replace(Some((Instant::now(), net)));
                    }
                    Ok(None) => warn!("funding guard: market={market} rates missing or old"),
                    Err(e) => warn!("funding guard: market={market} rates unread: {e:#}"),
                }
                tokio::select! {
                    _ = tx.closed() => return,
                    _ = tokio::time::sleep(POLL) => {}
                }
            }
        });
        Self(rx)
    }

    /// The bps a pair opened by `direction` is about to pay; zero if it receives, or if unknown.
    pub fn cost_bps(&self, direction: Direction) -> Decimal {
        let known = self.0.borrow().filter(|(at, _)| at.elapsed() < Duration::from_secs(MAX_AGE_S as u64));
        known.map_or(Decimal::ZERO, |(_, net)| cost_bps(net, direction))
    }
}

fn cost_bps(net_long_lighter: Decimal, direction: Direction) -> Decimal {
    match direction {
        Direction::SellLighterBuyAster => -net_long_lighter,
        Direction::SellAsterBuyLighter => net_long_lighter,
    }
    .max(Decimal::ZERO)
}

async fn fetch(http: &reqwest::Client, coin: &str, lighter_id: u32) -> Result<Option<Decimal>> {
    let now = Utc::now().timestamp();
    let url = format!("{LIGHTER}/api/v1/fundings?market_id={lighter_id}&resolution=1h&start_timestamp={}&end_timestamp={now}&count_back=0", now - DAY_S);
    let body = json!({"type": "fundingHistory", "coin": coin, "startTime": (now - DAY_S) * 1_000});
    let (lighter, hyperliquid) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::try_join!(
            async { anyhow::Ok(http.get(url).send().await?.error_for_status()?.json::<Value>().await?) },
            hyperliquid_info(http, MAINNET, body),
        )
    })
    .await??;
    Ok(net_24h_bps(&lighter["fundings"], &hyperliquid, now))
}

/// The two venues' hourly rows as bps received long Lighter and short Hyperliquid over the 24 h to
/// `now` (s). None unless each has 20 of the 24 hours and one under `MAX_AGE_S` old.
fn net_24h_bps(lighter: &Value, hyperliquid: &Value, now: i64) -> Option<Decimal> {
    let number = |v: &Value| v.as_str()?.parse::<f64>().ok();
    let day = |rows: &Value, row: &dyn Fn(&Value) -> Option<(i64, f64)>| {
        let rates: Vec<(i64, f64)> = rows.as_array()?.iter().filter_map(row).filter(|(t, _)| *t > now - DAY_S).collect();
        let newest = rates.iter().map(|r| r.0).max()?;
        (rates.len() >= 20 && now - newest < MAX_AGE_S).then(|| rates.iter().map(|r| r.1).sum::<f64>())
    };
    // What longs paid. Lighter: percent, unsigned, `direction` the side that pays.
    let lighter = day(lighter, &|r| {
        let sign = match r["direction"].as_str()? { "long" => 1.0, "short" => -1.0, _ => return None };
        Some((r["timestamp"].as_i64()?, sign * number(&r["rate"])? / 100.0))
    })?;
    // Hyperliquid: a signed fraction.
    let hyperliquid = day(hyperliquid, &|r| Some((r["time"].as_i64()? / 1_000, number(&r["fundingRate"])?)))?;
    Decimal::try_from((hyperliquid - lighter) * 1e4).ok().map(|bps| bps.round_dp(2))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    const NOW: i64 = 1_798_331_373;

    /// `n` hourly rows a venue, the last at 1798329600 (2026-12-27 00:00 UTC), as each API writes them.
    fn rows(n: i64, rate: &str, direction: &str, funding_rate: &str) -> (Value, Value) {
        let at = |i: i64| 1_798_329_600 - 3_600 * i;
        ((0..n).map(|i| json!({"timestamp": at(i), "value": "0.00000058", "rate": rate, "direction": direction})).collect(),
         (0..n).map(|i| json!({"coin": "CASHCAT", "fundingRate": funding_rate, "premium": "0", "time": at(i) * 1_000 + 37})).collect())
    }

    #[test]
    fn a_day_of_rates_nets_to_the_signed_bps_each_side_pays() {
        // Lighter longs pay 0.01% an hour, Hyperliquid longs 0.00005: 24 h of 1 bp and of 0.5 bp.
        let (l, h) = rows(26, "0.0100", "long", "0.00005");
        let net = net_24h_bps(&l, &h, NOW).unwrap();
        assert_eq!(net, dec!(-12), "long Lighter pays 24 and its short receives 12");
        assert_eq!(cost_bps(net, Direction::SellLighterBuyAster), dec!(12), "buying Lighter opens the side that pays");
        assert_eq!(cost_bps(net, Direction::SellAsterBuyLighter), dec!(0), "the other side receives: no cost, no bonus");
        // Lighter shorts pay, Hyperliquid shorts pay.
        let (l, h) = rows(26, "0.0100", "short", "-0.00005");
        assert_eq!(net_24h_bps(&l, &h, NOW), Some(dec!(12)));
    }

    #[test]
    fn missing_or_old_rates_are_unknown() {
        let (l, h) = rows(19, "0.0100", "long", "0.00005");
        assert_eq!(net_24h_bps(&l, &h, NOW), None, "19 of 24 hours");
        let (l, h) = rows(26, "0.0100", "long", "0.00005");
        assert_eq!(net_24h_bps(&l, &json!([]), NOW), None, "one venue alone is not a net");
        assert!(net_24h_bps(&l, &h, NOW + 5_000).is_some());
        assert_eq!(net_24h_bps(&l, &h, NOW + 7_200), None, "the newest is over two hours old");
    }
}
