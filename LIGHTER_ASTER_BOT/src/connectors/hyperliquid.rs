//! Hyperliquid public books: fast `l2Book` supplies five levels, `bbo` supplies changed tops, and
//! two more `l2Book` in price buckets the depth behind the five (the SCREENER records the same).
//! Each occupies its own hedge cell slot; a thin BBO requires fresh L2 depth.
//! Shared subscriptions are also used by the taker and dry run; cadence measurements are in the screener README.

use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::time::{interval, sleep, sleep_until};
use tokio_tungstenite::tungstenite::protocol::Message;
use tracing::warn;

use super::Tap;
use crate::book::PriceLevel;

/// Hyperliquid closes a connection that sent nothing for 60 s; its ping is an app message.
const PING_EVERY: Duration = Duration::from_secs(20);
/// A pong is due every 20 s, so 30 s without any frame means a dead socket.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// A connection that stayed up this long resets the reconnect backoff.
const HEALTHY_AFTER: Duration = Duration::from_secs(60);
/// Buckets this much older than the full book, ms, are no depth: every book comes ~0.54 s apart.
const DEPTH_KEPT_MS: i64 = 2_000;

/// The last books in price buckets of 4 and 3 digits (`nSigFigs`): their times, bids and asks.
type Buckets = [(i64, [Vec<PriceLevel>; 2]); 2];

/// The websocket of the REST origin `rest_base`.
pub fn ws_url(rest_base: &str) -> String {
    // Only redirect the real public feed. Simulated venue URLs must stay local
    // to each dry run, and account/order REST calls still use rest_base.
    if rest_base.trim_end_matches('/') == "https://api.hyperliquid.xyz" {
        if let Ok(url) = std::env::var("HL_PUBLIC_WS") { return url; }
    }
    format!("{}/ws", rest_base.trim_end_matches('/').replacen("http", "ws", 1))
}

#[derive(Deserialize)]
struct Level {
    px: Decimal,
    sz: Decimal,
}

#[derive(Deserialize)]
#[serde(tag = "channel", content = "data")]
enum Frame {
    #[serde(rename = "l2Book")]
    L2 { time: i64, levels: [Vec<Level>; 2], spread: Option<serde::de::IgnoredAny> },
    #[serde(rename = "bbo")]
    Bbo { time: i64, bbo: [Option<Level>; 2] },
}

/// The market-data subscriptions for `coin`, `l2Book` in its fast mode.
pub fn subscriptions(coin: &str) -> [serde_json::Value; 2] {
    [serde_json::json!({"type": "l2Book", "coin": coin, "fast": true}), serde_json::json!({"type": "bbo", "coin": coin})]
}

/// Runs until aborted, reconnecting; honors the watchdog's reconnect signal.
pub async fn run_with_tap(ws_url: String, coin: String, tap: Tap) {
    let mut backoff = 1u64;
    loop {
        let started = Instant::now();
        if let Err(e) = stream_once(&ws_url, &coin, &tap).await {
            warn!("[HYPERLIQUID {coin}] {e:#}");
        }
        // Known down until the next connect's first book.
        tap.mark_stream_down();
        if started.elapsed() >= HEALTHY_AFTER {
            backoff = 1;
        }
        sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(30);
    }
}

async fn stream_once(url: &str, coin: &str, tap: &Tap) -> Result<()> {
    let ws = super::connect_guarded(url).await.context("connect Hyperliquid ws")?;
    let (mut write, mut read) = ws.split();
    // The dry run and the tape follow the full book only: its simulated fills know five levels.
    let buckets = [4, 3].map(|digits| serde_json::json!({"type": "l2Book", "coin": coin, "fast": true, "nSigFigs": digits}));
    for subscription in subscriptions(coin).into_iter().chain(buckets) {
        let subscribe = serde_json::json!({"method": "subscribe", "subscription": subscription});
        super::send_guarded(&mut write, Message::Text(subscribe.to_string().into())).await?;
    }
    let mut buckets = Buckets::default();
    let mut ping = interval(PING_EVERY);
    let mut deadline = tokio::time::Instant::now() + IDLE_TIMEOUT;
    loop {
        tokio::select! {
            msg = read.next() => {
                match msg.context("the server closed the stream")?? {
                    Message::Text(text) => handle(&text, &mut buckets, tap),
                    Message::Ping(p) => super::send_guarded(&mut write, Message::Pong(p)).await?,
                    Message::Close(_) => bail!("the server closed the stream"),
                    _ => {}
                }
                deadline = tokio::time::Instant::now() + IDLE_TIMEOUT;
                tap.touch();
            }
            _ = ping.tick() => super::send_guarded(&mut write, Message::Text(r#"{"method":"ping"}"#.into())).await?,
            _ = sleep_until(deadline) => bail!("no frame for {} s", IDLE_TIMEOUT.as_secs()),
            _ = tap.wait_reconnect() => bail!("watchdog forced reconnect"),
        }
    }
}

/// The book in `text`, its time and whether it is a `bbo`; the full one with the depth the buckets
/// hold behind its levels. A book in buckets is only kept, for the next full one.
fn parse(text: &str, buckets: &mut Buckets) -> Option<(i64, [Vec<PriceLevel>; 2], bool)> {
    match serde_json::from_str::<Frame>(text) {
        // Only a book in buckets has a `spread`.
        Ok(Frame::L2 { time, levels: sides, spread: Some(_) }) => {
            let sides = sides.map(levels);
            let digits = |l: &PriceLevel| l.0.mantissa().to_string().trim_end_matches('0').len();
            let widest = sides.iter().flatten().map(digits).max().unwrap_or(0) <= 3;
            buckets[widest as usize] = (time, sides);
            None
        }
        Ok(Frame::L2 { time, levels: sides, .. }) => {
            let [mut bids, mut asks] = sides.map(levels);
            for (_, [b, a]) in buckets.iter().filter(|b| time - b.0 <= DEPTH_KEPT_MS) {
                extend(&mut bids, b, |px, last| px < last);
                extend(&mut asks, a, |px, last| px > last);
            }
            Some((time, [bids, asks], false))
        }
        Ok(Frame::Bbo { time, bbo: [bid, ask] }) => Some((time, [levels(bid), levels(ask)], true)),
        Err(_) => None, // pong, subscriptionResponse
    }
}

/// Adds to a side's levels, best first, what the buckets hold past the last one. A bucket holds
/// every order from the one before down to its own price, so its running total there is the book's.
fn extend(levels: &mut Vec<PriceLevel>, buckets: &[PriceLevel], past: fn(Decimal, Decimal) -> bool) {
    let Some(&(last, _)) = levels.last() else { return };
    let (mut held, mut total) = (levels.iter().map(|l| l.1).sum::<Decimal>(), Decimal::ZERO);
    for &(px, qty) in buckets {
        total += qty;
        if past(px, last) && total > held {
            levels.push((px, total - held));
            held = total;
        }
    }
}

fn handle(text: &str, buckets: &mut Buckets, tap: &Tap) {
    let Some((time, [bids, asks], bbo)) = parse(text, buckets) else { return };
    let Some(exch_ts) = DateTime::<Utc>::from_timestamp_millis(time) else { return };
    if crate::hot_types::source_age_at_receive_ms(time, Utc::now().timestamp_millis()) == i64::MAX {
        tap.mark_stream_down();
        return;
    }
    // Checked before any publish: a hot-only publish latches a guard that only the full one clears.
    if bids.is_empty() || asks.is_empty() || bids[0].0 >= asks[0].0 {
        return;
    }
    let hot = tap.hot_book_from_levels(&bids, &asks, exch_ts);
    if bbo {
        if let Some((h, _)) = hot.as_ref() {
            tap.publish_bbo_hot_only(*h, exch_ts);
        }
        tap.publish_bbo_prebuilt(bids[0], asks[0], exch_ts, hot);
    } else {
        if let Some((h, _)) = hot.as_ref() {
            tap.publish_hot_only(*h, exch_ts);
        }
        tap.publish_prebuilt(&bids, &asks, exch_ts, hot);
    }
}

fn levels(rows: impl IntoIterator<Item = Level>) -> Vec<PriceLevel> {
    rows.into_iter().filter(|l| l.px > Decimal::ZERO && l.sz > Decimal::ZERO).map(|l| (l.px, l.sz)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// The SCREENER's own case (`coarser_books_add_only_what_lies_past_the_full_ones_levels`): both
    /// must read the same depth from the same frames.
    #[test]
    fn buckets_add_only_what_lies_past_the_full_books_levels() {
        let mut buckets = Buckets::default();
        let rows = |r: &[(&str, u32)]| r.iter().map(|(px, sz)| format!(r#"{{"px":"{px}","sz":"{sz}","n":1}}"#)).collect::<Vec<_>>().join(",");
        let book = |time: i64, spread: &str, bids: &[(&str, u32)], asks: &[(&str, u32)]| {
            format!(r#"{{"channel":"l2Book","data":{{"coin":"X","time":{time},{spread}"levels":[[{}],[{}]]}}}}"#, rows(bids), rows(asks))
        };
        let spread = r#""spread":"0.0005","#;
        assert!(parse(&book(990, spread, &[("1.23", 7), ("1.22", 8), ("1.21", 16)], &[("1.24", 7), ("1.25", 8)]), &mut buckets).is_none());
        assert!(parse(&book(1000, spread, &[("1.234", 1), ("1.233", 6), ("1.229", 8)], &[("1.236", 3), ("1.237", 1)]), &mut buckets).is_none());
        let full = |time: i64| book(time, "", &[("1.2345", 1), ("1.2338", 2)], &[("1.2351", 1), ("1.2359", 2)]);
        let (time, sides, bbo) = parse(&full(1000), &mut buckets).unwrap();
        assert_eq!((time, bbo), (1000, false));
        assert_eq!(sides, [
            vec![(dec!(1.2345), dec!(1)), (dec!(1.2338), dec!(2)), (dec!(1.233), dec!(4)), (dec!(1.229), dec!(8)), (dec!(1.21), dec!(16))],
            vec![(dec!(1.2351), dec!(1)), (dec!(1.2359), dec!(2)), (dec!(1.237), dec!(1)), (dec!(1.24), dec!(3)), (dec!(1.25), dec!(8))],
        ]);
        assert_eq!(parse(&full(3001), &mut buckets).unwrap().1[0].len(), 2, "buckets over 2 s older are no depth");
    }
}
