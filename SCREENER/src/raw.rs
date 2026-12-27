//! `backfill`: runs raw books already on disk through the recorder. They are the bot's HYPE tapes
//! (LIGHTER_ASTER_BOT/src/dryrun/tape.rs: `<arrival us>\t<kind>\t<frame as received>`), whose days a
//! dry run traded too: the check of the whole screener against what a bot did (README.md).

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use anyhow::{Context, Result};

use crate::collect::{deliver, header, routing, Collector, Event, Leg, Lighter, Recording};
use crate::config::Config;
use crate::store;
use crate::universe::{Market, Pair, Venue};

#[derive(clap::Args)]
pub struct Args {
    /// Raw files (or the bot's tapes), in time order.
    #[arg(required = true)]
    files: Vec<PathBuf>,
    /// The coins to take from them, each with its Lighter market id: HYPE=24 (repeatable).
    #[arg(long, required = true)]
    coin: Vec<String>,
    #[arg(long)]
    out: PathBuf,
}

pub fn backfill(cfg: &Config, args: &Args) -> Result<()> {
    let pairs = args.coin.iter().map(|c| {
        let (coin, id) = c.split_once('=').with_context(|| format!("--coin {c}: not COIN=ID"))?;
        let market = |venue, id| Market { venue, symbol: coin.into(), id, subtypes: vec![], volume_usd: 0.0 };
        Ok(Pair { name: format!("L-H:{coin}"), left: market(Venue::Lighter, Some(id.parse()?)), right: market(Venue::Hyperliquid, None), scale: 1.0 })
    }).collect::<Result<Vec<_>>>()?;
    let rec = Recording::new(&cfg.report, &pairs);
    let (markets, destinations) = routing(&pairs);
    let lighter_index: HashMap<u32, usize> = markets.iter().enumerate().filter_map(|(i, m)| Some((m.id?, i))).collect();
    let hl_index: HashMap<String, usize> = markets.iter().enumerate().filter(|(_, m)| m.venue == Venue::Hyperliquid).map(|(i, m)| (m.symbol.clone(), i)).collect();
    let (mut lighter, mut hl) = (Lighter::default(), crate::hyperliquid::Feed::default());
    let mut collector = None;
    std::fs::create_dir_all(&args.out)?;
    let mut errors = BTreeMap::<&str, u64>::new();
    let last = args.files.len() - 1;
    for (i, file) in args.files.iter().enumerate() {
        let name = file.file_name().unwrap_or_default().to_string_lossy().chars().take(18).collect::<String>();
        let path = args.out.join(format!("{name}.screen.zst"));
        let (mut buffer, mut packer) = (Vec::new(), store::Packer::default());
        header(cfg, &rec, &pairs)?.iter().for_each(|line| store::push(&mut buffer, line));
        let mut now = 0;
        store::each(file, |line| {
            let mut f = line.splitn(3, '\t');
            let (Some(us), Some(kind @ ("L" | "H" | "L-" | "H-")), Some(text)) = (f.next(), f.next(), f.next()) else { return Ok(()) };
            now = us.parse::<i64>()? / 1_000;
            let collector = collector.get_or_insert_with(|| Collector::new(&rec, &pairs, now));
            let mut out = |line: String| packer.push(&mut buffer, &line);
            for event in hl.expire(now) { deliver(collector, now, event, &destinations, &mut out); }
            let events = match kind {
                "L" => lighter.events(text, &lighter_index),
                "H" => hl.events(text, &hl_index, now),
                _ => Err(anyhow::anyhow!("closed")),
            };
            match events {
                Ok(events) => events.into_iter().for_each(|e| deliver(collector, now, e, &destinations, &mut out)),
                Err(_) => {
                    *errors.entry(if kind.starts_with('L') { "Lighter" } else { "Hyperliquid" }).or_default() += 1;
                    let venue = if kind.starts_with('L') { Venue::Lighter } else { hl.reset(); Venue::Hyperliquid };
                    for pair in (0..markets.len()).filter(|&m| markets[m].venue == venue) {
                        lighter.reset(pair);
                        deliver(collector, now, Event::Book { pair, venue: Leg::Left, bbo: Default::default(), stamp: 0 }, &destinations, &mut out);
                    }
                }
            }
            if buffer.len() >= store::MAX_BUFFER { store::flush(&path, &mut buffer)?; }
            Ok(())
        })?;
        if let Some(c) = collector.as_mut().filter(|_| i == last) { c.finish(now, &mut |line| packer.push(&mut buffer, &line)); }
        store::flush(&path, &mut buffer)?;
        tracing::info!("{} -> {}; connections ended or frames lost so far: {errors:?}", file.display(), path.display());
    }
    Ok(())
}
