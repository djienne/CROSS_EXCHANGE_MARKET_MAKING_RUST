//! `screener`: which Aster/Lighter/Hyperliquid pairs suit the bot's taker-taker and
//! XEMM strategies? `collect` records the moments that matter from public feeds; `report` scores
//! them with simplified bot-derived rules. Public data only, no credentials, no orders.

mod book;
mod collect;
mod config;
mod feeds;
mod hyperliquid;
mod raw;
mod report;
mod store;
mod universe;

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(about = "Ranks Aster/Lighter/Hyperliquid pairs for the bot's taker-taker and XEMM strategies")]
struct Cli {
    #[arg(long, default_value = "screener.toml")]
    config: PathBuf,
    /// Coins to follow whatever their volume or rank, those a bot trades: CASHCAT,HYPE.
    #[arg(long, global = true, value_delimiter = ',')]
    always: Vec<String>,
    /// Overrides a setting of the config file: --set report.clip_usd=20 (repeatable).
    #[arg(long, global = true)]
    set: Vec<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List today's pairs and the name matches whose prices disagree.
    Universe,
    /// Record the pairs' public feeds into `out` until SIGINT/SIGTERM.
    Collect {
        #[arg(long, default_value = "data")]
        out: PathBuf,
    },
    /// Run raw books through the recorder: past days under this version's rules.
    Backfill(raw::Args),
    /// Rank the pairs from the data in `data`.
    Report(report::Args),
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let terminal = std::io::IsTerminal::is_terminal(&std::io::stdout());
    tracing_subscriber::fmt().with_env_filter(filter).with_target(false).with_ansi(terminal).init();
    let cli = Cli::parse();
    let mut cfg = config::Config::load(&cli.config, &cli.set)?;
    cfg.collect.always.extend(cli.always);
    match cli.command {
        Command::Universe => {
            let (pairs, mismatched) = universe::discover(&cfg.collect).await?;
            println!("{:<22} {:<16} {:<16} {:>8} {:>6} {:>6} {:>12} {:>12}", "pair", "left", "right", "scale", "fee0", "fee1", "left $24h", "right $24h");
            let tier = cfg.report.lighter()?;
            for p in &pairs {
                println!("{:<22} {:<16} {:<16} {:>8} {:>6} {:>6} {:>12.0} {:>12.0}",
                    p.name, p.left.symbol, p.right.symbol, p.scale,
                    cfg.report.costs(&p.left, tier).taker_bps, cfg.report.costs(&p.right, tier).taker_bps,
                    p.left.volume_usd, p.right.volume_usd);
            }
            println!("{} pairs; same name, different price (skipped): {mismatched:?}", pairs.len());
        }
        Command::Collect { out } => collect::run(cfg, out, stop_on_signals()).await?,
        Command::Backfill(args) => raw::backfill(&cfg, &args)?,
        Command::Report(args) => report::run(&cfg.report, &args)?,
    }
    Ok(())
}

fn stop_on_signals() -> CancellationToken {
    let stop = CancellationToken::new();
    let token = stop.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("stopping");
        token.cancel();
    });
    stop
}
