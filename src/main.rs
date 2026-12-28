mod backfill;
mod config;
mod gui;
mod live;
mod s3;
mod store;
mod trade;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use std::{io::IsTerminal, path::PathBuf, sync::Arc};

/// Collects Hyperliquid trades into HDF5 files.
#[derive(Parser)]
struct Cli {
    #[arg(long, global = true, default_value = "config.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show how much `backfill` would download, and roughly what it costs
    Estimate,
    /// Fetch the missing history from S3, then exit
    Backfill,
    /// Append current trades from the Hyperliquid API until stopped
    Daemon,
    /// `backfill`, followed by `daemon`
    Run,
    /// Summarise the stored data
    Info,
    /// Serve a candlestick page for checking the stored data, on localhost only
    Gui {
        #[arg(long, default_value_t = 8088)]
        port: u16,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "warn,hypertrade=info".into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).with_ansi(std::io::stderr().is_terminal()).init();

    let cli = Cli::parse();
    let cfg = config::Config::load(&cli.config)?;
    let store = Arc::new(store::Store::new(&cfg.data_dir)?);
    if let Command::Info = cli.command {
        return info(&cfg, &store);
    }
    if let Command::Gui { port } = cli.command {
        return gui::run(cfg, store, port).await;
    }
    if let Command::Daemon = cli.command {
        return live::run(cfg, store).await;
    }

    let archive = s3::Archive::new(cfg.cache_dir.clone()).await;
    match cli.command {
        Command::Info | Command::Daemon | Command::Gui { .. } => unreachable!(),
        Command::Estimate => estimate(&cfg, &store, &archive).await,
        Command::Backfill => run_backfill(&cfg, &store, &archive).await,
        Command::Run => {
            run_backfill(&cfg, &store, &archive).await?;
            live::run(cfg, store).await
        }
    }
}

async fn run_backfill(
    cfg: &config::Config,
    store: &Arc<store::Store>,
    archive: &s3::Archive,
) -> Result<()> {
    // Downloads cost money: catch misspelt coins first.
    let http = reqwest::Client::new();
    for coin in &cfg.coins {
        live::check_coin(&http, coin)
            .await
            .with_context(|| format!("checking that coin {coin:?} exists"))?;
    }
    let absent = backfill::fill(cfg, store, archive).await?;
    if absent.is_empty() {
        tracing::info!("history is complete");
    } else {
        let hours: Vec<_> = absent.iter().map(|h| backfill::fmt_hour(*h)).collect();
        tracing::warn!(
            "{} hours are not in S3 (the latest ones appear with a delay; \
             run `backfill` again later): {}",
            hours.len(),
            hours.join(", ")
        );
    }
    Ok(())
}

async fn estimate(cfg: &config::Config, store: &store::Store, archive: &s3::Archive) -> Result<()> {
    /// AWS list price for ap-northeast-1 to the internet, first 10 TB per month.
    const USD_PER_GB: f64 = 0.114;
    let todo = backfill::missing(cfg, store)?;
    let sizes = archive.sizes(backfill::window(cfg.days)).await?;
    let bytes: u64 = todo.keys().filter_map(|h| sizes.get(h)).sum();
    let found = todo.keys().filter(|h| sizes.contains_key(h)).count();
    let gb = bytes as f64 / 1e9;
    println!("{} hours missing locally, {found} of them available in S3", todo.len());
    println!(
        "{gb:.1} GB to download, up to ${:.2} at ${USD_PER_GB}/GB (before any AWS free allowance)",
        gb * USD_PER_GB
    );
    Ok(())
}

fn info(cfg: &config::Config, store: &store::Store) -> Result<()> {
    let window = backfill::window(cfg.days);
    let time = |t: &Option<trade::Trade>| {
        t.as_ref()
            .and_then(|t| chrono::DateTime::from_timestamp_millis(t.time_ms))
            .map_or("-".into(), |t| t.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
    };
    for coin in &cfg.coins {
        let s = store.summary(coin)?;
        let covered = window.clone().filter(|h| s.covered.contains(h)).count();
        println!("{coin}: {}", store.path(coin).display());
        println!("  trades    {}", s.rows);
        println!("  first     {}", time(&s.first));
        println!("  last      {}", time(&s.last));
        println!("  complete  {covered} of the last {} hours", window.end - window.start);
    }
    Ok(())
}
