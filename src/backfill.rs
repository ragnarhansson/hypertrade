//! Fills every hour of the history window that isn't known to be complete.

use crate::{config::Config, s3::Archive, store::Store, trade::HOUR_MS};
use anyhow::Result;
use chrono::Utc;
use futures_util::{StreamExt, TryStreamExt, stream};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

/// How long after its end an hour is first looked for in S3. Also gives a
/// running daemon time to mark hours it recorded completely.
const SETTLE_MS: i64 = 10 * 60_000;

/// The last `days` days of finished hours.
pub fn window(days: u32) -> Range<i64> {
    let end = (Utc::now().timestamp_millis() - SETTLE_MS).div_euclid(HOUR_MS);
    end - i64::from(days) * 24..end
}

/// Hours to fetch, each with the coins that need it.
pub fn missing(cfg: &Config, store: &Store) -> Result<BTreeMap<i64, Vec<String>>> {
    let mut todo: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    for coin in &cfg.coins {
        let covered = store.summary(coin)?.covered;
        for hour in window(cfg.days).filter(|h| !covered.contains(h)) {
            todo.entry(hour).or_default().push(coin.clone());
        }
    }
    Ok(todo)
}

/// Fetches all missing hours, saving each as it completes, so an interrupted
/// run resumes where it stopped. Returns the hours S3 doesn't have.
pub async fn fill(cfg: &Config, store: &Arc<Store>, archive: &Archive) -> Result<Vec<i64>> {
    let todo = missing(cfg, store)?;
    let total = todo.len();
    if total == 0 {
        return Ok(Vec::new());
    }
    tracing::info!("{total} hours to fetch from S3");
    let mut results = stream::iter(todo)
        .map(|(hour, coins)| async move { Ok((hour, archive.fetch_hour(hour, coins).await?)) })
        // In order, so that each merge only touches the end of the file.
        .buffered(cfg.concurrency);

    let mut absent = Vec::new();
    let mut done = 0;
    while let Some((hour, found)) = results.try_next().await.map_err(|e: anyhow::Error| e)? {
        done += 1;
        let Some(by_coin) = found else {
            absent.push(hour);
            continue;
        };
        let store = store.clone();
        let added = tokio::task::spawn_blocking(move || -> Result<usize> {
            let mut added = 0;
            for (coin, trades) in by_coin {
                added += store.merge(&coin, trades, &[hour])?;
            }
            Ok(added)
        })
        .await??;
        tracing::info!("[{done}/{total}] {}: {added} new trades", fmt_hour(hour));
    }
    Ok(absent)
}

pub fn fmt_hour(hour: i64) -> String {
    chrono::DateTime::from_timestamp(hour * 3600, 0)
        .map(|t| t.format("%Y-%m-%d %H:00").to_string())
        .unwrap_or_default()
}
