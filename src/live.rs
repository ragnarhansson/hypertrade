//! The daemon: streams current trades from the websocket API into HDF5.
//!
//! Uses only the Hyperliquid API, never S3. An hour that was streamed without
//! interruption is marked complete. Hours with an outage are left unmarked, so
//! that a later `backfill` knows to fetch them.

use crate::{
    backfill,
    config::Config,
    store::Store,
    trade::{ApiTrade, HOUR_MS, Trade},
};
use anyhow::{Context, Result, bail};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const API_URL: &str = "https://api.hyperliquid.xyz/info";
const WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
const PING_EVERY: Duration = Duration::from_secs(20);
/// Pings are answered, so silence for this long means a dead connection.
const STALE_AFTER: Duration = Duration::from_secs(60);
/// Allowance for late messages and clock skew when judging an hour complete.
const MARGIN_MS: i64 = 60_000;

#[derive(Default)]
struct CoinState {
    /// Received but not yet written.
    pending: Vec<Trade>,
    /// Newest trade received.
    last: Option<(i64, u64)>,
    /// Every trade since this time was received. None while disconnected or
    /// until it has been checked that a reconnect missed nothing.
    since: Option<i64>,
    /// Hours before this one have been dealt with.
    next_hour: i64,
}

impl CoinState {
    fn receive(&mut self, trades: Vec<Trade>) {
        if let Some(t) = trades.iter().max_by_key(|t| t.time_ms)
            && self.last.is_none_or(|(time, _)| t.time_ms >= time)
        {
            self.last = Some(t.key());
        }
        self.pending.extend(trades);
    }

    /// Hours that were streamed from start to end.
    fn complete_hours(&self, now: i64) -> Vec<i64> {
        let Some(since) = self.since else {
            return Vec::new();
        };
        let first = (since + HOUR_MS - 1).div_euclid(HOUR_MS).max(self.next_hour);
        (first..(now - MARGIN_MS).div_euclid(HOUR_MS)).collect()
    }
}

#[derive(Deserialize)]
struct WsMessage {
    channel: String,
    #[serde(default)]
    data: serde_json::Value,
}

/// Fails if the API doesn't know the coin.
pub async fn check_coin(http: &reqwest::Client, coin: &str) -> Result<()> {
    let resp = http
        .post(API_URL)
        .json(&json!({"type": "recentTrades", "coin": coin}))
        .timeout(Duration::from_secs(10))
        .send()
        .await?
        .error_for_status()?;
    resp.json::<Vec<ApiTrade>>().await?;
    Ok(())
}

pub async fn run(cfg: Config, store: Arc<Store>) -> Result<()> {
    let mut state: HashMap<String, CoinState> =
        cfg.coins.iter().map(|c| (c.clone(), CoinState::default())).collect();

    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut stop = std::pin::pin!(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    });

    let mut backoff = 1;
    loop {
        let started = Instant::now();
        // Streaming is only ever interrupted at an await point between complete
        // state changes, and flush() tolerates being cancelled.
        let ended = tokio::select! {
            r = stream(&cfg, &store, &mut state) => r,
            _ = &mut stop => break,
        };
        if let Err(e) = ended {
            tracing::warn!("websocket: {e:#}");
        }
        if started.elapsed() > Duration::from_secs(60) {
            backoff = 1;
        }
        tracing::info!("reconnecting in {backoff}s");
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(backoff)) => {}
            _ = &mut stop => break,
        }
        backoff = (backoff * 2).min(60);
    }
    tracing::info!("shutting down");
    flush(&store, &mut state).await
}

/// Runs one websocket connection until it fails.
async fn stream(
    cfg: &Config,
    store: &Arc<Store>,
    state: &mut HashMap<String, CoinState>,
) -> Result<()> {
    // What to look for to prove that nothing was missed since the last connection.
    let mut resume: HashMap<String, (Option<i64>, Option<(i64, u64)>)> =
        state.iter_mut().map(|(c, s)| (c.clone(), (s.since.take(), s.last))).collect();

    // The override is for testing against a local relay.
    let url = std::env::var("HYPERTRADE_WS_URL").unwrap_or_else(|_| WS_URL.into());
    let (ws, _) = timeout(Duration::from_secs(20), connect_async(url)).await??;
    let (mut tx, mut rx) = ws.split();
    for coin in &cfg.coins {
        let sub = json!({"method": "subscribe", "subscription": {"type": "trades", "coin": coin}});
        tx.send(Message::text(sub.to_string())).await?;
    }
    tracing::info!("connected, subscribing to {}", cfg.coins.join(", "));

    let mut ping = interval(PING_EVERY);
    let mut flush_tick = interval(Duration::from_secs(cfg.flush_secs));
    flush_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut heard = Instant::now();
    loop {
        let msg = tokio::select! {
            msg = rx.next() => msg.context("connection closed")??,
            _ = ping.tick() => {
                if heard.elapsed() > STALE_AFTER {
                    bail!("nothing received for {STALE_AFTER:?}");
                }
                tx.send(Message::text(r#"{"method":"ping"}"#)).await?;
                continue;
            }
            _ = flush_tick.tick() => {
                if let Err(e) = flush(store, state).await {
                    // E.g. another program has the file open. Nothing is lost.
                    tracing::warn!("write failed, will retry: {e:#}");
                }
                continue;
            }
        };
        heard = Instant::now();
        let text = match msg {
            Message::Text(text) => text,
            Message::Close(frame) => bail!("closed by server: {frame:?}"),
            _ => continue,
        };
        // Not JSON: the greeting "Websocket connection established."
        let Ok(msg) = serde_json::from_str::<WsMessage>(&text) else {
            tracing::debug!("ignoring {text}");
            continue;
        };
        match msg.channel.as_str() {
            "trades" => {
                let trades: Vec<ApiTrade> = serde_json::from_value(msg.data)?;
                // The first message after subscribing is a snapshot of the latest
                // trades. If it reaches back to the last one we have, nothing was missed.
                if let Some(first) = trades.first()
                    && let Some((Some(since), Some(last))) = resume.remove(&first.coin)
                    && let Some(s) = state.get_mut(&first.coin)
                {
                    if trades.iter().any(|t| (t.time, t.tid) == last) {
                        s.since = Some(since);
                        tracing::info!("{}: resumed, no trades missed", first.coin);
                    } else {
                        tracing::warn!("{}: trades missed; `hypertrade backfill` can fetch them later", first.coin);
                    }
                }
                for t in &trades {
                    if let Some(s) = state.get_mut(&t.coin) {
                        s.receive(vec![Trade::try_from(t)?]);
                    }
                }
            }
            "subscriptionResponse" => {
                let coin = msg.data["subscription"]["coin"].as_str().unwrap_or_default();
                if let Some(s) = state.get_mut(coin) {
                    s.since = Some(Utc::now().timestamp_millis());
                    tracing::info!("{coin}: subscribed");
                }
            }
            "error" => tracing::error!("server: {}", msg.data),
            _ => {}
        }
    }
}

/// Writes pending trades and marks completed hours.
///
/// State is only updated after a successful write. If cancelled or failed,
/// the same trades are written again later, which merge() deduplicates.
async fn flush(store: &Arc<Store>, state: &mut HashMap<String, CoinState>) -> Result<()> {
    let now = Utc::now().timestamp_millis();
    let mut result = Ok(());
    for (coin, s) in state.iter_mut() {
        let hours = s.complete_hours(now);
        if s.pending.is_empty() && hours.is_empty() {
            continue;
        }
        let (store, name, trades, done) =
            (store.clone(), coin.clone(), s.pending.clone(), hours.clone());
        let merged =
            tokio::task::spawn_blocking(move || store.merge(&name, trades, &done)).await?;
        match merged {
            Ok(added) => {
                s.pending.clear();
                if let Some(h) = hours.last() {
                    s.next_hour = h + 1;
                    tracing::info!("{coin}: complete through {}:59", &backfill::fmt_hour(*h)[..13]);
                }
                tracing::debug!("{coin}: {added} trades written");
            }
            Err(e) => result = Err(e.context(coin.clone())),
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_fully_streamed_hours_are_complete() {
        let mut s = CoinState::default();
        let now = 103 * HOUR_MS + MARGIN_MS;
        assert!(s.complete_hours(now).is_empty());
        s.since = Some(100 * HOUR_MS + 1);
        assert_eq!(s.complete_hours(now), [101, 102]);
        assert_eq!(s.complete_hours(now - 1), [101]);
        s.since = Some(100 * HOUR_MS);
        assert_eq!(s.complete_hours(now), [100, 101, 102]);
        s.next_hour = 102;
        assert_eq!(s.complete_hours(now), [102]);
    }
}
