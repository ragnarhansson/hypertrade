//! A minimal web page with candlesticks, for checking the stored data by eye.

use crate::{
    backfill,
    config::Config,
    store::{Store, Tick},
    trade::HOUR_MS,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    response::Html,
    routing::get,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;

type Shared = Arc<(Config, Arc<Store>)>;

pub async fn run(cfg: Config, store: Arc<Store>, port: u16) -> Result<()> {
    let app = Router::new()
        .route("/", get(|| async { Html(include_str!("gui.html")) }))
        .route("/api/coins", get(|State(s): State<Shared>| async move { Json(s.0.coins.clone()) }))
        .route("/api/candles", get(candles))
        .with_state(Arc::new((cfg, store)));
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .with_context(|| format!("listening on port {port}"))?;
    println!("http://localhost:{port}  (Ctrl-C to stop)");
    axum::serve(listener, app).await?;
    Ok(())
}

#[derive(Deserialize)]
struct Params {
    coin: String,
    minutes: i64,
    count: i64,
    /// Show candles up to this time; default is the newest trade.
    end: Option<i64>,
}

#[derive(Serialize, Debug, PartialEq)]
struct Candle {
    t: i64,
    o: f64,
    h: f64,
    l: f64,
    c: f64,
    v: f64,
    n: u32,
}

#[derive(Serialize)]
struct Response {
    from: i64,
    to: i64,
    candles: Vec<Candle>,
    /// Start times of finished hours not marked as complete.
    incomplete_hours: Vec<i64>,
    rows: usize,
    first: i64,
    last: i64,
    ticks_read: usize,
    read_ms: u128,
}

async fn candles(
    State(s): State<Shared>,
    Query(p): Query<Params>,
) -> Result<Json<Response>, (StatusCode, String)> {
    tokio::task::spawn_blocking(move || load(&s.0, &s.1, &p))
        .await
        .map_err(anyhow::Error::from)
        .flatten()
        .map(Json)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")))
}

fn load(cfg: &Config, store: &Store, p: &Params) -> Result<Response> {
    ensure!(cfg.coins.contains(&p.coin), "coin not in config: {:?}", p.coin);
    ensure!((1..=1440).contains(&p.minutes), "bad interval");
    ensure!((1..=1000).contains(&p.count), "bad count");
    let started = Instant::now();
    let sum = store.summary(&p.coin)?;
    let (first, last) = sum.first.zip(sum.last).context("no trades stored yet")?;
    let (first, last) = (first.time_ms, last.time_ms);
    let step = p.minutes * 60_000;
    let end = p.end.unwrap_or(last).clamp(first, last);
    let to = (end.div_euclid(step) + 1) * step;
    let from = (to - p.count * step).max(first.div_euclid(step) * step);
    let ticks = store.ticks(&p.coin, from, to)?;
    let begin = sum.covered.iter().min().copied().unwrap_or(0).max(from.div_euclid(HOUR_MS));
    let finish = backfill::window(1).end.min((to + HOUR_MS - 1).div_euclid(HOUR_MS));
    Ok(Response {
        from,
        to,
        candles: aggregate(&ticks, step),
        incomplete_hours: (begin..finish)
            .filter(|h| !sum.covered.contains(h))
            .map(|h| h * HOUR_MS)
            .collect(),
        rows: sum.rows,
        first,
        last,
        ticks_read: ticks.len(),
        read_ms: started.elapsed().as_millis(),
    })
}

fn aggregate(ticks: &[Tick], step: i64) -> Vec<Candle> {
    let mut out: Vec<Candle> = Vec::new();
    for k in ticks {
        let t = k.time_ms.div_euclid(step) * step;
        match out.last_mut() {
            Some(c) if c.t == t => {
                c.h = c.h.max(k.px);
                c.l = c.l.min(k.px);
                c.c = k.px;
                c.v += k.sz;
                c.n += 1;
            }
            _ => out.push(Candle { t, o: k.px, h: k.px, l: k.px, c: k.px, v: k.sz, n: 1 }),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregates_ticks() {
        let tick = |time_ms, px| Tick { time_ms, px, sz: 2.0 };
        let got = aggregate(&[tick(60, 5.0), tick(61, 7.0), tick(99, 4.0), tick(300, 1.0)], 50);
        assert_eq!(
            got,
            [
                Candle { t: 50, o: 5.0, h: 7.0, l: 4.0, c: 4.0, v: 6.0, n: 3 },
                Candle { t: 300, o: 1.0, h: 1.0, l: 1.0, c: 1.0, v: 2.0, n: 1 },
            ]
        );
    }
}
