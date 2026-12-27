//! The stored trade record, and conversion from both data sources.

use anyhow::{Context, Result, anyhow, bail, ensure};
use hdf5::{H5Type, types::FixedAscii};
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::BufRead;

pub const HOUR_MS: i64 = 3_600_000;

/// One row of the `trades` dataset.
#[derive(H5Type, Clone, Debug, PartialEq)]
#[repr(C)]
pub struct Trade {
    /// Block time, milliseconds since the Unix epoch (UTC).
    pub time_ms: i64,
    /// Trade id; unique per coin in combination with `time_ms`.
    pub tid: u64,
    pub px: f64,
    pub sz: f64,
    /// Aggressor side: "B" = taker bought, "A" = taker sold.
    pub side: FixedAscii<1>,
    pub hash: FixedAscii<66>,
    pub buyer: FixedAscii<42>,
    pub seller: FixedAscii<42>,
}

impl Trade {
    pub fn key(&self) -> (i64, u64) {
        (self.time_ms, self.tid)
    }
}

fn ascii<const N: usize>(s: &str) -> Result<FixedAscii<N>> {
    // from_ascii silently truncates, so check the length here.
    ensure!(s.len() <= N, "string longer than {N} bytes: {s:?}");
    FixedAscii::from_ascii(s).map_err(|e| anyhow!("bad ascii string {s:?}: {e}"))
}

fn check_side(s: &str) -> Result<&str> {
    ensure!(s == "A" || s == "B", "unexpected side {s:?}");
    Ok(s)
}

/// A trade as sent by the public API (websocket `trades`).
#[derive(Debug, Deserialize)]
pub struct ApiTrade {
    pub coin: String,
    side: String,
    px: String,
    sz: String,
    pub time: i64,
    hash: String,
    pub tid: u64,
    /// [buyer, seller]
    users: [String; 2],
}

impl TryFrom<&ApiTrade> for Trade {
    type Error = anyhow::Error;
    fn try_from(t: &ApiTrade) -> Result<Self> {
        Ok(Trade {
            time_ms: t.time,
            tid: t.tid,
            px: t.px.parse().context("px")?,
            sz: t.sz.parse().context("sz")?,
            side: ascii(check_side(&t.side)?)?,
            hash: ascii(&t.hash)?,
            buyer: ascii(&t.users[0])?,
            seller: ascii(&t.users[1])?,
        })
    }
}

/// One line of an S3 `node_fills_by_block` file.
#[derive(Deserialize)]
struct Block<'a> {
    #[serde(borrow)]
    events: Vec<(Cow<'a, str>, Fill<'a>)>,
}

#[derive(Deserialize)]
struct Fill<'a> {
    #[serde(borrow)]
    coin: Cow<'a, str>,
    #[serde(borrow)]
    px: Cow<'a, str>,
    #[serde(borrow)]
    sz: Cow<'a, str>,
    #[serde(borrow)]
    side: Cow<'a, str>,
    time: i64,
    #[serde(borrow)]
    hash: Cow<'a, str>,
    crossed: bool,
    tid: u64,
}

/// Extracts the trades for `coins` from decompressed `node_fills_by_block` lines.
///
/// Each trade appears there as two fills (buyer's and seller's) sharing a
/// `tid`; they are joined into one `Trade`. The aggressor is the `crossed` one.
pub fn parse_fills(
    mut input: impl BufRead,
    coins: &[String],
) -> Result<HashMap<String, Vec<Trade>>> {
    let mut out: HashMap<String, Vec<Trade>> =
        coins.iter().map(|c| (c.clone(), Vec::new())).collect();
    // Most lines don't mention our coins; a substring scan skips parsing them.
    let needles: Vec<String> = coins.iter().map(|c| format!("\"{c}\"")).collect();
    let finders: Vec<_> = needles.iter().map(memchr::memmem::Finder::new).collect();

    let mut line = Vec::new();
    let mut line_no = 0u64;
    let mut validated = false;
    loop {
        line.clear();
        if input.read_until(b'\n', &mut line).context("decompressing")? == 0 {
            break;
        }
        line_no += 1;
        // Always parse until a real fill is seen, so that a change of format is
        // an error rather than looking like an hour without trades.
        if validated && !finders.iter().any(|f| f.find(&line).is_some()) {
            continue;
        }
        if line.trim_ascii().is_empty() {
            continue;
        }
        let block: Block =
            serde_json::from_slice(&line).with_context(|| format!("parsing line {line_no}"))?;
        validated |= !block.events.is_empty();
        join_block(&block, &mut out).with_context(|| format!("line {line_no}"))?;
    }
    if !validated {
        bail!("no fills for any coin in file ({line_no} lines)");
    }
    Ok(out)
}

fn join_block(block: &Block, out: &mut HashMap<String, Vec<Trade>>) -> Result<()> {
    // (coin, tid) -> index into out[coin], for trades whose first half was seen.
    let mut open: HashMap<(&str, u64), usize> = HashMap::new();
    for (user, f) in &block.events {
        let Some(trades) = out.get_mut(f.coin.as_ref()) else {
            continue;
        };
        let side = check_side(&f.side)?;
        let i = *open.entry((f.coin.as_ref(), f.tid)).or_insert(trades.len());
        if i == trades.len() {
            let opposite = if side == "B" { "A" } else { "B" };
            trades.push(Trade {
                time_ms: f.time,
                tid: f.tid,
                px: f.px.parse().context("px")?,
                sz: f.sz.parse().context("sz")?,
                side: ascii(if f.crossed { side } else { opposite })?,
                hash: ascii(&f.hash)?,
                buyer: FixedAscii::new(),
                seller: FixedAscii::new(),
            });
        }
        let user = ascii(user)?;
        if side == "B" {
            trades[i].buyer = user;
        } else {
            trades[i].seller = user;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fill(user: &str, coin: &str, side: &str, crossed: bool, tid: u64) -> String {
        format!(
            r#"["{user}",{{"coin":"{coin}","px":"0.24246","sz":"71.0","side":"{side}","time":1798364189540,"startPosition":"-1517.0","dir":"Open Short","closedPnl":"0.0","hash":"0x0087","oid":643735157523,"crossed":{crossed},"fee":"0.00358","tid":{tid},"cloid":null,"feeToken":"USDC","twapId":null}}]"#
        )
    }
    fn block(fills: &[String]) -> String {
        format!(
            r#"{{"local_time":"2026-12-27T09:36:29.6","block_time":"2026-12-27T09:36:29.54","block_number":1,"events":[{}]}}"#,
            fills.join(",")
        ) + "\n"
    }

    #[test]
    fn joins_fill_pairs_and_filters_coins() {
        let text = block(&[]) + &block(&[
            fill("0xmaker", "INIT", "B", false, 7),
            fill("0xother", "BTC", "B", true, 9),
            fill("0xtaker", "INIT", "A", true, 7),
            fill("0xtaker", "INIT", "B", true, 3),
            fill("0xmaker2", "INIT", "A", false, 3),
        ]);
        let got = parse_fills(text.as_bytes(), &["INIT".into()]).unwrap();
        assert_eq!(got.len(), 1);
        let t = &got["INIT"];
        assert_eq!(t.iter().map(|t| t.tid).collect::<Vec<_>>(), [7, 3]);
        assert_eq!(
            (t[0].side.as_str(), t[0].buyer.as_str(), t[0].seller.as_str()),
            ("A", "0xmaker", "0xtaker")
        );
        assert_eq!(
            (t[1].side.as_str(), t[1].buyer.as_str(), t[1].seller.as_str()),
            ("B", "0xtaker", "0xmaker2")
        );
        assert_eq!((t[0].px, t[0].sz), (0.24246, 71.0));
    }

    #[test]
    fn rejects_unknown_format_and_empty_files() {
        let coins = ["INIT".to_string()];
        assert!(parse_fills(&b""[..], &coins).is_err());
        assert!(parse_fills(&b"{\"foo\":1}\n"[..], &coins).is_err());
        // An hour with fills but none for our coin is valid, and empty.
        let other = block(&[fill("0xa", "BTC", "B", true, 1)]);
        assert!(parse_fills(other.as_bytes(), &coins).unwrap()["INIT"].is_empty());
    }
}
