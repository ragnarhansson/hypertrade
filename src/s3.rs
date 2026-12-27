//! Hourly fill files from Hyperliquid's requester-pays S3 bucket.

use crate::trade::{Trade, parse_fills};
use anyhow::{Context, Result, anyhow};
use aws_sdk_s3::{Client, config::Region, error::DisplayErrorContext, types::RequestPayer};
use chrono::DateTime;
use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::time::Duration;

const BUCKET: &str = "hl-mainnet-node-data";
const REGION: &str = "ap-northeast-1";
const PREFIX: &str = "node_fills_by_block/hourly";
const ATTEMPTS: u32 = 4;

#[derive(Clone)]
pub struct Archive {
    client: Client,
    cache_dir: Option<PathBuf>,
}

/// S3 key of the file for `hour` (hours since the Unix epoch).
fn key(hour: i64) -> String {
    let t = DateTime::from_timestamp(hour * 3600, 0).expect("hour in range");
    format!("{PREFIX}/{}", t.format("%Y%m%d/%-H.lz4"))
}

impl Archive {
    pub async fn new(cache_dir: Option<PathBuf>) -> Self {
        let shared = aws_config::from_env().region(Region::new(REGION)).load().await;
        let conf = aws_sdk_s3::config::Builder::from(&shared)
            // For S3-compatible test servers set through AWS_ENDPOINT_URL.
            .force_path_style(shared.endpoint_url().is_some())
            .build();
        Archive { client: Client::from_conf(conf), cache_dir }
    }

    /// Trades of one hour per coin, or None if the file isn't in the bucket.
    pub async fn fetch_hour(
        &self,
        hour: i64,
        coins: Vec<String>,
    ) -> Result<Option<HashMap<String, Vec<Trade>>>> {
        let key = key(hour);
        let Some(data) = self.load(&key).await.with_context(|| format!("s3://{BUCKET}/{key}"))?
        else {
            return Ok(None);
        };
        let trades = tokio::task::spawn_blocking(move || {
            parse_fills(BufReader::with_capacity(1 << 20, Lz4Frames::new(&data)), &coins)
        })
        .await?
        .with_context(|| format!("decoding s3://{BUCKET}/{key}"))?;
        Ok(Some(trades))
    }

    async fn load(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let Some(dir) = &self.cache_dir else {
            return self.download(key).await;
        };
        let path = dir.join(key);
        if path.exists() {
            return Ok(Some(tokio::fs::read(&path).await?));
        }
        let data = self.download(key).await?;
        if let Some(data) = &data {
            tokio::fs::create_dir_all(path.parent().unwrap()).await?;
            let tmp = path.with_extension("tmp");
            tokio::fs::write(&tmp, data).await?;
            tokio::fs::rename(&tmp, &path).await?;
        }
        Ok(data)
    }

    async fn download(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut attempt = 1;
        loop {
            // The SDK retries requests itself, but not bodies that break off midway.
            let err = match self.try_download(key).await {
                Ok(data) => return Ok(data),
                Err((err, retry)) if retry && attempt < ATTEMPTS => err,
                Err((err, _)) => return Err(err),
            };
            tracing::warn!("{key}: attempt {attempt} failed, retrying: {err:#}");
            tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
            attempt += 1;
        }
    }

    /// The bool in the error says whether trying again may help.
    async fn try_download(&self, key: &str) -> Result<Option<Vec<u8>>, (anyhow::Error, bool)> {
        let resp = self
            .client
            .get_object()
            .bucket(BUCKET)
            .key(key)
            .request_payer(RequestPayer::Requester)
            .send()
            .await;
        let resp = match resp {
            Ok(resp) => resp,
            Err(e) => {
                return match e.raw_response().map(|r| r.status().as_u16()) {
                    Some(404) => Ok(None),
                    status => {
                        let retry = status.is_some_and(|s| s >= 500);
                        Err((anyhow!("{}", DisplayErrorContext(&e)), retry))
                    }
                };
            }
        };
        match resp.body.collect().await {
            Ok(body) => Ok(Some(body.to_vec())),
            Err(e) => Err((anyhow!("reading body: {}", DisplayErrorContext(&e)), true)),
        }
    }

    /// Sizes of all files in the hour range, keyed by hour.
    pub async fn sizes(&self, hours: std::ops::Range<i64>) -> Result<HashMap<i64, u64>> {
        let mut by_key = HashMap::new();
        for day in hours.start.div_euclid(24)..=(hours.end - 1).div_euclid(24) {
            let first = key(day * 24);
            let prefix = &first[..=first.rfind('/').unwrap()];
            let resp = self
                .client
                .list_objects_v2()
                .bucket(BUCKET)
                .prefix(prefix)
                .request_payer(RequestPayer::Requester)
                .send()
                .await
                .map_err(|e| anyhow!("listing {prefix}: {}", DisplayErrorContext(&e)))?;
            for o in resp.contents() {
                if let (Some(k), Some(size)) = (o.key(), o.size()) {
                    by_key.insert(k.to_string(), size as u64);
                }
            }
        }
        Ok(hours.filter_map(|h| Some((h, *by_key.get(&key(h))?))).collect())
    }
}

/// Decompresses a sequence of concatenated LZ4 frames.
struct Lz4Frames<'a>(Option<lz4_flex::frame::FrameDecoder<&'a [u8]>>);

impl<'a> Lz4Frames<'a> {
    fn new(data: &'a [u8]) -> Self {
        Lz4Frames(Some(lz4_flex::frame::FrameDecoder::new(data)))
    }
}

impl std::io::Read for Lz4Frames<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while let Some(dec) = &mut self.0 {
            let n = dec.read(buf)?;
            if n > 0 || buf.is_empty() {
                return Ok(n);
            }
            let mut rest = *self.0.take().unwrap().get_ref();
            if !rest.fill_buf()?.is_empty() {
                self.0 = Some(lz4_flex::frame::FrameDecoder::new(rest));
            }
        }
        Ok(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn key_layout() {
        // 2026-09-18 09:00 UTC; the hour is not zero-padded.
        assert_eq!(key(1_789_722_000 / 3600), "node_fills_by_block/hourly/20260918/9.lz4");
    }

    fn frame(s: &[u8]) -> Vec<u8> {
        let mut e = lz4_flex::frame::FrameEncoder::new(Vec::new());
        e.write_all(s).unwrap();
        e.finish().unwrap()
    }

    #[test]
    fn reads_concatenated_frames_and_rejects_truncation() {
        let mut data = frame(b"hello ");
        data.extend(frame(b"world"));
        let mut s = String::new();
        Lz4Frames::new(&data).read_to_string(&mut s).unwrap();
        assert_eq!(s, "hello world");

        let long: Vec<u8> = (0..200_000u32).flat_map(|i| i.to_le_bytes()).collect();
        let cut = frame(&long);
        assert!(Lz4Frames::new(&cut[..cut.len() / 2]).read_to_end(&mut Vec::new()).is_err());
    }
}
