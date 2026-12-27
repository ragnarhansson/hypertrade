use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub coins: Vec<String>,
    #[serde(default = "default_days")]
    pub days: u32,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    #[serde(default = "default_flush")]
    pub flush_secs: u64,
    pub cache_dir: Option<PathBuf>,
}

fn default_days() -> u32 {
    60
}
fn default_data_dir() -> PathBuf {
    "data".into()
}
fn default_concurrency() -> usize {
    4
}
fn default_flush() -> u64 {
    10
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let mut cfg: Config =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        cfg.coins.sort();
        cfg.coins.dedup();
        ensure!(!cfg.coins.is_empty(), "config: `coins` is empty");
        ensure!(cfg.days > 0, "config: `days` must be at least 1");
        ensure!(cfg.concurrency > 0, "config: `concurrency` must be at least 1");
        ensure!(cfg.flush_secs > 0, "config: `flush_secs` must be at least 1");
        let base = path.parent().unwrap_or(Path::new(""));
        cfg.data_dir = base.join(&cfg.data_dir);
        cfg.cache_dir = cfg.cache_dir.map(|d| base.join(d));
        Ok(cfg)
    }
}
