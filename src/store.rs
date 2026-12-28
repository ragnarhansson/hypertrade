//! HDF5 storage: one file per coin.
//!
//! `/trades`         compound rows, sorted by time, unique by (time_ms, tid)
//! `/covered_hours`  hours since the Unix epoch known to be complete
//!
//! The file is opened only for the duration of each operation, so other
//! programs can read it in between.

use crate::trade::Trade;
use anyhow::{Context, Result};
use hdf5::{Dataset, File, H5Type, plist::file_create::FileSpaceStrategy, types::VarLenUnicode};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const CHUNK_ROWS: usize = 4096;

pub struct Store {
    dir: PathBuf,
    /// Serialises read-modify-write cycles within this process. Other
    /// processes are excluded by HDF5's own file locking.
    lock: Mutex<()>,
}

pub struct Summary {
    pub rows: usize,
    pub first: Option<Trade>,
    pub last: Option<Trade>,
    pub covered: HashSet<i64>,
}

/// The part of a trade needed for charts. HDF5 matches fields by name, so
/// this reads them straight from the `trades` rows.
#[derive(H5Type, Clone, Debug, PartialEq)]
#[repr(C)]
pub struct Tick {
    pub time_ms: i64,
    pub px: f64,
    pub sz: f64,
}

impl Store {
    pub fn new(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        Ok(Store { dir: dir.into(), lock: Mutex::new(()) })
    }

    pub fn path(&self, coin: &str) -> PathBuf {
        // Spot pairs look like "PURR/USDC" and builder-dex perps like "dex:COIN".
        self.dir.join(format!("{}.h5", coin.replace(['/', ':'], "_")))
    }

    fn open_rw(&self, coin: &str) -> Result<File> {
        let path = self.path(coin);
        if path.exists() {
            return open_retrying(&path, |p| File::open_rw(p));
        }
        // Create under a temporary name so a crash can't leave a half-initialised file.
        let tmp = path.with_extension("h5.tmp");
        let file = File::with_options()
            // Compressed chunks change size whenever they are appended to. Without
            // persistent free-space tracking the old copies leak on every flush.
            .with_fcpl(|p| {
                p.file_space_strategy(FileSpaceStrategy::FreeSpaceManager {
                    paged: false,
                    persist: true,
                    threshold: 1,
                })
            })
            .create(&tmp)
            .with_context(|| format!("creating {}", tmp.display()))?;
        file.new_dataset::<Trade>()
            .chunk(CHUNK_ROWS)
            .shuffle()
            .deflate(4)
            .shape(0..)
            .create("trades")?;
        file.new_dataset::<i64>().chunk(1024).shape(0..).create("covered_hours")?;
        let name: VarLenUnicode = coin.parse().context("coin name")?;
        file.new_attr::<VarLenUnicode>().create("coin")?.write_scalar(&name)?;
        file.new_attr::<u32>().create("schema_version")?.write_scalar(&1)?;
        file.close()?;
        std::fs::rename(&tmp, &path)?;
        File::open_rw(&path).with_context(|| format!("opening {}", path.display()))
    }

    /// Merges `new` into the coin's file and marks `hours` as complete.
    /// Already stored trades are ignored. Returns the number of rows added.
    ///
    /// Only rows from the earliest new trade onwards are rewritten, so for
    /// current data this is a plain append.
    pub fn merge(&self, coin: &str, mut new: Vec<Trade>, hours: &[i64]) -> Result<usize> {
        let _guard = self.lock.lock().unwrap();
        let file = self.open_rw(coin)?;
        // Stable, by time only: tids are hashes, and the order within a block
        // is execution order, which is worth keeping.
        new.sort_by_key(|t| t.time_ms);
        let mut added = 0;
        if let Some(first) = new.first() {
            let ds = file.dataset("trades")?;
            let len = ds.size();
            let start = lower_bound(&ds, first.time_ms)?;
            let tail: Vec<Trade> = ds.read_slice_1d(start..len)?.to_vec();
            let mut seen: HashSet<_> = tail.iter().map(Trade::key).collect();
            new.retain(|t| seen.insert(t.key()));
            added = new.len();
            if added > 0 {
                let mut rows = tail;
                rows.extend(new);
                rows.sort_by_key(|t| t.time_ms);
                ds.resize(start + rows.len())?;
                ds.write_slice(&rows, start..start + rows.len())?;
            }
        }
        // Written after the trades, so an hour is never marked without its data.
        let ds = file.dataset("covered_hours")?;
        let mut known: HashSet<i64> = ds.read_1d::<i64>()?.into_iter().collect();
        let fresh: Vec<i64> = hours.iter().copied().filter(|h| known.insert(*h)).collect();
        if !fresh.is_empty() {
            let len = ds.size();
            ds.resize(len + fresh.len())?;
            ds.write_slice(&fresh, len..len + fresh.len())?;
        }
        file.flush()?;
        Ok(added)
    }

    /// Trades with `from <= time_ms < to`, in order.
    pub fn ticks(&self, coin: &str, from: i64, to: i64) -> Result<Vec<Tick>> {
        let _guard = self.lock.lock().unwrap();
        let file = open_retrying(&self.path(coin), |p| File::open(p))?;
        let ds = file.dataset("trades")?;
        let (start, end) = (lower_bound(&ds, from)?, lower_bound(&ds, to)?);
        Ok(ds.read_slice_1d(start..end.max(start))?.to_vec())
    }

    /// Contents overview; empty if the coin has no file yet.
    pub fn summary(&self, coin: &str) -> Result<Summary> {
        let _guard = self.lock.lock().unwrap();
        let path = self.path(coin);
        if !path.exists() {
            return Ok(Summary { rows: 0, first: None, last: None, covered: HashSet::new() });
        }
        let file = open_retrying(&path, |p| File::open(p))?;
        let ds = file.dataset("trades")?;
        let rows = ds.size();
        let row = |i: usize| -> Result<Trade> { Ok(ds.read_slice_1d::<Trade, _>(i..i + 1)?[0].clone()) };
        Ok(Summary {
            rows,
            first: if rows > 0 { Some(row(0)?) } else { None },
            last: if rows > 0 { Some(row(rows - 1)?) } else { None },
            covered: file.dataset("covered_hours")?.read_1d::<i64>()?.into_iter().collect(),
        })
    }
}

/// Opens a file, waiting a while if another process (the daemon, a backfill or
/// a reader) has it locked.
fn open_retrying(path: &Path, open: impl Fn(&Path) -> hdf5::Result<File>) -> Result<File> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match open(path) {
            Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            r => return r.with_context(|| format!("opening {}", path.display())),
        }
    }
}

/// Index of the first row with `time_ms >= time`.
fn lower_bound(ds: &Dataset, time: i64) -> Result<usize> {
    let (mut lo, mut hi) = (0, ds.size());
    // The common case is appending: try the last row first.
    let mut mid = hi.saturating_sub(1);
    while lo < hi {
        let t = ds.read_slice_1d::<Trade, _>(mid..mid + 1)?[0].time_ms;
        if t < time {
            lo = mid + 1;
        } else {
            hi = mid;
        }
        mid = (lo + hi) / 2;
    }
    Ok(lo)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdf5::types::FixedAscii;

    fn trade(time_ms: i64, tid: u64) -> Trade {
        // Pseudo-random hex, so that rows compress about as badly as real ones.
        let h = |k: u64| format!("{:016x}", (tid + k).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let hash = format!("0x{}{}{}{}", h(1), h(2), h(3), h(4));
        Trade {
            time_ms,
            tid,
            px: 0.25,
            sz: tid as f64,
            side: FixedAscii::from_ascii("B").unwrap(),
            hash: FixedAscii::from_ascii(&hash).unwrap(),
            buyer: FixedAscii::from_ascii(&hash[..42]).unwrap(),
            seller: FixedAscii::from_ascii(&hash[10..52]).unwrap(),
        }
    }
    fn rows(s: &Store) -> Vec<Trade> {
        let f = File::open(s.path("INIT")).unwrap();
        f.dataset("trades").unwrap().read_1d::<Trade>().unwrap().to_vec()
    }

    #[test]
    fn merge_appends_inserts_and_dedupes() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::new(dir.path()).unwrap();
        // Same-time trades keep their arrival order (9 before 2).
        assert_eq!(s.merge("INIT", vec![trade(10, 9), trade(10, 2), trade(30, 1)], &[5]).unwrap(), 3);
        assert_eq!(s.merge("INIT", vec![trade(40, 1)], &[]).unwrap(), 1);
        // Gap fill: overlaps existing rows and belongs in the middle.
        assert_eq!(s.merge("INIT", vec![trade(10, 2), trade(20, 7), trade(30, 1)], &[4, 5]).unwrap(), 1);
        assert_eq!(s.merge("INIT", vec![trade(20, 7)], &[4]).unwrap(), 0);
        assert_eq!(s.merge("INIT", vec![trade(5, 5)], &[]).unwrap(), 1);
        assert_eq!(
            rows(&s),
            [trade(5, 5), trade(10, 9), trade(10, 2), trade(20, 7), trade(30, 1), trade(40, 1)]
        );
        let ticks = s.ticks("INIT", 10, 30).unwrap();
        assert_eq!(
            ticks.iter().map(|t| (t.time_ms, t.px, t.sz)).collect::<Vec<_>>(),
            [(10, 0.25, 9.0), (10, 0.25, 2.0), (20, 0.25, 7.0)]
        );
        let sum = s.summary("INIT").unwrap();
        assert_eq!(sum.rows, 6);
        assert_eq!(sum.covered, HashSet::from([4, 5]));
    }

    #[test]
    fn many_small_appends_do_not_bloat_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        let (bulk, drip) = (Store::new(&a).unwrap(), Store::new(&b).unwrap());
        let all: Vec<_> = (0..9000).map(|i| trade(i, i as u64)).collect();
        bulk.merge("INIT", all.clone(), &[]).unwrap();
        for part in all.chunks(9) {
            drip.merge("INIT", part.to_vec(), &[]).unwrap();
        }
        assert_eq!(rows(&bulk), rows(&drip));
        let size = |s: &Store| std::fs::metadata(s.path("INIT")).unwrap().len();
        let (bulk, drip) = (size(&bulk), size(&drip));
        assert!(drip < bulk * 2, "1000 appends: {drip} bytes, bulk: {bulk}");
    }
}
