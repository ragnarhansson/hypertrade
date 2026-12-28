# hypertrade

Collects Hyperliquid trades into HDF5: history from S3, then live data from the
websocket API.

## Usage

```sh
cargo build --release
aws login                              # or any other standard AWS credentials
target/release/hypertrade estimate     # download size and cost; downloads nothing
target/release/hypertrade backfill     # 60 days of history; can be interrupted and resumed
target/release/hypertrade daemon       # append live trades until stopped
target/release/hypertrade info         # what is stored
```

`hypertrade run` does `backfill` followed by `daemon`. `RUST_LOG=hypertrade=debug`
logs every write.

**Cost:** the S3 bucket is requester-pays, and each hourly file contains every
coin. The AWS account in use is charged for the full files, however few coins
are kept.

### Checking the data

`hypertrade gui` serves a simple candlestick page on http://localhost:8088
(`--port` to change). It is reachable from the same machine only. From another
computer, open an SSH tunnel first: `ssh -L 8088:localhost:8088 <this machine>`.
Hours not marked as covered are shaded.

### As a service

Run `backfill` first, then:

```sh
mkdir -p ~/.config/systemd/user
cp systemd/hypertrade.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now hypertrade
loginctl enable-linger                 # keep running after logout
journalctl --user -u hypertrade -f
```

### Adding coins

Add them to `coins` in `config.toml`, run `backfill`, restart the daemon. The
hourly files are downloaded again for the new coins unless `cache_dir` was set.

## Files

`data/<COIN>.h5` contains:

- `trades`: sorted by time, unique by `(time_ms, tid)`

  | field | type | |
  |---|---|---|
  | `time_ms` | i64 | block time, ms since epoch, UTC |
  | `tid` | u64 | trade id |
  | `px`, `sz` | f64 | price, size in coins |
  | `side` | S1 | taker side: `B` buy, `A` sell |
  | `hash` | S66 | transaction hash |
  | `buyer`, `seller` | S42 | addresses |

- `covered_hours`: hours since epoch known to be complete (order not guaranteed)

```python
import h5py, pandas as pd
with h5py.File("data/INIT.h5") as f:
    df = pd.DataFrame(f["trades"][:])
df["time"] = pd.to_datetime(df.time_ms, unit="ms", utc=True)
```

The daemon opens the file only while writing. While another program holds it
open, the daemon keeps trades in memory and retries, so don't keep it open for long.

## Gaps

The daemon uses only the Hyperliquid API and needs no AWS credentials. That API
has no trade history beyond the last few trades, so trades missed while the
daemon was stopped or disconnected can only come from S3. Hours streamed without
interruption are marked as covered; `hypertrade backfill` fetches just the
others. It can run while the daemon is running. S3 files appear roughly an hour
after the hour ends.
