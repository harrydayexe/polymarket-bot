# pm-live

`pmlive` is a live paper-trading system for Polymarket. It streams the CLOB market websocket, groups trades, runs the "Tier 1" detectors on each group, and records the price of each candidate's token afterwards. It places no orders. It is meant to run beside the [archiver](../../archiver/README.md) on the same server without affecting it: its own user, data folder and config.

## How it works

- **Universe:** polls Gamma for markets with the configured category tags and at least `min_liquidity_usd` of liquidity, and subscribes to their tokens.
- **Volume:** keeps a rolling 24 h volume for each YES/NO pair, filled in from the Data API when a market is first tracked.
- **Detection:** trades close together in exchange time form a group. Each group is measured once and checked by every detector in `variants.toml`.
- **Marks:** a candidate gets book snapshots and five marks on the bought token: 15 minutes, 1 h, 6 h and 24 h after the group closed, and at resolution. A mark that cannot be read when due is stored with a status saying why, and is never filled in later.
- **Engine log:** every input the engine consumes is appended to an hourly file, compressed when the hour closes, so that a run can be replayed.

## Usage

```sh
pmlive run [--config PATH] [--mode shadow]
pmlive markets [--config PATH]
```

| Command | Purpose |
|---|---|
| `run` | Run until SIGINT or SIGTERM |
| `markets` | Print how many markets the registry would select right now |

`-c, --config` defaults to `./pmlive.toml`. `--mode` defaults to `shadow`; `paper` is refused because the paper broker is not built yet. Logs go to stdout, filtered by `RUST_LOG` (default `info`).

From the repo root:

```sh
just live build
just live test
just live ci
just live run run --config config/pmlive.example.toml
```

## Installing on a server

Needs Linux with systemd, a Rust toolchain ([rustup](https://rustup.rs)) and a C compiler (`build-essential` on Debian/Ubuntu).

```sh
# 1. Build and install (from the repo root)
cargo build --release -p pm-live
sudo install -m 755 target/release/pmlive /usr/local/bin/pmlive

# 2. A user with its data folder
sudo useradd --system --home /var/lib/pmlive --create-home pmlive

# 3. The config files
sudo install -d /etc/pmlive
sudo install -m 644 config/pmlive.example.toml /etc/pmlive/pmlive.toml
sudo install -m 644 config/variants.toml /etc/pmlive/variants.toml
sudo install -m 644 config/fee_schedule_history.toml /etc/pmlive/fee_schedule_history.toml
sudoedit /etc/pmlive/pmlive.toml
```

In `pmlive.toml`, set these under `[run]`. Relative paths are taken from the working directory, so use absolute ones:

```toml
data_dir = "/var/lib/pmlive/data"
fee_table = "/etc/pmlive/fee_schedule_history.toml"
variants = "/etc/pmlive/variants.toml"
```

```sh
# 4. Check the config and that Gamma is reachable, as the service user
sudo -u pmlive pmlive markets --config /etc/pmlive/pmlive.toml

# 5. Start it
sudo cp crates/pm-live/deploy/pmlive.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now pmlive

# 6. Look at it
journalctl -u pmlive -f
```

`markets` does not read the fee table or the variants; a wrong path there shows in the log when the service starts.

**The clock must be synchronised** (`timedatectl` should say `System clock synchronized: yes`): marks, and the comparison of exchange and receive times, rely on it.

## Upgrading

```sh
cargo build --release -p pm-live
sudo install -m 755 target/release/pmlive /usr/local/bin/pmlive
# copy any changed config files to /etc/pmlive/ (keep your edits to pmlive.toml)
sudo systemctl restart pmlive
```

**Known limit:** until rows go to Postgres, a restart loses the marks still pending (a candidate's later marks are then never taken), and the 24 h volume baseline has to be fetched again. Restart only when needed, and note the time of any restart.

Each run writes its own records file, `r-YYYYMMDD-HHMM-xxxx.jsonl` (start time in UTC), so restarts can also be read off the file names. The first row of each (`"table":"run"`) has the run id, code version and config.

## Logs and data

```sh
journalctl -u pmlive -f                        # follow
journalctl -u pmlive --since "1 hour ago"
journalctl -u pmlive | grep ' WARN\| ERROR'    # warnings and errors
```

`journalctl -p warning` does not work here: the level is part of the text, not the journal priority.

Under `data_dir`:

| Path | Contents |
|---|---|
| `engine_log/date=…/hour=…/<run_id>.jsonl(.zst)` | Every input, for replay. Hours older than `engine_log_retention` (default 14 days) are deleted |
| `records/<run_id>.jsonl` | The results. Never deleted: back these up |

Each records line is `{"run_id": …, "record": {"table": …, …}}`. Times are microseconds since the Unix epoch. With `jq`, from a shell that can read the data (`sudo -u pmlive -s`, then `cd /var/lib/pmlive/data`):

```sh
# Rows per table
jq -r .record.table records/*.jsonl | sort | uniq -c

# Candidates per day (UTC): each has one 15m mark, however many detectors selected it
jq -r 'select(.record.table == "mark_scheduled" and .record.horizon == "15m")
       | .record.anchor_at / 1000000 | floor | strftime("%Y-%m-%d")' records/*.jsonl | sort | uniq -c

# Detector verdicts by outcome (candidates: queued, over_upper_bound, one_sided_book)
jq -r 'select(.record.table == "tier1_eval") | .record.outcome' records/*.jsonl | sort | uniq -c

# Marks taken, by status
jq -r 'select(.record.table == "mark_taken") | .record.status' records/*.jsonl | sort | uniq -c
```

## Disk

The engine log holds about the same traffic as the archive, which measured about 3 GB a day compressed at the same liquidity floor, plus about 1 GB for the open, uncompressed hour. So 14 days is about 45 GB, beside the archive's own use. Measure the actual growth in the first days with `sudo du -sh /var/lib/pmlive/data/*`, compare with `df -h`, and lower `engine_log_retention` if it does not fit.

## Configuration

[`config/pmlive.example.toml`](../../config/pmlive.example.toml) lists every key with its default. Unknown keys are refused. The ones you are likely to touch:

| Key | Default | Meaning |
|---|---|---|
| `[run] data_dir` | `"./pmlive-data"` | Holds `engine_log/` and `records/` |
| `[run] fee_table` | `"config/fee_schedule_history.toml"` | Dated fee table, used as a fallback |
| `[run] variants` | `"config/variants.toml"` | The detectors to run |
| `[run] engine_log_retention` | `"14d"` | How long hours of the engine log are kept (at least `"1h"`) |
| `[ingest] min_liquidity_usd` | `50000` | Liquidity floor; keep it equal to the archiver's |
| `[engine] resolution_poll_interval` | `"1h"` | How often to ask about markets with a pending resolution mark |
