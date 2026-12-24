# pm-live

`pmlive` is a live paper-trading system for Polymarket. It streams the CLOB market websocket, groups trades, runs the "Tier 1" detectors on each group, and records the price of each candidate's token afterwards. It places no orders. It is meant to run beside the [archiver](../../archiver/README.md) on the same server without affecting it: its own user, data folder and config.

## How it works

- **Universe:** polls Gamma for markets with the configured category tags and at least `min_liquidity_usd` of liquidity, and subscribes to their tokens.
- **Volume:** keeps a rolling 24 h volume for each YES/NO pair, filled in from the Data API when a market is first tracked.
- **Detection:** trades close together in exchange time form a group. Each group is measured once and checked by every detector in `variants.toml`.
- **Marks:** a candidate gets book snapshots and five marks on the bought token: 15 minutes, 1 h, 6 h and 24 h after the group closed, and at resolution. A mark that cannot be read when due is stored with a status saying why, and is never filled in later.
- **Storage:** every result row goes to a JSONL file and, if `DATABASE_URL` is set, to Postgres. A restart takes over the marks still pending in Postgres.
- **Engine log:** every input the engine consumes is appended to an hourly file, compressed when the hour closes, so that a run can be replayed.

## Usage

```sh
pmlive run [--config PATH] [--mode shadow]
pmlive import RECORDS.jsonl...
pmlive replay RECORDS.jsonl [--engine-log DIR]
pmlive markets [--config PATH]
```

| Command | Purpose |
|---|---|
| `run` | Run until SIGINT or SIGTERM |
| `import` | Load records files into Postgres; can be repeated |
| `replay` | Run an ended run's engine log through the engine again and check that it gives the same rows |
| `markets` | Print how many markets the registry would select right now |

`-c, --config` defaults to `./pmlive.toml`. `--mode` defaults to `shadow`; `paper` is refused because the paper broker is not built yet. Logs go to stdout, filtered by `RUST_LOG` (default `info`).

From the repo root:

```sh
just live build
just live test
just live db-up      # a Postgres 16 in Docker for the database tests
just live test-db    # the database tests, which `test` skips without DATABASE_URL
just live ci
just live run run --config config/pmlive.example.toml
```

## Installing on a server

Needs Linux with systemd, Postgres (tested with 16), a Rust toolchain ([rustup](https://rustup.rs)) and a C compiler (`build-essential` on Debian/Ubuntu).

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
# 4. The database. With Postgres on the same server, the service user logs in by its own name
#    through the local socket (Debian/Ubuntu's default), so there is no password
sudo apt install postgresql
sudo -u postgres createuser pmlive
sudo -u postgres createdb --owner=pmlive pmlive
echo 'DATABASE_URL="postgres:///pmlive?host=/var/run/postgresql&user=pmlive"' | sudo tee /etc/pmlive/pmlive.env
sudo chown root:pmlive /etc/pmlive/pmlive.env
sudo chmod 640 /etc/pmlive/pmlive.env

# 5. Check the config and that Gamma is reachable, as the service user
sudo -u pmlive pmlive markets --config /etc/pmlive/pmlive.toml

# 6. Start it
sudo cp crates/pm-live/deploy/pmlive.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now pmlive

# 7. Look at it
journalctl -u pmlive -f
```

`markets` does not read the fee table or the variants; a wrong path there shows in the log when the service starts.

The connection string belongs in `pmlive.env` only, never in `pmlive.toml`: the config is stored with every run. The tables are created, and brought up to date after an upgrade, when `pmlive` starts. Without `DATABASE_URL` it runs with the records file alone, and a restart then loses the pending marks.

**The clock must be synchronised** (`timedatectl` should say `System clock synchronized: yes`): marks, and the comparison of exchange and receive times, rely on it.

## Upgrading

```sh
cargo build --release -p pm-live
sudo install -m 755 target/release/pmlive /usr/local/bin/pmlive
# copy any changed config files to /etc/pmlive/ (keep your edits to pmlive.toml)
sudo systemctl restart pmlive
```

After a restart, marks that came due while the process was down are stored as `untrusted`; the rest are taken on time, also in markets that have fallen below the liquidity floor since. The 24 h volume baseline has to be fetched again, so detection is incomplete for the first minutes. Restart only when needed.

### From a version without Postgres

Marks still pending are in the records files. Import those before the first run with a database, and that run takes them over:

```sh
sudo systemctl stop pmlive
# install the new version, do step 4 above, copy the new pmlive.service, then
sudo systemctl daemon-reload
sudo -u pmlive bash -c 'set -a; . /etc/pmlive/pmlive.env; pmlive import /var/lib/pmlive/data/records/*.jsonl'
sudo systemctl start pmlive
```

`import` ends with a table of the rows in the files and those of the same runs in Postgres. They should agree, except for `markets` and `resolutions`, which are stored once per market.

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
| `records/<run_id>.jsonl` | The results, also with Postgres. Never deleted: back these up |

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

## Postgres

Nine tables: `runs`, `markets`, `market_fees`, `print_groups`, `tier1_evals`, `book_snapshots`, `marks`, `resolutions` and `metrics`. [`migrations/0001_m3.up.sql`](migrations/0001_m3.up.sql) describes every column.

```sh
sudo -u pmlive psql pmlive
```

```sql
-- Candidates per day and detector
SELECT date_trunc('day', g.closed_at) AS day, e.detector_id, count(*)
FROM tier1_evals e JOIN print_groups g USING (group_id)
WHERE e.outcome IN ('queued', 'over_upper_bound', 'one_sided_book')
GROUP BY 1, 2 ORDER BY 1, 2;

-- Marks by horizon and status; none should be pending long after it was due
SELECT horizon, status, count(*) FROM marks GROUP BY 1, 2 ORDER BY 1, 2;
SELECT count(*) FROM marks WHERE status = 'pending' AND due_at < now() - interval '1 minute';
```

If Postgres becomes unreachable, rows wait in memory (up to 65,536) and are stored when it is back. If that fills up, or Postgres refuses a row, `pmlive` stops with an error rather than leave a hole, and systemd starts it again. The records file still has every row, so load the stopped run's file (its name is the `run_id` in the log) once Postgres works:

```sh
sudo systemctl stop pmlive
sudo -u pmlive bash -c 'set -a; . /etc/pmlive/pmlive.env; pmlive import /var/lib/pmlive/data/records/<run_id>.jsonl'
sudo systemctl start pmlive
```

Back up with `sudo -u pmlive pg_dump --format=custom pmlive > pmlive.dump`. The database can also be rebuilt from the records files, except for up to a second of rows from before a crash or a `kill -9`: the files are written out once a second, Postgres four times.

## Replaying a run

```sh
sudo -u pmlive pmlive replay /var/lib/pmlive/data/records/<run_id>.jsonl
```

It stops at the first row that differs. Use the version that made the run (the `code_version` of its first row), and do it before `engine_log_retention` deletes the run's first hour.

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
