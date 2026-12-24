# pm-live

The live paper-trading system (components C2–C9 of the Phase 1 spec): library plus the `pmlive` binary. So far: C2 live ingest, the engine it feeds, Tier 1 detection (C3) on every group of prints, forward marks of the candidates, and storage in Postgres (C8). Installing and operating it: `README.md` and `deploy/pmlive.service`.

## Shape

I/O tasks turn the outside world into `event::Envelope`s (`event_time` = exchange time where there is one, `available_at` = receive time). One engine task consumes them in order through the pure `engine::Engine::step` (no I/O, no clock reads) and returns `action::Action`s, which the `runtime` executor carries out. Every envelope is appended to the engine log (`engine_log`, hourly JSONL, zstd when the hour closes), so a run replays bit for bit.

| Module | Contents |
| --- | --- |
| `config` | `pmlive.toml` (`config/pmlive.example.toml` at the repo root) |
| `variants` | `variants.toml` (`config/variants.toml`): the detectors, which the Python funnel estimate also reads |
| `ids` | `IdSource`: UUIDv7 from the engine's time and SHA-256(run id, record kind, sequence number), so a replay makes the same IDs |
| `event` | `Envelope`, `Event`, `LiveMarket`, `BackfillPrint` |
| `action` | `Action`, `Record` (the rows to store), `Metric` |
| `engine` | `Engine`; `groups` (what is captured when a group of prints opens, closing it, waiting for the book after it, measuring it); `marks` (forward marks of candidates, and the resolutions they wait for); `books` (ring of versions + trust, §3.4; a YES/NO mirror check, not wired into the engine yet), `volume` (24 h pair volume with backfill merge, §3.6), `ordering` (price_change vs last_trade_price metric, D3) |
| `detect` | Tier 1 (C3), pure: `measure` turns a closed group and the books around it into a `Measurement`; `evaluate` checks one detector's c1–c5 on it and reads nothing else, so decisions can be recomputed from stored rows |
| `ingest::ws` | One `ReconnectingMarketChannel` per slot (D11); pure `translate` of the C2 table |
| `ingest::registry` | Gamma poll through pm-core `Registry`; fees gamma → clob → dated table (D13) |
| `ingest::backfill` | `/v2/trades` per ≤ 20 conditions on the `data_bulk` budget (D12) |
| `ingest::resolutions` | `/v2/resolutions` for markets with a pending resolution mark, ≤ 20 per request, on the `data_bulk` budget |
| `engine_log` | Writer, reader, and deletion of hours past `engine_log_retention` |
| `sink` | `RecordSink`; `Persist` rows to `<data_dir>/records/<run_id>.jsonl`, always, and through `TeeSink` to Postgres too |
| `db` | Postgres, if `DATABASE_URL` is set: `write_batch` (records to rows, idempotent), `PgSink` (bounded queue, one writer task, retries), the pending marks at a start, `import` of records files |
| `replay` | `pmlive replay`: a recorded run's engine log through a fresh engine, its rows compared with the records file byte for byte |
| `runtime` | Wiring, engine loop, executor, supervision, shutdown |

Ownership: the registry task owns universe selection and fee resolution; the engine owns slot placement (`pm_core::market::TokenAssignment`) and issues `OpenSlot`/`Subscribe`/`Unsubscribe`/`CloseSlot`/`Resnapshot`. Anything in the engine that produces actions iterates ordered maps or sorted vectors, so replays are deterministic; keep it that way.

Groups are closed and measured by timers, never by ticks: `step` fires due timers *before* it applies the event, so the current book is the book at that moment. The book before a group is captured when the group opens, because the ring may no longer hold it when the group closes. Marks are timers too; one that falls in a silence of over 5 s (no ticks: the process was stopped) is `untrusted`, as is a group that was open or waiting then, and a missed mark is never filled in from later data. So tests that jump past a mark's time get `untrusted`: tick just before it.

Marks outlive a run: `main` reads the pending ones from Postgres and they enter the engine as its first event, `MarksRestored`, so that a replay needs no database. The registry takes the markets of the timed ones back (`Registry::take_back`) even below the liquidity floor.

Schema changes are new files in `migrations/` (`NNNN_name.up.sql` and `.down.sql`), never edits of one that has been deployed. A batch is inserted by column name from JSON, and a name with no column is silently ignored: whatever you add to a `Record`, add to `one_of_each` and `read_back` in `db/tests.rs`. The connection string comes from the environment only; it must not reach the config, which is stored with every run, or the log.

A resolution's payouts come by outcome index, `[outcome 0, outcome 1]`, which is not always YES first: read them through `LiveMarket::outcome_order`.

Times are cut to microseconds on entry (`Engine::accept`), which is what the engine log keeps.

Observed live (18 Nov 2026) and relied on: `/v2/trades` ignores `start` without a user (backfill pages newest-first and filters); initial `book` snapshots carry the time of the book's last change (ring ages by receive time and keeps the newest version); unsubscribe + subscribe yields a fresh `book`; `new_market` arrives for every market on Polymarket with no tags (hints are coalesced, `new_market_min_gap`).

## Tests

`detect` is checked against `fixtures/tier1/measurement.json`, which the Python research code also uses; change the fixture first, then both sides. Engine logic is tested through `step` with explicit times; slot translation on scripted streams on paused time; anything with real sockets (`pm_core::test_util::fake_ws`, wiremock) on real time with short timings, because the paused clock jumps while I/O is pending. `runtime::tests` runs the whole thing end to end and checks that a replay of its engine log gives the rows it wrote. `db::tests` need a Postgres (`DATABASE_URL`) and skip with a message without one; each works in a schema of its own.

## Code Style

Same as `crates/pm-core/AGENTS.md`: `invariant!` for anomalous conditions with an explicit recovery, about two assertions per function, no floats for money.

## Commands

Run from the repo root; from inside `crates/pm-live/`, drop the `live` prefix.

| Command | Purpose |
|---|---|
| `just live build` | Build the library and `pmlive` |
| `just live check` | Type-check all targets |
| `just live test [args]` | Run the tests |
| `just live db-up` | Start a local Postgres 16 in Docker for the database tests |
| `just live test-db [args]` | Run the database tests, on `DATABASE_URL` or else `db-up`'s Postgres |
| `just live bench` | Tier 1 latency; fails if the p99 reaches 1 ms |
| `just live lint` | Clippy, warnings as errors |
| `just live fmt` | Format |
| `just live ci` | Format check, lint and tests |
| `just live run <args>` | Run `pmlive`, e.g. `just live run run --config config/pmlive.example.toml` |
