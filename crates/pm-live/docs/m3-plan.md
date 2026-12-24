# M3 implementation plan: Tier 1 trigger, forward marks, Postgres

Written 24 Dec 2026 against `cs-paper` at `7c7e4f0`. Covers milestone M3 of the Phase 1 spec: component C3 and the parts of C8 it needs. The spec is not in this repository, so the definitions this work depends on are repeated in §2.

**Goal.** `pmlive` runs unattended in shadow mode. It stores every group of trades it sees, decides which are Tier 1 candidates, and records how the price moved afterwards.

**Not in M3.** Wallet identity and features (C4), scoring (C5), strategies (C6, O1), risk gate and paper fills (C7), variants (C9).

| PR | Delivers | Result |
| --- | --- | --- |
| 1 | Pure `measure` and `evaluate`, golden fixture | Tier 1 rules are proven in isolation |
| 2 | Grouper and Tier 1 wired into the engine, new records | A shadow run writes candidates to JSONL |
| 3 | Forward marks, log retention, systemd unit | **Deploy: forward data starts accruing** |
| 4 | Postgres sink, restart recovery, importer | Marks survive restarts; data is queryable |

Data collection starts after PR 3 on the existing `JsonlSink`. PR 4 imports those files, so nothing collected early is lost.

---

## 1. Before starting

### 1.1 Owner decisions

From the Phase 1 spec. This plan assumes all three as written.

- [ ] **D2:** all notionals are in dollars of the outcome bought (a sell of YES at p is a buy of NO at 1 − p). *Needed for PR 1.*
- [ ] **D3:** the pre-trade book is the newest version with an exchange timestamp strictly before the group's first trade. *Needed for PR 2.*
- [ ] **D4:** the websocket `side` is provisional; the Data API side corrects it in C4. *Needed for PR 2.*

§7 lists further choices made by this plan.

### 1.2 One-hour live run (closes M2, tests D3)

```sh
just live run run --config config/pmlive.example.toml
```

Check that:

- the market count matches the archiver's, give or take markets that joined between polls
- there is no `untrusted_token_alarm` metric
- every market has a fee source

Then look at the ordering metric, which is `price_change` exchange time minus trade exchange time:

```sh
jq -r 'select(.record.table == "metric" and .record.name == "ws_trade_vs_price_change_ms")
       | [.record.labels.order, .record.value] | @tsv' pmlive-data/records/<run_id>.jsonl
```

**D3 holds if the difference is almost never negative.** A negative value means the book change is stamped *before* the trade that caused it, so "strictly before the trade" would return a post-trade book. Expect a little noise, because the metric matches on price within 2 s and can pick up unrelated changes. If negatives are common, stop and revisit D3 before PR 2. PR 1 is not affected.

---

## 2. Definitions

**Groups** (`pm_core::normalize::Grouper`, already built). Trades in one market form a group if they share a transaction hash, or buy the same outcome within 250 ms at a non-falling price. A group closes after 250 ms of receive time with no new trade.

**Books.** Always the *bought* token's own book.

| Term | Definition |
| --- | --- |
| Before | `TokenBook::version_before(first trade's exchange_ts)` |
| After | The current book at group close, if a version with `exchange_ts` ≥ the last trade's has been applied. Otherwise wait up to 2 s for one; failing that, use the current book and flag `no_post_update` |
| Midpoint | (best bid + best ask) / 2; undefined if either side is empty |
| `depth5c_before` | Σ size × price over asks priced ≤ best ask + 0.05, in the before book |
| `vol24h` | Volume of the YES/NO pair over 24 h, ending just before the group's first trade |
| `impact_logit` | logit(`mid_after`) − logit(`mid_before`) |

**Tier 1 conditions** (defaults for detector `d1`):

| | Condition | Boundary |
| --- | --- | --- |
| c1 | notional ≥ 0.20 × `depth5c_before` | inclusive |
| c2 | notional ≥ 0.02 × `vol24h` | inclusive |
| c3 | market is tagged politics or geopolitics | |
| c4 | `mid_before` < 0.25 | strict |
| c5 | 0.15 ≤ \|`impact_logit`\| ≤ 0.90 | inclusive |

**Outcome**, first match wins:

1. `Untrusted`: the book was untrusted at any point between group open and measurement.
2. `NoPreBook`: no before book exists.
3. `Failed`: any condition that can be evaluated is false. The exception is c5 failing only because impact is above the upper bound.
4. `OneSidedBook`: a midpoint is undefined, and everything that can be evaluated passed.
5. `OverUpperBound`: only the upper impact bound failed.
6. `Queued`: all five hold.

`Queued`, `OverUpperBound` and `OneSidedBook` groups are **candidates**: they get book snapshots and forward marks.

---

## 3. PR 1: Tier 1 logic

Pure functions only. No engine changes.

### Files

| File | Change |
| --- | --- |
| `crates/pm-live/src/detect/mod.rs` | New module; add to `lib.rs` |
| `crates/pm-live/src/detect/measure.rs` | `Measurement`, `GroupContext`, `measure` |
| `crates/pm-live/src/detect/tier1.rs` | `Tier1Config`, `Tier1Outcome`, `Tier1Eval`, `evaluate` |
| `fixtures/tier1/measurement.json` | New golden cases, schema `tier1-measurement.v1` |
| `fixtures/README.md` | Describe the new file |
| `crates/pm-live/benches/tier1.rs` | Latency benchmark |

### Interface

```rust
/// What the engine captured around one group.
pub struct GroupContext {
    /// Bought token's book strictly before the first trade.
    pub before: Option<BookVersion>,
    /// Bought token's book after the last trade.
    pub after: Option<BookVersion>,
    /// Trusted continuously from group open to measurement.
    pub trusted: bool,
    pub no_post_update: bool,
    pub vol24h: Usd,
    pub vol_window_complete: bool,
}

pub fn measure(
    group: &PrintGroup,
    context: &GroupContext,
    market: &MarketInfo,
    config: &MeasureConfig,   // depth_cents = 5
) -> Result<Measurement, InvariantViolation>;

pub fn evaluate(m: &Measurement, config: &Tier1Config) -> Tier1Eval;

pub struct Tier1Eval {
    pub outcome: Tier1Outcome,
    /// c1..c5; `None` where the condition could not be evaluated.
    pub conditions: [Option<bool>; 5],
}
```

`Measurement` fields:

- **Identity:** `condition_id`, `event_id`, `category`, `bought_token`, `outcome`, `side_ws`, `tx_hashes`
- **Times:** first and last `exchange_ts`, first and last `recv_ts`, `closed_at`
- **Size:** `n_prints`, `shares`, `notional`, `vwap`
- **Book:** `mid_before`, `mid_after`, `best_bid_before`, `best_ask_before`, `depth5c_before`
- **Context:** `vol24h`, `vol_window_complete`, `impact_logit`, `impact_cents`
- **Quality:** `trusted`, `dup_cross_token`, `direction_conflict`, `flags`

### Rules

- `evaluate` reads only the `Measurement`, so any decision can be recomputed later from stored rows. Round money to 6 places in `measure`, and compare the rounded values in `evaluate`.
- Reuse `OrderBook::mid`, `OrderBook::depth_within` and `units::logit`. Do not reimplement them.
- Money stays `Decimal`. Only logits and `impact_logit` are `f64`.
- An empty ask side before the trade gives a depth of 0, so c1 passes and the group ends as `OneSidedBook` (if c2 and c3 hold).
- An incomplete volume window is still evaluated, and stays visible in `vol_window_complete`.

### Tests

Worked example for the first fixture case. Market volume is $10,000.

| | Bids | Asks |
| --- | --- | --- |
| Before | 0.19 | 0.21 × 1000, 0.24 × 1000, 0.26 × 1000 |
| After | 0.22 | 0.24 × 500, 0.26 × 1000 |

A sweep buys 1000 at 0.21 and 500 at 0.24:

- notional 330, vwap 0.22
- depth 710, so the c1 threshold is 142; the c2 threshold is 200
- mid 0.20 → 0.23, `impact_cents` 3, `impact_logit` 0.177983
- outcome `Queued`

| Case | Expected |
| --- | --- |
| Sell YES at 0.82 | Buy NO at 0.18; depth, mids and c4 use the NO book |
| Notional 0.199 × depth, then 0.200 × depth | c1 fails, then passes |
| `mid_before` exactly 0.25 | c4 fails |
| Impact 0.14 | `Failed` on c5 |
| Impact 0.95 | `OverUpperBound` |
| Impact 0.95 and c2 false | `Failed` |
| Market not tagged politics or geopolitics | `Failed` on c3 |
| Asks empty before | `OneSidedBook` |
| Asks empty after | `OneSidedBook`; c4 still evaluated |
| One-sided and c2 false | `Failed` |
| No before book | `NoPreBook` |
| Untrusted and no before book | `Untrusted` |
| Volume window incomplete | Evaluated normally |
| Two configs, `theta_depth` 0.20 and 0.10 | One measurement, two results |

Compare decimals exactly and floats within 1e-9. Keep fixture impacts off the exact 0.15 and 0.90 boundaries, and test those in Rust by setting `impact_logit` directly.

### Done when

- [ ] All fixture cases pass and `just ci` is green.
- [ ] `measure` plus five `evaluate` calls take under 1 ms (p99) on a 50-level book.

---

## 4. PR 2: wire Tier 1 into the engine

### 4.1 Changes to existing types

| Where | Change | Why |
| --- | --- | --- |
| `Grouper::push` (`pm-core`) | Return the closed groups *and* what happened to this trade: `Joined { seq, opened }`, or nothing if it was dropped as a duplicate | The engine must know when a group **opens** |
| `TokenBook` | Add `trust_epoch: u64`, incremented in `distrust_from` | Detects a book that lost trust and regained it mid-group |
| `Engine::new` | Take `run_id` and the detector list | IDs must be the same on replay |
| `Timer` | Add `CloseGroups` and `PostBook { seq }` | See 4.2 |
| `Record` | Add `Run`, `PrintGroup`, `Tier1Eval`, `BookSnapshot` | See 4.4 |

Only `pm-core`'s own tests call `Grouper::push` today, so changing its return type is safe.

### 4.2 Flow

1. **Trade arrives** (`on_trade`). It is already normalised. Push it to the grouper, then record it in the volume as now.
2. **Group opens.** Capture at once, keyed by `seq`:
   - the before book of the bought token, and of its sibling (C4 needs that to re-measure if the side turns out wrong)
   - the bought token's trust state and `trust_epoch`
   - `vol24h` and whether its window is complete
3. **Trade joins.** Schedule `CloseGroups` at receive time + 250 ms.
4. **`CloseGroups` fires.** Call `grouper.advance(now)`. For each closed group, measure now if `has_version_since(last_exchange_ts)`. Otherwise park it under its bought token and schedule `PostBook` at + 2 s.
5. **Book update.** After applying it, measure any group parked on that token whose condition is now met.
6. **`PostBook` fires.** If the group is still parked, measure with the current book and set `no_post_update`.
7. **Measured.** Emit one `PrintGroup` record, one `Tier1Eval` per detector and, for candidates, the before and after `BookSnapshot`s.

Use timers rather than ticks to close groups. `step` fires due timers *before* applying the incoming event, so the current book is then exactly the book at close time. Ticks would be up to 100 ms late.

### 4.3 Traps

- **Capture the before book on open, not on close.** The ring holds 5 s or 256 versions, and a long sweep can outlive it.
- **Do not count the group in its own baseline.** `ConditionVolume::total(at)` includes trades stamped at `at`. Query at the first trade's `exchange_ts` − 1 µs.
- **Guard very late trades.** `total` returns an error for times older than the volume slack (10 min), and an engine error stops the run. If a group's first trade is that old, skip the query, flag `stale_print` and treat the group as `Untrusted`.
- **Out-of-order joins.** A trade joining by hash can be stamped earlier than the group's first. If so, look up the before book and volume again at the earlier time, and keep the original book if the ring has nothing older.
- **Market removed mid-group.** `on_registry` drops the books. Drop that market's open and parked groups too, and count them in a metric.
- **Shutdown.** Count unfinished groups in a metric and drop them.
- **Determinism.** Use ordered maps for anything that produces actions.

### 4.4 Records, IDs and config

- **IDs.** UUIDv7 built from the engine's time plus the first 10 bytes of SHA-256(`run_id`, record kind, `seq`). They are unique across runs and identical on replay.
- **`Run`**, written first in every run: `run_id`, `started_at`, `mode`, `code_version` (git SHA, plus `-dirty` if needed), `config_hash`, full config as JSON.
- **`PrintGroup`** for **every** closed group: the ID, the `Measurement`, and optional snapshot IDs.
- **`Tier1Eval`:** group ID, detector ID, outcome, conditions.
- **`BookSnapshot`** for candidates only: top 20 levels per side, exchange and receive times, purpose.

Add `config/variants.toml`, which C9 later extends and the Python funnel estimate also reads:

```toml
[[detector]]
id = "d1"
tier1 = { theta_depth = 0.20, theta_vol = 0.02, categories = ["politics", "geopolitics"], p_max = 0.25, impact_min = 0.15, impact_max = 0.90 }
```

Point to it with `variants` under `[run]`, resolved like `fee_table`. Put `group_window` (250 ms), `depth_cents` (5) and `post_book_wait` (2 s) under `[engine]`, because all detectors share one measurement.

### Tests

Through `Engine::step` with explicit times, like the existing engine tests:

| Case | Expected |
| --- | --- |
| Single qualifying buy | One group, one `Queued` result, two snapshots |
| `price_change` arrives before its trade | `mid_before` comes from the version before both |
| Trade arrives before its `price_change` | Waits, then measures on that update |
| No update after the trade | Measured at + 2 s with `no_post_update` |
| Sweep lasting over 5 s | Before book is still the one at open |
| Group's own size | `vol24h` excludes every trade in the group |
| Connection drops and recovers while parked | `Untrusted` |
| Trade stamped 11 minutes ago | `stale_print`, `Untrusted`, and the run continues |
| Market removed with an open group | No record, metric incremented, no error |
| Failed group | `PrintGroup` and `Tier1Eval` written, no snapshots |
| Two detectors | One `PrintGroup`, two `Tier1Eval`s |

Extend the end-to-end test in `runtime/tests.rs` with trades, and check that replaying its log gives identical actions, IDs included. Add a property test to the grouper: every trade ends up in exactly one group or is counted as a duplicate.

### Done when

- [ ] `just ci` is green and the archiver's tests are unchanged.
- [ ] A one-hour live shadow run writes groups and evaluations, and replaying its log reproduces them.
- [ ] You have hand-checked five candidates from that run against their snapshots.

---

## 5. PR 3: forward marks and first deployment

### 5.1 Marks

When a group is a candidate for any detector, schedule five marks on the bought token: `15m`, `1h`, `6h`, `24h` and `resolution`. Anchor the first four to the group's `closed_at`.

| Status | Meaning |
| --- | --- |
| `pending` | Not due yet |
| `ok` | Midpoint recorded, with best bid and ask |
| `one_sided` | One side of the book was empty |
| `untrusted` | Book not trusted at the due time, or the process was down |
| `unsubscribed` | Market no longer tracked |

- Add `Timer::Mark { mark_id }`, plus `MarkScheduled` and `MarkTaken` records.
- Never fill a missed mark from later data.
- One group gets one set of marks, however many detectors selected it.

### 5.2 Resolution

`on_resolved` handles the websocket message, but that message is missed if the process is down or the market has left the universe. Politics markets can take months to resolve, so some will be missed.

- Emit `Action::PollResolutions` hourly for markets with a pending resolution mark, at most 20 IDs per request.
- Serve it with `DataClient::get_resolutions(ResolutionSelector::Conditions(..))` on the `data_bulk` budget.
- Return the answer as a new `Event::Resolutions`, so it goes through the engine log.
- Take the payout from `payouts` (micro-USDC per share), which also covers split resolutions. The order is `[outcome0, outcome1]`, which is **not always** YES then NO, while `MarketTokens` has already lost the original order. Carry the order through from Gamma, and test a market listed as No/Yes.
- The websocket and the poll can both report a resolution. The first one wins.

### 5.3 Running unattended

- **Engine log retention.** The log holds the same traffic as the archive, which measured about 3 GB/day compressed, and nothing deletes it. Add `engine_log_retention` (default 14 days) that removes closed `.zst` hours. Never delete `records/`.
- **systemd.** Add `crates/pm-live/deploy/pmlive.service`, modelled on `archiver/deploy/archiver.service`. Use a separate user, `/var/lib/pmlive` and `/etc/pmlive/`, with absolute paths for `fee_table` and `variants`.
- **README** with install, upgrade and log commands.

### Tests

| Case | Expected |
| --- | --- |
| Candidate at T | Marks at T + 15 min, 1 h, 6 h and 24 h, in order |
| Failed group | No marks |
| Book one-sided or untrusted at the due time | That status, no midpoint |
| Market removed before 24 h | `unsubscribed` |
| Resolves by websocket, then by poll | One resolution mark, first source kept |
| Split resolution | Payout 0.5 |
| Market listed No/Yes | Payout goes to the right token |
| Replay | Same marks and statuses |
| Retention | Old closed hours deleted; the open hour and `records/` kept |

### Done when

- [ ] Deployed beside the archiver, and the archiver is unaffected.
- [ ] After 24 h, every candidate older than 24 h has four marks that are not `pending`.
- [ ] Disk growth has been measured and fits the host.

**Known limit until PR 4:** a restart loses pending marks. Avoid needless restarts, and note the time of any that happen.

---

## 6. PR 4: Postgres

### 6.1 Schema

Migrations go in `crates/pm-live/migrations/`, using `sqlx`. Times are `timestamptz`, money is `numeric(20,6)`, fee rates are `numeric(10,6)`. Every table has `run_id`.

| Table | Key | Source |
| --- | --- | --- |
| `runs` | `run_id` | `Run` |
| `markets` | `condition_id` | `Market` (latest details, first `first_seen_at`) |
| `market_fees` | `condition_id`, `seen_at` | `MarketFees` |
| `print_groups` | `group_id` | `PrintGroup` |
| `tier1_evals` | `group_id`, `detector_id` | `Tier1Eval` |
| `book_snapshots` | `snapshot_id` | `BookSnapshot` |
| `marks` | `mark_id`; unique on subject and horizon | `MarkScheduled`, then `MarkTaken` |
| `resolutions` | `condition_id` | `Resolution` |
| `metrics` | none; index on `name`, `at` | `Metric` |

Give `marks` a `subject_kind` column now (only `group` in M3), because C4, C7 and C9 add other kinds. The remaining tables arrive with the components that fill them.

### 6.2 Writer

- `PgSink` implements `RecordSink`. `write` puts the record on a bounded queue, and one task writes batches at least every 250 ms.
- **Keep `JsonlSink` running alongside it.** It is the recovery copy if Postgres is down.
- Make every write idempotent, so batches can be retried and files imported twice.
- Retry with backoff when Postgres is unreachable. If the queue fills, stop the run with an error rather than dropping rows.
- Drain the queue on clean shutdown, within the existing limit.

### 6.3 Restart recovery

1. Before the engine starts, read the pending marks from Postgres.
2. Send them as the first envelope, `Event::MarksRestored`. They must go through the engine log, or replay stops matching the live run.
3. Marks already overdue become `untrusted`. The rest are scheduled again.
4. Pending resolution marks are picked up by the next hourly poll.

### 6.4 Importer

`pmlive import <records.jsonl>...` loads files written before PR 4. Import them in time order, with `pmlive` stopped, before its first Postgres run. That run then restores or expires whatever was still pending.

### 6.5 Tooling

- `just live db-up` (Docker, `postgres:16`) and `just live test-db`.
- `just ci` must not need Docker. Without `DATABASE_URL`, database tests are skipped with a clear message.
- Read the connection string from the environment, never from `pmlive.toml`, so it stays out of `runs.config`.

### Tests

| Case | Expected |
| --- | --- |
| Migrations | Apply from empty; down then up is clean |
| Round trip | Every record type reads back equal, decimals exact |
| 10,000 records, then clean shutdown | None lost |
| Postgres stops and returns | Writer catches up, no duplicates |
| Import the same file twice | Same row counts |
| Stop at T + 30 min, restart at T + 2 h | 1 h mark `untrusted`; 6 h mark taken on time |
| Replay of a run that restored marks | Identical actions |

### Done when

- [ ] The JSONL collected since PR 3 is imported, and row counts match the files.
- [ ] After a 24 h run, every candidate has its group, both snapshots, an evaluation per detector and four completed marks.
- [ ] A deliberate restart keeps future marks.

---

## 7. Choices this plan makes

Where the spec was silent or inconsistent. Overturn any of them before the PR named.

| # | Choice | Reason | PR |
| --- | --- | --- | --- |
| 1 | New outcome `NoPreBook` | The spec says such groups are not evaluated but gives them no outcome | 1 |
| 2 | `OneSidedBook` only if every condition that can be evaluated passes | Otherwise every tiny trade in a one-sided market becomes a candidate with marks | 1 |
| 3 | `category` is `geopolitics` if the market has that tag, otherwise `politics` | Markets can carry both, and one stored value is needed | 1 |
| 4 | Grouping window and depth width are shared, not per detector | Each group is measured only once | 2 |
| 5 | Snapshots for candidates only | Every group still stores its mids, best prices and depth | 2 |
| 6 | `ResolveIdentity` is left to C4 | Nothing would handle it yet | 2 |
| 7 | Marks are anchored to `closed_at` | It is on the same clock as the books being sampled | 3 |
| 8 | Hourly resolution poll | The websocket message alone will miss some | 3 |
| 9 | Deploy on JSONL before Postgres exists | Forward data cannot be collected later | 3 |

## 8. After M3

Compare the daily candidate count with the Python funnel estimate (P2). If they differ by more than a factor of ten, find out why before building C4. Then go to M4: wallet identity and features (C4) and scoring (C5), which also needs the missing `config/cohort_params.provisional.json`.
