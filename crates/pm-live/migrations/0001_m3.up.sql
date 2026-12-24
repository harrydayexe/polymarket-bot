-- The rows of M3. Every table has the run that wrote it; times are UTC to the microsecond.
-- Nothing refers to another table by foreign key: rows come in batches, can be imported out of
-- order, and a missing parent must not lose its children.
-- Decimals are rounded to the six places of their column; the records file keeps them all.

-- One run of pmlive.
CREATE TABLE runs (
    run_id       text PRIMARY KEY,
    started_at   timestamptz NOT NULL,
    mode         text NOT NULL,
    code_version text NOT NULL,          -- git commit, "-dirty" if built from changed sources
    config_hash  text NOT NULL,          -- SHA-256 of config, in hex
    config       jsonb NOT NULL          -- {"pmlive": …, "variants": …}, defaults filled in
);

-- Every market ever tracked, as last seen.
CREATE TABLE markets (
    condition_id  text PRIMARY KEY,
    run_id        text NOT NULL,         -- that last saw it change
    first_seen_at timestamptz NOT NULL,
    seen_at       timestamptz NOT NULL,  -- when these details were seen
    question      text NOT NULL,
    slug          text,
    event_id      text,
    tags          text[] NOT NULL,
    yes_token     text NOT NULL,
    no_token      text NOT NULL,
    outcome_order text,                  -- yes_no or no_yes: which outcome has index 0
    start_date    timestamptz,
    end_date      timestamptz,
    neg_risk      boolean NOT NULL,
    tick_size     numeric(20, 6),
    liquidity_usd numeric(20, 6),
    fees_enabled  boolean,
    details       jsonb NOT NULL         -- everything above and the rest, as in the records file
);

-- The fee parameters in force from seen_at, one row per change.
CREATE TABLE market_fees (
    condition_id            text NOT NULL,
    seen_at                 timestamptz NOT NULL,
    run_id                  text NOT NULL,
    rate                    numeric(10, 6) NOT NULL,
    exponent                bigint NOT NULL,
    source                  text NOT NULL, -- gamma, clob, fallback or fallback_conservative
    fee_exponent_unverified boolean NOT NULL,
    PRIMARY KEY (condition_id, seen_at)
);

-- Every closed group of prints, measured.
CREATE TABLE print_groups (
    group_id            uuid PRIMARY KEY,
    run_id              text NOT NULL,
    condition_id        text NOT NULL,
    event_id            text,
    category            text,
    bought_token        text NOT NULL,
    outcome             text NOT NULL,   -- Yes or No: the outcome bought
    side_ws             text NOT NULL,   -- BUY or SELL, as the websocket reported the first print
    tx_hashes           text[] NOT NULL,
    first_exchange_ts   timestamptz NOT NULL,
    last_exchange_ts    timestamptz NOT NULL,
    first_recv_ts       timestamptz NOT NULL,
    last_recv_ts        timestamptz NOT NULL,
    closed_at           timestamptz NOT NULL,
    n_prints            integer NOT NULL,
    shares              numeric(20, 6) NOT NULL,
    notional            numeric(20, 6) NOT NULL,
    vwap                numeric(20, 6),
    mid_before          numeric(20, 6),
    mid_after           numeric(20, 6),
    best_bid_before     numeric(20, 6),
    best_ask_before     numeric(20, 6),
    depth5c_before      numeric(20, 6),
    vol24h              numeric(20, 6) NOT NULL,
    vol_window_complete boolean NOT NULL,
    impact_logit        double precision,
    impact_cents        numeric(20, 6),
    trusted             boolean NOT NULL,
    dup_cross_token     integer NOT NULL,
    direction_conflict  integer NOT NULL,
    flags               text[] NOT NULL,
    before_snapshot_id  uuid,            -- book_snapshots, for candidates
    after_snapshot_id   uuid
);
CREATE INDEX print_groups_closed_at ON print_groups (closed_at);
CREATE INDEX print_groups_condition ON print_groups (condition_id, closed_at);

-- One detector's verdict on one group.
CREATE TABLE tier1_evals (
    group_id    uuid NOT NULL,
    detector_id text NOT NULL,
    run_id      text NOT NULL,
    outcome     text NOT NULL,
    c1          boolean,                 -- each condition; null if it could not be evaluated
    c2          boolean,
    c3          boolean,
    c4          boolean,
    c5          boolean,
    PRIMARY KEY (group_id, detector_id)
);
CREATE INDEX tier1_evals_outcome ON tier1_evals (detector_id, outcome);

-- The top of one token's book at a moment.
CREATE TABLE book_snapshots (
    snapshot_id uuid PRIMARY KEY,
    run_id      text NOT NULL,
    token_id    text NOT NULL,
    purpose     text NOT NULL,           -- group_before or group_after
    exchange_ts timestamptz,
    recv_ts     timestamptz NOT NULL,
    bids        jsonb NOT NULL,          -- [{"price": "0.19", "size": "500"}, …], best first
    asks        jsonb NOT NULL
);

-- The price of a token some time after its subject.
CREATE TABLE marks (
    mark_id      uuid PRIMARY KEY,
    run_id       text NOT NULL,          -- that scheduled it
    subject_kind text NOT NULL,          -- group: print_groups
    subject_id   uuid NOT NULL,
    condition_id text NOT NULL,
    token_id     text NOT NULL,
    horizon      text NOT NULL,          -- 15m, 1h, 6h, 24h or resolution
    anchor_at    timestamptz NOT NULL,
    due_at       timestamptz,            -- null for resolution
    status       text NOT NULL,          -- pending, ok, one_sided, untrusted or unsubscribed
    taken_run_id text,                   -- the run that took it, after a restart another one
    taken_at     timestamptz,
    mid          numeric(20, 6),
    best_bid     numeric(20, 6),
    best_ask     numeric(20, 6),
    payout       numeric(20, 6),         -- per share, for resolution
    source       text,                   -- websocket or data_api, for resolution
    UNIQUE (subject_kind, subject_id, horizon),
    CHECK ((status = 'pending') = (taken_at IS NULL))
);
CREATE INDEX marks_pending ON marks (due_at) WHERE status = 'pending';

-- What a market's shares paid out, from the first source to say.
CREATE TABLE resolutions (
    condition_id  text PRIMARY KEY,
    run_id        text NOT NULL,
    winning_token text,                  -- null in a split
    payout_yes    numeric(20, 6) NOT NULL,
    payout_no     numeric(20, 6) NOT NULL,
    resolved_at   timestamptz NOT NULL,
    source        text NOT NULL          -- websocket or data_api
);

-- Counters and measurements of the runs themselves.
CREATE TABLE metrics (
    run_id    text NOT NULL,
    record_no bigint NOT NULL,           -- the row's place in the run's records file, from 0
    name      text NOT NULL,
    at        timestamptz NOT NULL,
    value     double precision NOT NULL,
    labels    jsonb NOT NULL,
    UNIQUE (run_id, record_no)           -- metrics have no key of their own
);
CREATE INDEX metrics_name_at ON metrics (name, at);
