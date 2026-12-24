//! The live paper-trading system (components C2–C9 of the Phase 1 spec). So far: live ingest
//! (C2), the engine it feeds, the Tier 1 trigger (C3), forward marks and storage (C8).
//!
//! Async I/O tasks turn the outside world into [event::Envelope]s; one engine task consumes
//! them in order through a pure, deterministic [engine::Engine::step] and returns
//! [action::Action]s for the I/O side to carry out. Every envelope is written to the
//! [engine_log], so a run can be replayed.
//!
//! | Module | Contents |
//! | --- | --- |
//! | [config] | `pmlive.toml`: endpoints, HTTP budgets, ingest and engine settings |
//! | [variants] | `variants.toml`: the detectors to run |
//! | [event] | Envelopes and the events the engine consumes |
//! | [action] | What the engine asks the I/O side to do, and the rows it stores |
//! | [engine] | The engine: books and trust, registry view and slots, rolling volume, groups, marks, timers |
//! | [detect] | Tier 1 (C3): measuring a group of prints and evaluating the conditions on it |
//! | [ids] | Row ids: unique across runs, the same on replay |
//! | [ingest] | Websocket slots, the registry poll with fees, the volume backfill, the resolution poll |
//! | [engine_log] | Hourly JSONL log of every envelope, compressed when the hour closes |
//! | [sink] | Where persisted rows go: always to a JSONL file |
//! | [db] | Postgres: the writer, the pending marks a restart picks up, the importer |
//! | [replay] | Replaying a recorded run and comparing the rows |
//! | [runtime] | Wiring, the engine loop, the action executor and shutdown |

pub mod action;
pub mod config;
pub mod db;
pub mod detect;
pub mod engine;
pub mod engine_log;
pub mod event;
pub mod ids;
pub mod ingest;
pub mod replay;
pub mod runtime;
pub mod sink;
pub mod variants;

#[cfg(test)]
pub(crate) mod test_support;
