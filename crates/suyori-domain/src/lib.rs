//! Pure domain engines for Suyori:
//! - Strict 3-domain canonical media graph & metadata precedence merging
//! - 3-way diffing library sync with capability-safe degradation
//! - Parameterized PostgreSQL compiler & in-memory evaluator for SmartView AST + Shelves
//! - Release parser, guardrail ranker, and direct-play-first playback negotiator
//! - Infrastructure-agnostic Watch Together state machine
//! - Schema-validated portable `.tar.zst` NDJSON export/import archives

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod error;
pub mod export;
pub mod media;
pub mod playback;
pub mod smart_view;
pub mod sync;
pub mod watch_together;

pub use error::DomainError;
