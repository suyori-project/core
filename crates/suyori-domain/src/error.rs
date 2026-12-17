//! Domain error definitions.

use thiserror::Error;

/// Errors returned by pure domain engines.
#[derive(Debug, Error)]
pub enum DomainError {
    /// Cross-domain contamination or invariant violation.
    #[error("domain invariant violation: {0}")]
    DomainViolation(String),

    /// Unsupported or unsafe field/operator inside a SmartView AST.
    #[error("invalid SmartView query: {0}")]
    InvalidSmartView(String),

    /// Cyclic SmartView reference (`in_view` or `base_view_ref`).
    #[error("cyclic SmartView reference involving `{0}`")]
    CyclicSmartView(String),

    /// Watch Together optimistic concurrency conflict.
    #[error("room revision mismatch: expected {expected}, actual {actual}")]
    RevisionMismatch {
        /// Revision supplied by the caller.
        expected: u64,
        /// Current authoritative room revision.
        actual: u64,
    },

    /// Unauthorized Watch Together or profile action.
    #[error("forbidden: {0}")]
    Forbidden(String),

    /// Playback negotiation could not find any permitted delivery path.
    #[error("playback unavailable: {0}")]
    PlaybackUnavailable(String),

    /// Export archive creation or integrity verification failure.
    #[error("export archive error: {0}")]
    Export(String),

    /// Serialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Underlying configuration schema validation error.
    #[error("config schema validation error: {0}")]
    Config(#[from] suyori_config::ConfigError),
}
