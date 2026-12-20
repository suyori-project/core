//! Configuration and schema validation errors.

use thiserror::Error;

/// Errors raised during configuration loading, JSON Schema validation, or topology verification.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Failed to read a configuration file from disk.
    #[error("failed to read config file `{path}`: {source}")]
    Io {
        /// File path that could not be read.
        path: String,
        /// Underlying I/O error.
        source: std::io::Error,
    },

    /// YAML syntax or typed deserialization error.
    #[error("invalid YAML configuration: {0}")]
    Yaml(#[from] serde_norway::Error),

    /// JSON conversion or schema compilation error.
    #[error("schema internal error: {0}")]
    Json(#[from] serde_json::Error),

    /// Document failed Draft 2020-12 JSON Schema validation.
    #[error("schema validation failed for `{schema}`:\n{}", errors.join("\n"))]
    SchemaValidation {
        /// Schema filename that rejected the document.
        schema: String,
        /// Individual validation error paths and messages.
        errors: Vec<String>,
    },

    /// Invalid or ambiguous reference across declarative presentation bundles.
    #[error("invalid presentation: {0}")]
    InvalidPresentation(String),

    /// A playback binding does not identify an installed policy.
    #[error("invalid playback binding: {0}")]
    InvalidPlaybackBinding(String),

    /// Declared backend topology violates HA or consistency guarantees.
    #[error("incompatible infrastructure topology: {0}")]
    IncompatibleTopology(String),
}
