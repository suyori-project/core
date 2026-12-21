//! Configuration and schema validation errors.

use thiserror::Error;

/// Errors raised during configuration loading, JSON Schema validation, or topology verification.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Failed to read a configuration file from disk.
    #[error("failed to read {field}: {source}")]
    Io {
        /// Configuration entry that could not be read, without its value.
        field: String,
        /// Underlying I/O error.
        source: std::io::Error,
    },

    /// YAML syntax or typed deserialization error.
    #[error("invalid YAML configuration{0}")]
    Yaml(DocumentLocation),

    /// JSON conversion or schema compilation error.
    #[error("invalid JSON or typed configuration{0}")]
    Json(DocumentLocation),

    /// Document failed Draft 2020-12 JSON Schema validation.
    #[error("schema validation failed for `{schema}`:\n{}", errors.join("\n"))]
    SchemaValidation {
        /// Schema filename that rejected the document.
        schema: String,
        /// Rules that rejected the input.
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

/// Numeric context only. The original parser error can include raw mapping
/// keys or values, even when a higher-level message omits them.
#[derive(Debug)]
pub struct DocumentLocation(Option<(usize, usize)>);

impl std::fmt::Display for DocumentLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some((line, column)) = self.0 {
            write!(f, " at line {line}, column {column}")?;
        }
        Ok(())
    }
}

impl From<serde_norway::Error> for ConfigError {
    fn from(error: serde_norway::Error) -> Self {
        let location = error.location().map(|pos| (pos.line(), pos.column()));
        Self::Yaml(DocumentLocation(location))
    }
}

impl From<serde_json::Error> for ConfigError {
    fn from(error: serde_json::Error) -> Self {
        let location = (error.line() > 0).then(|| (error.line(), error.column()));
        Self::Json(DocumentLocation(location))
    }
}
