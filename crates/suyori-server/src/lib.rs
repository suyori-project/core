//! Suyori core ConnectRPC server runtime.
//!
//! Hosts the Public Client API on `server.public_listen` and strictly isolates the
//! read-only `OpsService` diagnostics contract on `server.ops_listen`. Contains zero
//! FFmpeg dependencies and zero operational configuration mutations.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod metrics;
pub mod ops;
pub mod public_api;
pub mod registry;
pub mod state;

pub use ops::build_ops_router;
pub use public_api::build_public_router;
pub use registry::PluginRegistry;
pub use state::CoreState;
