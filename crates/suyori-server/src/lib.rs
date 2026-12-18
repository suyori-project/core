//! Suyori core ConnectRPC server runtime.
//!
//! Hosts the Public Client API on `server.public_listen` and strictly isolates the
//! read-only `OpsService` diagnostics contract on `server.ops_listen`. Contains zero
//! FFmpeg dependencies and zero operational configuration mutations.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod api;
pub mod auth_ctx;
pub mod metrics;
pub mod ops;
pub mod registry;
pub mod state;
pub mod store;

pub use api::{build_ops_axum_router, build_public_axum_router, build_public_router};
pub use ops::build_ops_router;
pub use registry::PluginRegistry;
pub use state::{CoreSecrets, CoreState};
