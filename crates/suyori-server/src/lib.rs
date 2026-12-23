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
pub mod relay;
mod runtime;
pub mod state;
pub mod store;

pub use api::{build_ops_axum_router, build_public_axum_router, build_public_router};
pub use ops::build_ops_router;
pub use registry::PluginRegistry;
pub use relay::{build_relay_control_axum_router, build_relay_control_router};
pub use state::{CoreSecrets, CoreState};

#[cfg(test)]
mod tests {
    #[test]
    fn default_tls_provider_prefers_x25519_mlkem768() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let groups: Vec<_> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert!(
            groups.contains(&rustls::NamedGroup::X25519MLKEM768),
            "expected X25519MLKEM768 in aws-lc-rs kx_groups, got {groups:?}"
        );
        assert_eq!(
            groups.first(),
            Some(&rustls::NamedGroup::X25519MLKEM768),
            "expected X25519MLKEM768 to be the preferred key exchange group, got {groups:?}"
        );
    }
}

// Embed the in-memory fixtures only into the test harness. Release builds
// cannot construct a test store or start with a placeholder encryption key.
#[cfg(test)]
extern crate self as suyori_server;
#[cfg(test)]
#[path = "../tests/suites/integration.rs"]
mod integration;
#[cfg(test)]
#[path = "../tests/suites/sync_and_playback.rs"]
mod sync_and_playback;
#[cfg(test)]
#[path = "../tests/suites/v1_contract_freeze.rs"]
mod v1_contract_freeze;
