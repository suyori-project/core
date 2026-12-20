//! Resolve identity endpoints from declarative plugin bindings.

use super::{AuthServiceImpl, ConnectError, CoreState};

impl AuthServiceImpl {
    pub(super) fn provider(&self, requested: &str) -> Result<String, ConnectError> {
        identity_provider(&self.state, requested)
            .ok_or_else(|| ConnectError::failed_precondition("no matching identity provider"))
    }
}

/// Never route credentials or grants to an arbitrary plugin selected by the caller.
pub(super) fn identity_provider(state: &CoreState, requested: &str) -> Option<String> {
    let providers = state.plugins.by_category("identity");
    let provider = if requested.trim().is_empty() {
        match state
            .effective_config
            .config
            .identity
            .default_provider_plugin_id
            .as_deref()
        {
            Some(default) => default,
            None if providers.len() == 1 => &providers[0].config.id,
            None => return None,
        }
    } else {
        requested.trim()
    };
    providers
        .iter()
        .any(|entry| entry.config.id == provider)
        .then(|| provider.to_owned())
}
