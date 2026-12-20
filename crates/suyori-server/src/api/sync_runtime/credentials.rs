//! Open only the selected profile's grant. Never include provider errors,
//! request bodies or bearer credentials in status messages.

use suyori_contracts::suyori::plugin::v1::{
    LibraryPluginServiceClient, RefreshTrackerOAuthRequest, TrackerAuthContext,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::registry::{PluginRegistry, chrono_to_proto_ts};
use crate::state::CoreState;
use crate::store::{StoredTrackerLink, TrackerTokenSecret};

pub(crate) fn seal(
    state: &CoreState,
    profile: Uuid,
    plugin: &str,
    secret: &TrackerTokenSecret,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    if secret.access_token.trim().is_empty() {
        return Err("provider returned an empty grant".into());
    }
    let bytes = serde_json::to_vec(secret).map_err(|_| "cannot encode tracker credentials")?;
    let aad = format!("tracker:{profile}:{plugin}");
    state.secrets.cipher.encrypt(&bytes, aad.as_bytes())
}

fn open(state: &CoreState, link: &StoredTrackerLink) -> Result<TrackerTokenSecret, String> {
    let aad = format!("tracker:{}:{}", link.profile_id, link.plugin_id);
    let bytes = state.secrets.cipher.decrypt(
        &link.encrypted_tokens_aead,
        &link.aead_nonce,
        aad.as_bytes(),
    )?;
    serde_json::from_slice(&bytes).map_err(|_| "invalid stored tracker credentials".into())
}

pub(super) async fn authorized(
    state: &CoreState,
    link: &mut StoredTrackerLink,
) -> Result<TrackerAuthContext, String> {
    let mut secret = open(state, link)?;
    let now = OffsetDateTime::now_utc().unix_timestamp();
    if secret
        .expires_at_unix
        .is_some_and(|expires| expires <= now + 60)
        && secret
            .refresh_token
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    {
        let rotation = state.store.lock_grant(link).await?;
        let request = RefreshTrackerOAuthRequest {
            refresh_token: secret.refresh_token.clone().unwrap_or_default(),
            redirect_uri: secret.redirect_uri.clone(),
            ..Default::default()
        };
        let auth = state
            .plugins
            .execute_guarded(&link.plugin_id, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = LibraryPluginServiceClient::new(http, cfg);
                client
                    .refresh_tracker_o_auth(request)
                    .await
                    .map_err(|_| "tracker renewal unavailable")?
                    .into_view()
                    .to_owned_message()
                    .auth
                    .into_option()
                    .ok_or_else(|| "provider omitted renewed grant".into())
            })
            .await
            .map_err(|_| "tracker grant renewal failed")?;
        if !auth.account_handle.trim().is_empty() && auth.account_handle != link.account_handle {
            return Err("provider changed the linked account".into());
        }
        secret.access_token = auth.access_token;
        if !auth.refresh_token.trim().is_empty() {
            secret.refresh_token = Some(auth.refresh_token);
        }
        secret.expires_at_unix = auth.expires_at.as_option().map(|v| v.seconds);
        if secret
            .expires_at_unix
            .is_some_and(|s| s <= OffsetDateTime::now_utc().unix_timestamp())
        {
            return Err("provider returned an expired grant".into());
        }
        let (ciphertext, nonce) = seal(state, link.profile_id, &link.plugin_id, &secret)?;
        rotation.commit(link, ciphertext, nonce).await?;
    }
    if secret.access_token.trim().is_empty() || secret.expires_at_unix.is_some_and(|s| s <= now) {
        return Err("tracker needs to be linked again".into());
    }
    Ok(TrackerAuthContext {
        account_handle: link.account_handle.clone(),
        access_token: secret.access_token,
        // Only the refresh RPC receives a refresh token.
        expires_at: secret
            .expires_at_unix
            .and_then(|s| OffsetDateTime::from_unix_timestamp(s).ok())
            .map(chrono_to_proto_ts)
            .into(),
        ..Default::default()
    })
}
