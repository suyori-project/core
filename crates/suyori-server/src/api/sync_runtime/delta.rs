//! A tracker snapshot is safe for deletion reconciliation only after every
//! page has been read and resolved in the requested domain.

use std::collections::{HashMap, HashSet};

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::plugin::v1::{
    LibraryPluginServiceClient, ListRemoteDeltaRequest, TrackerAuthContext,
};
use suyori_domain::{media::MediaDomain, sync::LibraryEntryState};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{resolve_or_ingest_media_batch, tracker_io::remote_entry_to_state};
use crate::api::conversions::proto_domain_to_domain;
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;

#[derive(Default)]
pub(super) struct Delta {
    pub entries: HashMap<Uuid, (String, LibraryEntryState)>,
    pub deleted: HashSet<Uuid>,
    pub full: bool,
    pub cursor: Option<String>,
}

pub(super) async fn pull(
    state: &CoreState,
    plugin: &str,
    auth: &TrackerAuthContext,
    domain: MediaDomain,
    watermark: Option<&str>,
    now: OffsetDateTime,
) -> Result<Delta, String> {
    let mut result = Delta::default();
    let mut tokens = HashSet::new();
    let mut page_token = String::new();
    for _ in 0..64 {
        let request = ListRemoteDeltaRequest {
            auth: MessageField::some(auth.clone()),
            domain: EnumValue::from(to_proto_domain(domain)),
            since_cursor: watermark.unwrap_or_default().into(),
            page_token,
            ..Default::default()
        };
        let delta = state
            .plugins
            .execute_guarded(plugin, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = LibraryPluginServiceClient::new(http, cfg);
                let resp = client
                    .list_remote_delta(request)
                    .await
                    .map_err(|_| "tracker pull failed")?;
                Ok(resp.into_view().to_owned_message())
            })
            .await
            .map_err(|_| "tracker pull unavailable")?;
        result.full |= delta.is_full_snapshot;
        if !delta.next_cursor.trim().is_empty() {
            result.cursor = Some(delta.next_cursor);
        }
        let external = delta
            .upserted
            .iter()
            .map(|rem| {
                rem.external_id
                    .as_option()
                    .filter(|id| {
                        proto_domain_to_domain(id.domain) == Some(domain)
                            && !id.value.is_empty()
                            && !id.provider.is_empty()
                    })
                    .cloned()
                    .ok_or("invalid tracker external ID")
            })
            .collect::<Result<Vec<_>, _>>()?;
        let resolved = resolve_or_ingest_media_batch(state, domain, &external).await?;
        for (ext, entry) in external.into_iter().zip(delta.upserted) {
            let media = resolved
                .get(&(ext.provider.to_ascii_lowercase(), ext.value))
                .ok_or("unresolved tracker entry")?;
            let value = remote_entry_to_state(&entry, now);
            result
                .entries
                .insert(*media, (entry.remote_entry_id, value));
        }
        for ext in delta.deleted {
            if proto_domain_to_domain(ext.domain) != Some(domain) {
                return Err("invalid deletion domain".into());
            }
            if let Some(media) = state
                .store
                .find_media_by_external_id(&ext.provider.to_ascii_lowercase(), domain, &ext.value)
                .await?
            {
                result.deleted.insert(media);
            }
        }
        if delta.next_page_token.trim().is_empty() {
            return Ok(result);
        }
        page_token = delta.next_page_token;
        if !tokens.insert(page_token.clone()) {
            return Err("tracker repeated a page token".into());
        }
    }
    Err("tracker exceeded page budget".into())
}
