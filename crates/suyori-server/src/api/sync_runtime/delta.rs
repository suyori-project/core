//! Do not interpret missing titles as deletions until every page has been
//! validated and every entry can be resolved to one title in this domain.
use std::collections::{HashMap, HashSet};

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::suyori::common::v1::ExternalId;
use suyori_contracts::suyori::plugin::v1::{
    LibraryPluginServiceClient, ListRemoteDeltaRequest, ListRemoteDeltaResponse,
    RemoteLibraryEntry, TrackerAuthContext,
};
use suyori_domain::media::MediaDomain;
use uuid::Uuid;

use super::{resolve_or_ingest_media_batch, tracker_io::validate_entry};
use crate::api::conversions::proto_domain_to_domain;
use crate::ops::to_proto_domain;
use crate::registry::PluginRegistry;
use crate::state::CoreState;

#[derive(Default)]
pub(super) struct Delta {
    pub entries: HashMap<Uuid, RemoteLibraryEntry>,
    pub deleted: HashSet<Uuid>,
    pub full: bool,
    pub cursor: Option<String>,
}

#[derive(Default)]
struct Pages {
    entries: Vec<RemoteLibraryEntry>,
    removed: Vec<ExternalId>,
    seen: HashSet<(String, String)>,
    tokens: HashSet<String>,
    full: Option<bool>,
    cursor: Option<String>,
}

impl Pages {
    fn accept(
        &mut self,
        domain: MediaDomain,
        page: ListRemoteDeltaResponse,
    ) -> Result<Option<String>, String> {
        if self
            .full
            .replace(page.is_full_snapshot)
            .is_some_and(|full| full != page.is_full_snapshot)
        {
            return Err("inconsistent tracker snapshot".into());
        }
        for entry in &page.upserted {
            validate_entry(entry)?;
            self.register(
                domain,
                entry.external_id.as_option().ok_or("missing external ID")?,
            )?;
        }
        for ext in &page.deleted {
            self.register(domain, ext)?;
        }
        self.entries.extend(page.upserted);
        self.removed.extend(page.deleted);
        if !page.next_cursor.trim().is_empty() {
            self.cursor = Some(page.next_cursor);
        }
        if page.next_page_token.is_empty() {
            return Ok(None);
        }
        if page.next_page_token.trim().is_empty()
            || !self.tokens.insert(page.next_page_token.clone())
        {
            return Err("invalid or repeated tracker page token".into());
        }
        Ok(Some(page.next_page_token))
    }

    fn register(&mut self, domain: MediaDomain, ext: &ExternalId) -> Result<(), String> {
        if proto_domain_to_domain(ext.domain) != Some(domain)
            || ext.value.trim().is_empty()
            || ext.provider.trim().is_empty()
            || !self
                .seen
                .insert((ext.provider.to_ascii_lowercase(), ext.value.clone()))
        {
            return Err("invalid or duplicate tracker external ID".into());
        }
        Ok(())
    }

    async fn resolve(self, state: &CoreState, domain: MediaDomain) -> Result<Delta, String> {
        let mut result = Delta {
            full: self.full == Some(true),
            cursor: self.cursor,
            ..Default::default()
        };
        let external: Vec<_> = self
            .entries
            .iter()
            .map(|e| (*e.external_id).clone())
            .collect();
        let resolved = resolve_or_ingest_media_batch(state, domain, &external).await?;
        for (ext, entry) in external.into_iter().zip(self.entries) {
            let id = resolved
                .get(&(ext.provider.to_ascii_lowercase(), ext.value))
                .ok_or("unresolved tracker entry")?;
            if result.entries.insert(*id, entry).is_some() {
                return Err("multiple tracker entries for one title".into());
            }
        }
        for ext in self.removed {
            if let Some(id) = state
                .store
                .find_media_by_external_id(&ext.provider.to_ascii_lowercase(), domain, &ext.value)
                .await?
                && (result.entries.contains_key(&id) || !result.deleted.insert(id))
            {
                return Err("conflicting tracker deletion".into());
            }
        }
        Ok(result)
    }
}

pub(super) async fn pull(
    state: &CoreState,
    plugin: &str,
    auth: &TrackerAuthContext,
    domain: MediaDomain,
    watermark: Option<&str>,
) -> Result<Delta, String> {
    let mut pages = Pages::default();
    let mut page_token = String::new();
    for _ in 0..64 {
        let request = ListRemoteDeltaRequest {
            auth: MessageField::some(auth.clone()),
            domain: EnumValue::from(to_proto_domain(domain)),
            since_cursor: watermark.unwrap_or_default().into(),
            page_token,
            ..Default::default()
        };
        let page = state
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
        match pages.accept(domain, page)? {
            Some(token) => page_token = token,
            None => return pages.resolve(state, domain).await,
        }
    }
    Err("tracker exceeded page budget".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use suyori_contracts::suyori::common::v1::WatchStatus;

    fn page(token: &str, full: bool) -> ListRemoteDeltaResponse {
        ListRemoteDeltaResponse {
            next_page_token: token.into(),
            is_full_snapshot: full,
            ..Default::default()
        }
    }
    fn row() -> RemoteLibraryEntry {
        RemoteLibraryEntry {
            external_id: MessageField::some(ExternalId {
                domain: to_proto_domain(MediaDomain::Anime).into(),
                provider: "mal".into(),
                value: "1".into(),
                ..Default::default()
            }),
            status: WatchStatus::WATCH_STATUS_WATCHING.into(),
            ..Default::default()
        }
    }
    #[test]
    fn snapshots_require_consistent_complete_pages() {
        let mut pages = Pages::default();
        let domain = MediaDomain::Anime;
        assert_eq!(
            pages.accept(domain, page("second", true)),
            Ok(Some("second".into()))
        );
        assert!(pages.accept(domain, page("second", true)).is_err());
        assert!(pages.accept(domain, page("", false)).is_err());
        let mut first = page("page", true);
        first.upserted.push(row());
        assert!(
            Pages::default()
                .accept(MediaDomain::Show, first.clone())
                .is_err()
        );
        let mut pages = Pages::default();
        pages.accept(domain, first.clone()).unwrap();
        let mut last = page("", true);
        last.deleted.push(row().external_id.into_option().unwrap());
        assert!(pages.accept(domain, last).is_err());
        first.upserted.push(row());
        assert!(Pages::default().accept(domain, first).is_err());
    }

    #[test]
    fn malformed_optional_fields_never_look_like_clears() {
        let mut entry = row();
        entry.score_normalized = Some(101);
        assert!(validate_entry(&entry).is_err());
        entry.score_normalized = Some(90);
        entry.clear_score = true;
        assert!(validate_entry(&entry).is_err());
        entry.score_normalized = None;
        entry.clear_notes = true;
        entry.notes = "conflicting".into();
        assert!(validate_entry(&entry).is_err());
        entry.notes.clear();
        assert!(validate_entry(&entry).is_ok());
    }
}
