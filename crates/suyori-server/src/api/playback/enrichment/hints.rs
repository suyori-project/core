//! Subtitle lookups describe the selected original, even when playback is transformed.
//! Never derive a filename or hash from a stream URL, header or payload handle.
use super::super::discovery::{Candidates, Refs, StorageMatch};
use crate::{registry::PluginRegistry, state::CoreState, store::acquisition_pg::MatchedFile};
use std::collections::{HashMap, HashSet};
use suyori_contracts::{
    buffa::EnumValue,
    suyori::{
        common::v1::{ExternalId, MediaDomain},
        plugin::v1::{
            CandidateAvailability, SearchSubtitlesRequest, StatStorageItemRequest, StorageItem,
            StoragePluginServiceClient,
        },
    },
};
use suyori_domain::playback::RankedCandidate;

pub(in crate::api::playback) struct SelectionHints<'a> {
    pub refs: &'a Refs,
    pub candidates: &'a Candidates,
    pub chosen: &'a RankedCandidate,
    pub original_size: u64,
}

impl SelectionHints<'_> {
    pub(super) fn storage(&self) -> Option<&StorageMatch> {
        self.candidates
            .storage
            .get(&self.chosen.candidate.candidate_id)
    }

    pub(super) async fn request(
        &self,
        state: &CoreState,
        languages: &[String],
        requested_algorithms: &HashSet<String>,
    ) -> (SearchSubtitlesRequest, HashMap<String, String>) {
        let selected = &self.chosen.candidate;
        let mut request = context(self.refs, languages);
        let mut hashes = HashMap::new();
        if let Some(storage) = self.storage() {
            request.file_name = basename(&storage.video.path);
            hashes = storage_hashes(
                state,
                &selected.source_plugin_id,
                storage,
                requested_algorithms,
            )
            .await;
        } else if let Some(route) = self.candidates.releases.get(&selected.candidate_id)
            && route.source == selected.source_plugin_id
        {
            request.file_name = route
                .matched_file
                .as_ref()
                .and_then(|file| confirmed_name(file, self.original_size));
            if let Some(title) = label(&route.candidate.title) {
                request.release_title = title.to_owned();
            }
        }
        (request, hashes)
    }
}

fn context(refs: &Refs, languages: &[String]) -> SearchSubtitlesRequest {
    let mut media = refs.media.clone();
    let domain = media.domain;
    filter_ids(&mut media.external_ids, domain);
    let episode = refs
        .episode
        .clone()
        .filter(|ep| {
            ep.canonical_media_id == media.canonical_id
                && matches!(
                    domain.as_known(),
                    Some(MediaDomain::MEDIA_DOMAIN_SHOW | MediaDomain::MEDIA_DOMAIN_ANIME)
                )
        })
        .map(|mut ep| {
            filter_ids(&mut ep.external_ids, domain);
            ep
        });
    SearchSubtitlesRequest {
        media: Some(media).into(),
        episode: episode.into(),
        languages: languages.to_vec(),
        release_title: label(&refs.search_title).unwrap_or_default().to_owned(),
        ..Default::default()
    }
}

// A conflicted namespace is less reliable than a title or filename query.
// Keep distinct provider mappings in order, with movie and episode IDs separate.
fn filter_ids(ids: &mut Vec<ExternalId>, domain: EnumValue<MediaDomain>) {
    let mut seen = HashMap::new();
    let mut ambiguous = HashSet::new();
    ids.retain_mut(|id| {
        id.provider = id.provider.trim().to_ascii_lowercase();
        id.value = id.value.trim().to_owned();
        if id.domain != domain
            || id.provider.is_empty()
            || id.value.is_empty()
            || id.provider.len() > 128
            || id.value.len() > 256
            || !id
                .provider
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || !id
                .value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
        {
            return false;
        }
        if let Some(value) = seen.get(&id.provider) {
            if value != &id.value {
                ambiguous.insert(id.provider.clone());
            }
            return false;
        }
        id.source_plugin_id.clear();
        seen.insert(id.provider.clone(), id.value.clone());
        true
    });
    ids.retain(|id| !ambiguous.contains(&id.provider));
}

fn safe(text: &str) -> bool {
    if text.len() > 4096
        || text.chars().any(char::is_control)
        || text.contains(['?', '#', '=', '@'])
        || text
            .as_bytes()
            .windows(3)
            .any(|s| s[0] == b'%' && s[1..].iter().all(u8::is_ascii_hexdigit))
    {
        return false;
    }
    let lower = text.to_ascii_lowercase();
    ![
        "bearer ",
        "authorization:",
        "cookie:",
        "x-api-key:",
        "magnet:",
    ]
    .iter()
    .any(|s| lower.contains(s))
}

fn label(raw: &str) -> Option<&str> {
    let title = raw.trim();
    (!title.is_empty()
        && title.len() <= 1024
        && safe(raw)
        && !title.contains(['/', '\\'])
        && !title
            .split_once(':')
            .is_some_and(|(_, rest)| !rest.starts_with(' ')))
    .then_some(title)
}

fn basename(raw: &str) -> Option<String> {
    let path = raw.trim();
    let windows_drive = path.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && path.get(1..3).is_some_and(|s| matches!(s, ":/" | ":\\"));
    let path = if windows_drive { &path[2..] } else { path };
    if !safe(raw) || path.contains(':') || path.starts_with("//") {
        return None;
    }
    let name = path.rsplit(['/', '\\']).next()?.trim();
    let (stem, ext) = name.rsplit_once('.')?;
    (!stem.trim_matches([' ', '.']).is_empty()
        && name.len() <= 1024
        && matches!(
            ext.to_ascii_lowercase().as_str(),
            "mp4" | "mkv" | "m4v" | "mov" | "webm" | "avi" | "ts" | "m2ts"
        ))
    .then(|| name.to_owned())
}

pub(in crate::api::playback) fn matched_file(item: &CandidateAvailability) -> Option<MatchedFile> {
    let [only] = item.matched_file_names.as_slice() else {
        return None;
    };
    Some(MatchedFile {
        name: basename(only)?,
        size_bytes: item.matched_file_size_bytes,
    })
}

fn confirmed_name(file: &MatchedFile, original_size: u64) -> Option<String> {
    if let Some(size) = file.size_bytes
        && size != 0
        && original_size != 0
        && size != original_size
    {
        return None;
    }
    basename(&file.name)
}

fn normalize_algorithm(name: &str) -> Option<String> {
    let trimmed = name.trim().to_ascii_lowercase();
    (!trimmed.is_empty()
        && trimmed.len() <= 128
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)))
    .then_some(trimmed)
}

fn normalize_digest(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 256
        || trimmed.bytes().all(|b| b == b'0')
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return None;
    }
    if trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(trimmed.to_ascii_lowercase())
    } else {
        Some(trimmed.to_owned())
    }
}

fn collect_hashes(
    item: &StorageItem,
    allowed_algorithms: &HashSet<String>,
) -> HashMap<String, String> {
    let mut out: HashMap<String, String> = HashMap::new();
    let mut invalid: HashSet<String> = HashSet::new();
    for (raw_algo, raw_val) in &item.hashes {
        let Some(algo) = normalize_algorithm(raw_algo) else {
            continue;
        };
        if !allowed_algorithms.contains(&algo) {
            continue;
        }
        let Some(digest) = normalize_digest(raw_val) else {
            invalid.insert(algo);
            continue;
        };
        if let Some(existing) = out.get(&algo) {
            if !existing.eq_ignore_ascii_case(&digest) {
                invalid.insert(algo);
            }
        } else {
            out.insert(algo, digest);
        }
    }
    for algo in invalid {
        out.remove(&algo);
    }
    out
}

async fn storage_hashes(
    state: &CoreState,
    plugin: &str,
    storage: &StorageMatch,
    requested_algorithms: &HashSet<String>,
) -> HashMap<String, String> {
    let intersection: HashSet<String> = storage
        .hash_algorithms
        .iter()
        .filter(|algo| requested_algorithms.contains(*algo))
        .cloned()
        .collect();
    if intersection.is_empty() {
        return HashMap::new();
    }
    let selected = &storage.video;
    let listed = collect_hashes(selected, &intersection);
    if intersection.iter().all(|algo| listed.contains_key(algo)) {
        return listed;
    }
    // Some listings omit checksums. Ask only for this item after resolution.
    let Some(item) = state
        .plugins
        .execute_guarded(plugin, |cfg| async move {
            let client =
                StoragePluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            let response = client
                .stat_storage_item(StatStorageItemRequest {
                    item_id: selected.item_id.clone(),
                    ..Default::default()
                })
                .await
                .map_err(|_| "storage metadata unavailable".to_owned())?;
            Ok(response.into_view().to_owned_message().item.into_option())
        })
        .await
        .ok()
        .flatten()
    else {
        return listed;
    };
    if item.item_id != selected.item_id
        || item.path != selected.path
        || item.size_bytes != selected.size_bytes
        || item.modified_at != selected.modified_at
    {
        return HashMap::new();
    }
    collect_hashes(&item, &intersection)
}

#[cfg(test)]
mod tests;
