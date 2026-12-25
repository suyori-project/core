//! Subtitle and skip markers are best-effort. A track is usable only by its
//! owning profile while the associated playback session is active.

use std::collections::HashSet;
use std::sync::Arc;

use suyori_contracts::connectrpc::{
    ConnectError, ErrorCode, RequestContext, Response, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    FetchSubtitleRequest, FetchSubtitleResponse, ResolvePlaybackResponse,
};
use suyori_contracts::suyori::plugin::v1::{
    FetchSubtitleRequest as PluginFetchSubtitleRequest, GetPlaybackSegmentsRequest,
    GetSubtitleCapabilitiesRequest, PlaybackEnrichmentPluginServiceClient, SubtitleCapabilities,
    SubtitleTrack, SubtitlesPluginServiceClient,
};

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::{
    ProfileRecord,
    playback_pg::{Access, Handle, PlaybackId, SubtitleRef},
};

mod hints;
use super::cleanup::PendingPlayback;
use super::helpers::{file_extension, infer_subtitle_lang, parse_uuid};
use super::source::storage_url;
pub(super) use hints::{SelectionHints, matched_file};

const MAX_PAYLOAD: usize = 16 * 1024 * 1024;

fn register_track(
    pending: &mut PendingPlayback,
    track: &mut SubtitleTrack,
    reference: SubtitleRef,
) {
    let refs = &mut pending.resources.subtitles;
    track.track_id = format!("{}.{}", pending.id.id, refs.len());
    refs.push(reference);
}

pub(super) async fn enrich(
    state: &CoreState,
    profile: &ProfileRecord,
    hints: SelectionHints<'_>,
    pending: &mut PendingPlayback,
    response: &mut ResolvePlaybackResponse,
) {
    let refs = hints.refs;
    let chosen = hints.chosen;
    if let Some(storage) = hints.storage() {
        for sub in &storage.sidecars {
            let language = infer_subtitle_lang(&sub.path);
            let Some(format) = file_extension(&sub.path) else {
                continue;
            };
            let mut track = SubtitleTrack {
                label: format!("Sidecar ({})", language.to_uppercase()),
                language,
                format: format.into(),
                source_plugin_id: chosen.candidate.source_plugin_id.clone(),
                ..Default::default()
            };
            let item = Handle {
                plugin: track.source_plugin_id.clone(),
                id: sub.item_id.clone(),
            };
            if let Ok(signed) = storage_url(state, item.clone()).await {
                let content_type = match format {
                    "vtt" | "webvtt" => "text/vtt; charset=utf-8",
                    _ => "text/plain; charset=utf-8",
                };
                if let Ok(minted) = crate::relay::issue_grant(
                    state,
                    crate::relay::GrantRequest {
                        session_id: pending.id.id,
                        kind: crate::relay::TicketKind::Asset,
                        audience: crate::relay::GrantAudience::Public,
                        upstream_url: signed.url,
                        upstream_headers: signed.headers.into_iter().collect(),
                        content_type: Some(content_type.to_owned()),
                        content_length: None,
                        supports_byte_range: true,
                        upstream_expires_at: signed
                            .expires_at
                            .as_option()
                            .and_then(crate::api::conversions::proto_ts_to_offset),
                        session_expires_at: None,
                        allow_private_upstream: true,
                        timeout_profile: crate::relay::UpstreamTimeoutProfile::Direct,
                        renewal: Some(crate::relay::RenewalRecipe::Storage {
                            plugin: item.plugin.clone(),
                            item_id: item.id.clone(),
                        }),
                        path_suffix: None,
                        max_concurrent_streams: None,
                    },
                )
                .await
                {
                    pending.has_relay_grants = true;
                    track.url = Some(minted.url);
                }
            }
            register_track(
                pending,
                &mut track,
                SubtitleRef::Storage {
                    item,
                    format: format.into(),
                },
            );
            response.subtitles.push(track);
        }
    }

    provider_tracks(state, profile, &hints, pending, response).await;

    for plugin in state.plugins.by_category("playback_enrichment") {
        let pid = &plugin.config.id;
        let req = GetPlaybackSegmentsRequest {
            media: Some(refs.media.clone()).into(),
            episode: refs.episode.clone().into(),
            ..Default::default()
        };
        let Ok(segments) = state
            .plugins
            .execute_guarded(pid, |cfg| async move {
                let client = PlaybackEnrichmentPluginServiceClient::new(
                    PluginRegistry::http_client_for(&cfg)?,
                    cfg,
                );
                let response = client
                    .get_playback_segments(req)
                    .await
                    .map_err(|_| "segment lookup failed".to_string())?;
                Ok(response.into_view().to_owned_message().segments)
            })
            .await
        else {
            continue;
        };
        for mut segment in segments {
            if segment.start_seconds.is_finite()
                && segment.end_seconds.is_finite()
                && segment.start_seconds >= 0.0
                && segment.end_seconds > segment.start_seconds
            {
                segment.source_plugin_id = pid.clone();
                response.segments.push(segment);
            }
        }
    }
}

async fn provider_tracks(
    state: &CoreState,
    profile: &ProfileRecord,
    hints: &SelectionHints<'_>,
    pending: &mut PendingPlayback,
    response: &mut ResolvePlaybackResponse,
) {
    let providers = state.plugins.by_category("subtitles");
    if providers.is_empty() {
        return;
    }
    let mut provider_algos: Vec<(String, Vec<String>)> = Vec::with_capacity(providers.len());
    let mut requested_algos: HashSet<String> = HashSet::new();
    for plugin in &providers {
        let pid = &plugin.config.id;
        let Ok(caps) = state
            .plugins
            .execute_guarded(pid, |cfg| async move {
                let client =
                    SubtitlesPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
                match client
                    .get_subtitle_capabilities(GetSubtitleCapabilitiesRequest::default())
                    .await
                {
                    Ok(resp) => Ok(resp
                        .into_view()
                        .to_owned_message()
                        .capabilities
                        .into_option()
                        .unwrap_or_default()),
                    Err(err) if err.code == ErrorCode::Unimplemented => {
                        Ok(SubtitleCapabilities::default())
                    }
                    Err(_) => Err("subtitle capabilities failed".to_string()),
                }
            })
            .await
        else {
            continue;
        };
        let mut algos = Vec::new();
        for name in &caps.supported_hash_algorithms {
            let normalized = name.trim().to_ascii_lowercase();
            if !normalized.is_empty() && !algos.contains(&normalized) {
                requested_algos.insert(normalized.clone());
                algos.push(normalized);
            }
        }
        provider_algos.push((pid.clone(), algos));
    }
    if provider_algos.is_empty() {
        return;
    }
    let (base_request, storage_hashes) = hints
        .request(
            state,
            &profile.preferred_subtitle_languages,
            &requested_algos,
        )
        .await;
    for (pid, algos) in provider_algos {
        let mut req = base_request.clone();
        for algo in &algos {
            if let Some(digest) = storage_hashes.get(algo) {
                req.file_hashes.insert(algo.clone(), digest.clone());
            }
        }
        if req.file_hashes.len() == 1
            && let Some((_, only)) = req.file_hashes.iter().next()
        {
            req.file_hash = only.clone();
        }
        let Ok(tracks) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let client =
                    SubtitlesPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
                let response = client
                    .search_subtitles(req)
                    .await
                    .map_err(|_| "subtitle search failed".to_string())?;
                Ok(response.into_view().to_owned_message().tracks)
            })
            .await
        else {
            continue;
        };
        for mut track in tracks.into_iter().filter(|t| !t.track_id.trim().is_empty()) {
            let upstream = Handle {
                plugin: pid.clone(),
                id: track.track_id.clone(),
            };
            track.source_plugin_id = pid.clone();
            track.url = None;
            track.font_urls.clear();
            register_track(pending, &mut track, SubtitleRef::Provider(upstream));
            response.subtitles.push(track);
        }
    }
}

pub(super) async fn fetch_subtitle_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: FetchSubtitleRequest,
) -> ServiceResult<FetchSubtitleResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let missing = || ConnectError::not_found("subtitle track not found");
    let (session, index) = req.track_id.split_once('.').ok_or_else(missing)?;
    let id = PlaybackId {
        user: caller.user_id,
        profile: profile.profile_id,
        id: parse_uuid(session, "playback_session_id")?,
    };
    let handles = state
        .store
        .playback_resources(id, &state.secrets.cipher, Access::Read)
        .await
        .map_err(|_| ConnectError::internal("subtitle session lookup failed"))?
        .ok_or_else(missing)?;
    let index: usize = index.parse().map_err(|_| missing())?;
    let track = handles
        .subtitles
        .into_iter()
        .nth(index)
        .ok_or_else(missing)?;
    let plugin = match &track {
        SubtitleRef::Storage { item, .. } | SubtitleRef::Provider(item) => &item.plugin,
    };
    if !req.source_plugin_id.is_empty() && req.source_plugin_id != *plugin {
        return Err(missing());
    }
    let unavailable = || ConnectError::unavailable("subtitle provider unavailable");
    let result = match track {
        SubtitleRef::Storage { item, format } => {
            let signed = storage_url(state, item).await.map_err(|_| unavailable())?;
            let mut request = state.http_client.get(signed.url);
            for (name, value) in signed.headers {
                request = request.header(name, value);
            }
            let mut stream = request.send().await.map_err(|_| unavailable())?;
            if !stream.status().is_success() {
                return Err(unavailable());
            }
            let mut payload = Vec::new();
            while let Some(chunk) = stream.chunk().await.map_err(|_| unavailable())? {
                if payload.len() + chunk.len() > MAX_PAYLOAD {
                    return Err(ConnectError::resource_exhausted("subtitle too large"));
                }
                payload.extend_from_slice(&chunk);
            }
            let content_type = if format == "vtt" {
                "text/vtt; charset=utf-8"
            } else {
                "text/plain; charset=utf-8"
            };
            FetchSubtitleResponse {
                format,
                content_type: content_type.into(),
                payload,
                ..Default::default()
            }
        }
        SubtitleRef::Provider(handle) => {
            let fetched = state
                .plugins
                .execute_guarded(&handle.plugin, |cfg| async move {
                    let client = SubtitlesPluginServiceClient::new(
                        PluginRegistry::http_client_for(&cfg)?,
                        cfg,
                    );
                    let resp = client
                        .fetch_subtitle(PluginFetchSubtitleRequest {
                            track_id: handle.id,
                            ..Default::default()
                        })
                        .await
                        .map_err(|_| "subtitle retrieval failed".to_string())?;
                    Ok(resp.into_view().to_owned_message())
                })
                .await
                .map_err(|_| unavailable())?;
            FetchSubtitleResponse {
                format: fetched.format,
                content_type: fetched.content_type,
                payload: fetched.payload,
                ..Default::default()
            }
        }
    };
    if result.payload.is_empty() || result.payload.len() > MAX_PAYLOAD {
        return Err(unavailable());
    }
    Ok(Response::new(result))
}
