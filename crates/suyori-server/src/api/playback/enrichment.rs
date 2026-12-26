//! Subtitle and skip markers are best-effort. A track is usable only by its
//! owning profile while the associated playback session is active.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use suyori_contracts::connectrpc::{
    ConnectError, ErrorCode, RequestContext, Response, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    FetchSubtitleRequest, FetchSubtitleResponse, ResolvePlaybackResponse,
};
use suyori_contracts::suyori::plugin::v1::{
    FetchSubtitleRequest as PluginFetchSubtitleRequest, GetPlaybackSegmentsRequest,
    GetSubtitleCapabilitiesRequest, MediaSegment, PlaybackEnrichmentPluginServiceClient,
    SubtitleCapabilities, SubtitleTrack, SubtitlesPluginServiceClient,
};
use tokio::time::timeout;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::registry::PluginRegistry;
use crate::state::CoreState;
use crate::store::{
    ProfileRecord,
    playback_pg::{Access, Handle, PlaybackId, SubtitleRef},
};

mod hints;
use super::cleanup::PendingPlayback;
use super::discovery::Refs;
use super::helpers::{file_extension, infer_subtitle_lang, parse_uuid};
use super::source::storage_url;
pub(super) use hints::{SelectionHints, matched_file};

const MAX_PAYLOAD: usize = 16 * 1024 * 1024;
const ENRICHMENT_FAN_OUT: usize = 8;
const ENRICHMENT_CALL_TIMEOUT: Duration = Duration::from_millis(1500);

pub(super) struct RemoteEnrichment {
    provider_tracks: Vec<(String, Vec<SubtitleTrack>)>,
    segments: Vec<MediaSegment>,
}

fn register_track(
    pending: &mut PendingPlayback,
    track: &mut SubtitleTrack,
    reference: SubtitleRef,
) {
    let refs = &mut pending.resources.subtitles;
    track.track_id = format!("{}.{}", pending.id.id, refs.len());
    refs.push(reference);
}

pub(super) async fn register_storage_sidecars(
    state: &CoreState,
    hints: &SelectionHints<'_>,
    pending: &mut PendingPlayback,
    response: &mut ResolvePlaybackResponse,
) {
    let chosen = hints.chosen;
    let Some(storage) = hints.storage() else {
        return;
    };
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

pub(super) async fn fetch_remote(
    state: &CoreState,
    profile: &ProfileRecord,
    hints: &SelectionHints<'_>,
) -> RemoteEnrichment {
    let (provider_tracks, segments) = tokio::join!(
        provider_tracks(state, profile, hints),
        enrichment_segments(state, hints.refs),
    );
    RemoteEnrichment {
        provider_tracks,
        segments,
    }
}

pub(super) fn apply_remote(
    enrichment: RemoteEnrichment,
    pending: &mut PendingPlayback,
    response: &mut ResolvePlaybackResponse,
) {
    for (pid, tracks) in enrichment.provider_tracks {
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
    response.segments.extend(enrichment.segments);
}

async fn enrichment_segments(state: &CoreState, refs: &Refs) -> Vec<MediaSegment> {
    let plugins = state.plugins.by_category("playback_enrichment");
    if plugins.is_empty() {
        return Vec::new();
    }
    let mut results = stream::iter(plugins.into_iter().enumerate())
        .map(|(idx, plugin)| {
            let pid = plugin.config.id.clone();
            let req = GetPlaybackSegmentsRequest {
                media: Some(refs.media.clone()).into(),
                episode: refs.episode.clone().into(),
                ..Default::default()
            };
            async move {
                let segments = timeout(
                    ENRICHMENT_CALL_TIMEOUT,
                    state.plugins.execute_guarded(&pid, |cfg| async move {
                        let client = PlaybackEnrichmentPluginServiceClient::new(
                            PluginRegistry::http_client_for(&cfg)?,
                            cfg,
                        );
                        let response = client
                            .get_playback_segments(req)
                            .await
                            .map_err(|_| "segment lookup failed".to_string())?;
                        Ok(response.into_view().to_owned_message().segments)
                    }),
                )
                .await
                .ok()
                .and_then(Result::ok);
                (idx, pid, segments)
            }
        })
        .buffer_unordered(ENRICHMENT_FAN_OUT)
        .collect::<Vec<_>>()
        .await;
    results.sort_by_key(|(idx, _, _)| *idx);

    let mut out = Vec::new();
    for (_, pid, segments) in results {
        let Some(segments) = segments else {
            continue;
        };
        for mut segment in segments {
            if segment.start_seconds.is_finite()
                && segment.end_seconds.is_finite()
                && segment.start_seconds >= 0.0
                && segment.end_seconds > segment.start_seconds
            {
                segment.source_plugin_id = pid.clone();
                out.push(segment);
            }
        }
    }
    out
}

async fn provider_tracks(
    state: &CoreState,
    profile: &ProfileRecord,
    hints: &SelectionHints<'_>,
) -> Vec<(String, Vec<SubtitleTrack>)> {
    let providers = state.plugins.by_category("subtitles");
    if providers.is_empty() {
        return Vec::new();
    }
    let mut cap_results = stream::iter(providers.into_iter().enumerate())
        .map(|(idx, plugin)| {
            let pid = plugin.config.id.clone();
            async move {
                let caps = timeout(
                    ENRICHMENT_CALL_TIMEOUT,
                    state.plugins.execute_guarded(&pid, |cfg| async move {
                        let client = SubtitlesPluginServiceClient::new(
                            PluginRegistry::http_client_for(&cfg)?,
                            cfg,
                        );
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
                    }),
                )
                .await
                .ok()
                .and_then(Result::ok);
                (idx, pid, caps)
            }
        })
        .buffer_unordered(ENRICHMENT_FAN_OUT)
        .collect::<Vec<_>>()
        .await;
    cap_results.sort_by_key(|(idx, _, _)| *idx);

    let mut provider_algos: Vec<(String, Vec<String>)> = Vec::with_capacity(cap_results.len());
    let mut requested_algos: HashSet<String> = HashSet::new();
    for (_, pid, caps) in cap_results {
        let Some(caps) = caps else {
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
        provider_algos.push((pid, algos));
    }
    if provider_algos.is_empty() {
        return Vec::new();
    }
    let Ok((base_request, storage_hashes)) = timeout(
        ENRICHMENT_CALL_TIMEOUT,
        hints.request(
            state,
            &profile.preferred_subtitle_languages,
            &requested_algos,
        ),
    )
    .await
    else {
        return Vec::new();
    };

    let mut search_results = stream::iter(provider_algos.into_iter().enumerate())
        .map(|(idx, (pid, algos))| {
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
            async move {
                let tracks = timeout(
                    ENRICHMENT_CALL_TIMEOUT,
                    state.plugins.execute_guarded(&pid, |cfg| async move {
                        let client = SubtitlesPluginServiceClient::new(
                            PluginRegistry::http_client_for(&cfg)?,
                            cfg,
                        );
                        let response = client
                            .search_subtitles(req)
                            .await
                            .map_err(|_| "subtitle search failed".to_string())?;
                        Ok(response.into_view().to_owned_message().tracks)
                    }),
                )
                .await
                .ok()
                .and_then(Result::ok);
                (idx, pid, tracks)
            }
        })
        .buffer_unordered(ENRICHMENT_FAN_OUT)
        .collect::<Vec<_>>()
        .await;
    search_results.sort_by_key(|(idx, _, _)| *idx);

    search_results
        .into_iter()
        .filter_map(|(_, pid, tracks)| tracks.map(|t| (pid, t)))
        .collect()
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
