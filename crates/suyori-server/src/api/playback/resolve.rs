//! Playback candidate discovery, release intelligence, delivery negotiation, and subtitle lookup.

use std::collections::HashMap;
use std::sync::Arc;

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use suyori_contracts::suyori::api::v1::{
    RankedStreamOption, ResolvePlaybackRequest, ResolvePlaybackResponse,
};
use suyori_contracts::suyori::common::v1::{
    CanonicalRef, DeliveryMode as ProtoDeliveryMode, EpisodeKind as ProtoEpisodeKind, EpisodeRef,
    ExternalId, HdrProfile,
};
use suyori_contracts::suyori::plugin::v1::{
    AnalyzeCandidatesRequest, AvailabilityState, CheckAvailabilityRequest,
    GetPlaybackSegmentsRequest, GetStorageDirectUrlRequest, IndexerPluginServiceClient,
    ListStorageItemsRequest, MediaStreamDescriptor, PlaybackEnrichmentPluginServiceClient,
    ReleaseCandidate, ReleaseIntelligencePluginServiceClient, ResolveStreamRequest,
    SearchByIdsRequest, SearchSubtitlesRequest, SourcePluginServiceClient,
    StoragePluginServiceClient, SubtitleTrack, SubtitlesPluginServiceClient,
};
use suyori_domain::media::{CanonicalMedia, EpisodeKind};
use suyori_domain::playback::{
    CandidateAvailabilityState, CandidateInput, ClientProfile, DeliveryMode,
    FallbackDecisionRecord, FallbackTraceRecord, IntelSignal, RankedCandidate, StreamSpec,
    negotiate_delivery, parse_release_title, rank_candidates,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::ops::{to_proto_delivery_mode, to_proto_domain};
use crate::registry::PluginRegistry;
use crate::state::{ActivePlaybackSession, CoreState, ResolvedSubtitleRef};

use super::super::conversions::trace_to_proto;
use super::helpers::{
    file_extension, infer_subtitle_lang, match_sidecar_subtitles, match_storage_videos,
    normalize_container, parse_uuid, protocol_name, resolve_target_episode,
};
use super::session::release_source_session_best_effort;

struct StorageMatch {
    plugin_id: String,
    path: String,
    size_bytes: u64,
    direct_url: String,
    headers: HashMap<String, String>,
    sidecar_subtitles: Vec<(String, String, String, String)>, // (track_id, path, format, direct_url)
}

pub(super) async fn resolve_playback_impl(
    state: &Arc<CoreState>,
    ctx: RequestContext,
    req: ResolvePlaybackRequest,
) -> ServiceResult<ResolvePlaybackResponse> {
    let caller = require_caller(state, &ctx).await?;
    let profile = require_owned_profile(state, &caller, &req.profile_id).await?;
    let media_id = parse_uuid(&req.canonical_media_id, "canonical_media_id")?;
    let media = state
        .store
        .get_media(media_id)
        .await
        .map_err(|e| ConnectError::internal(format!("get_media failed: {e}")))?
        .ok_or_else(|| ConnectError::not_found("canonical media not found"))?;

    let episodes = state
        .store
        .list_episodes(media_id)
        .await
        .unwrap_or_default();
    let episode = resolve_target_episode(&req.canonical_episode_id, &episodes)?;

    let client_proto = req.client.into_option().unwrap_or_default();
    let client_profile = ClientProfile {
        direct_containers: if client_proto.direct_containers.is_empty() {
            vec!["mp4".into(), "webm".into(), "mkv".into()]
        } else {
            client_proto.direct_containers.clone()
        },
        video_codecs: if client_proto.video_codecs.is_empty() {
            vec!["h264".into(), "hevc".into(), "av1".into(), "vp9".into()]
        } else {
            client_proto.video_codecs.clone()
        },
        audio_codecs: if client_proto.audio_codecs.is_empty() {
            vec!["aac".into(), "opus".into(), "eac3".into(), "flac".into()]
        } else {
            client_proto.audio_codecs.clone()
        },
        subtitle_formats: client_proto.subtitle_formats.clone(),
        hdr_profiles: vec!["sdr".into(), "hdr10".into(), "hlg".into()],
        max_height: client_proto.max_height,
        supports_direct_redirect: client_proto.supports_direct_redirect,
    };

    let ranking_profile = state
        .effective_config
        .config
        .ranking_profiles
        .values()
        .next()
        .cloned()
        .unwrap_or_default();
    let delivery_policy = state
        .effective_config
        .config
        .delivery_policies
        .values()
        .next()
        .cloned()
        .unwrap_or_default();

    state.metrics.playback_resolutions_total.inc();

    let mut candidates: Vec<CandidateInput> = Vec::new();
    let mut storage_matches: HashMap<String, StorageMatch> = HashMap::new();
    let mut release_candidates: HashMap<String, (String, ReleaseCandidate)> = HashMap::new();

    // 1. Probe `storage` plugins for local/mounted files and sidecar subtitles.
    for storage_plugin in state.plugins.by_category("storage") {
        let pid = storage_plugin.config.id.clone();
        if let Ok(items) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = StoragePluginServiceClient::new(http, cfg);
                let resp = client
                    .list_storage_items(ListStorageItemsRequest::default())
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message().items)
            })
            .await
        {
            let matched_videos = match_storage_videos(&items, &media, episode.as_ref());
            for video in matched_videos {
                let item_id = video.item_id.clone();
                let Ok(direct) = state
                    .plugins
                    .execute_guarded(&pid, |cfg| async move {
                        let http = PluginRegistry::http_client_for(&cfg)?;
                        let client = StoragePluginServiceClient::new(http, cfg);
                        let resp = client
                            .get_storage_direct_url(GetStorageDirectUrlRequest {
                                item_id,
                                ttl_seconds: 3600,
                                ..Default::default()
                            })
                            .await
                            .map_err(|e| e.to_string())?;
                        Ok(resp.into_view().to_owned_message())
                    })
                    .await
                else {
                    continue;
                };

                // Discover sidecar `.vtt`/`.ass`/`.srt` files in the same directory or matching stem.
                let mut sidecars = Vec::new();
                for sub_item in match_sidecar_subtitles(&items, &video.path) {
                    let sub_id = sub_item.item_id.clone();
                    if let Ok(sub_url) = state
                        .plugins
                        .execute_guarded(&pid, |cfg| async move {
                            let http = PluginRegistry::http_client_for(&cfg)?;
                            let client = StoragePluginServiceClient::new(http, cfg);
                            let resp = client
                                .get_storage_direct_url(GetStorageDirectUrlRequest {
                                    item_id: sub_id,
                                    ttl_seconds: 3600,
                                    ..Default::default()
                                })
                                .await
                                .map_err(|e| e.to_string())?;
                            Ok(resp.into_view().to_owned_message().url)
                        })
                        .await
                    {
                        let fmt = file_extension(&sub_item.path).unwrap_or("vtt").to_owned();
                        sidecars.push((
                            format!("sidecar:{}:{}", pid, sub_item.item_id),
                            sub_item.path.clone(),
                            fmt,
                            sub_url,
                        ));
                    }
                }

                let cand_id = format!("storage:{}:{}", pid, video.item_id);
                candidates.push(CandidateInput {
                    candidate_id: cand_id.clone(),
                    title: video.path.clone(),
                    protocol: "storage_path".into(),
                    size_bytes: video.size_bytes,
                    availability: CandidateAvailabilityState::InstantCached,
                    source_plugin_id: pid.clone(),
                });
                storage_matches.insert(
                    cand_id,
                    StorageMatch {
                        plugin_id: pid.clone(),
                        path: video.path,
                        size_bytes: video.size_bytes,
                        direct_url: direct.url,
                        headers: direct.headers.into_iter().collect(),
                        sidecar_subtitles: sidecars,
                    },
                );
            }
        }
    }

    // 2. Probe `indexer` + `source` plugins for remote candidates.
    let ext_ids_proto: Vec<ExternalId> = media
        .external_ids
        .iter()
        .map(|e| ExternalId {
            provider: e.provider.clone(),
            domain: EnumValue::from(to_proto_domain(e.domain)),
            value: e.value.clone(),
            confidence: e.confidence,
            ..Default::default()
        })
        .collect();
    let canonical_ref_proto = CanonicalRef {
        canonical_id: media.canonical_id.to_string(),
        domain: EnumValue::from(to_proto_domain(media.domain)),
        external_ids: ext_ids_proto.clone(),
        ..Default::default()
    };
    let indexer_ref_proto = build_indexer_canonical_ref(&media, &ext_ids_proto);
    let ep_ref_proto = episode.as_ref().map(|e| EpisodeRef {
        canonical_episode_id: e.canonical_episode_id.to_string(),
        canonical_media_id: e.canonical_media_id.to_string(),
        kind: EnumValue::from(match e.kind {
            EpisodeKind::Special => ProtoEpisodeKind::EPISODE_KIND_SPECIAL,
            EpisodeKind::Credit => ProtoEpisodeKind::EPISODE_KIND_CREDIT,
            EpisodeKind::Trailer => ProtoEpisodeKind::EPISODE_KIND_TRAILER,
            EpisodeKind::Parody => ProtoEpisodeKind::EPISODE_KIND_PARODY,
            EpisodeKind::Other => ProtoEpisodeKind::EPISODE_KIND_OTHER,
            EpisodeKind::Regular => ProtoEpisodeKind::EPISODE_KIND_REGULAR,
        }),
        season_number: e.season_number,
        episode_number: e.episode_number,
        absolute_number: e.absolute_number,
        ..Default::default()
    });

    let mut indexed_candidates: Vec<ReleaseCandidate> = Vec::new();
    for indexer in state.plugins.by_category("indexer") {
        let pid = indexer.config.id.clone();
        let media_ref = indexer_ref_proto.clone();
        let ep_clone = ep_ref_proto.clone();
        if let Ok(found) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = IndexerPluginServiceClient::new(http, cfg);
                let resp = client
                    .search_by_ids(SearchByIdsRequest {
                        media: MessageField::some(media_ref),
                        episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                        include_season_packs: true,
                        max_results: 50,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message().candidates)
            })
            .await
        {
            indexed_candidates.extend(found);
        }
    }

    if !indexed_candidates.is_empty() {
        for source_plugin in state.plugins.by_category("source") {
            let spid = source_plugin.config.id.clone();
            let cands_clone = indexed_candidates.clone();
            let ep_clone = ep_ref_proto.clone();
            if let Ok(avails) = state
                .plugins
                .execute_guarded(&spid, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = SourcePluginServiceClient::new(http, cfg);
                    let resp = client
                        .check_availability(CheckAvailabilityRequest {
                            candidates: cands_clone,
                            episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(resp.into_view().to_owned_message().items)
                })
                .await
            {
                let avail_map: HashMap<String, AvailabilityState> = avails
                    .into_iter()
                    .map(|a| {
                        (
                            a.candidate_id,
                            a.state
                                .as_known()
                                .unwrap_or(AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE),
                        )
                    })
                    .collect();
                for cand in &indexed_candidates {
                    let state_enum = avail_map
                        .get(&cand.candidate_id)
                        .copied()
                        .unwrap_or(AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE);
                    let mapped_avail = match state_enum {
                        AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED => {
                            CandidateAvailabilityState::InstantCached
                        }
                        AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE => {
                            CandidateAvailabilityState::OnDemandStreamable
                        }
                        AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED => {
                            CandidateAvailabilityState::UncachedDownloadRequired
                        }
                        _ => CandidateAvailabilityState::Unavailable,
                    };
                    let key = format!("source:{spid}:{}", cand.candidate_id);
                    candidates.push(CandidateInput {
                        candidate_id: key.clone(),
                        title: cand.title.clone(),
                        protocol: protocol_name(cand.protocol).into(),
                        size_bytes: cand.size_bytes,
                        availability: mapped_avail,
                        source_plugin_id: spid.clone(),
                    });
                    release_candidates.insert(key, (spid.clone(), cand.clone()));
                }
            }
        }
    }

    // 3. Collect release intelligence signals (best-effort).
    let mut intel_signals: Vec<IntelSignal> = Vec::new();
    if !indexed_candidates.is_empty() {
        for intel in state.plugins.by_category("release_intelligence") {
            let ipid = intel.config.id.clone();
            let cands_clone = indexed_candidates.clone();
            let media_ref = canonical_ref_proto.clone();
            let ep_clone = ep_ref_proto.clone();
            if let Ok(sigs) = state
                .plugins
                .execute_guarded(&ipid, |cfg| async move {
                    let http = PluginRegistry::http_client_for(&cfg)?;
                    let client = ReleaseIntelligencePluginServiceClient::new(http, cfg);
                    let resp = client
                        .analyze_candidates(AnalyzeCandidatesRequest {
                            media: MessageField::some(media_ref),
                            episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                            candidates: cands_clone,
                            ..Default::default()
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(resp.into_view().to_owned_message().signals)
                })
                .await
            {
                for s in sigs {
                    for key in release_candidates.keys() {
                        if key.ends_with(&format!(":{}", s.candidate_id)) {
                            intel_signals.push(IntelSignal {
                                candidate_id: key.clone(),
                                signal_key: s.signal_key.clone(),
                                score_delta_hint: s.score_delta_hint,
                                badges: s.badges.clone(),
                            });
                        }
                    }
                }
            }
        }
    }

    let (ranked, mut prior_decisions) = rank_candidates(
        &candidates,
        &intel_signals,
        &ranking_profile,
        &client_profile,
        &delivery_policy,
    );

    if ranked.is_empty() {
        return Err(ConnectError::not_found(
            "no playable media candidates matched ranking guardrails for this title/episode",
        ));
    }

    let has_transform_worker = !state.plugins.by_category("playback_transform").is_empty();
    let preferred_idx = select_candidate_index(
        &ranked,
        req.preferred_option_id.as_deref(),
        has_transform_worker,
    );
    let chosen = &ranked[preferred_idx];
    if !has_transform_worker
        && req
            .preferred_option_id
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
        && preferred_idx > 0
    {
        prior_decisions.push(FallbackDecisionRecord {
            step: "direct_play_preference".into(),
            candidate_id: chosen.candidate.candidate_id.clone(),
            outcome: "selected".into(),
            reason: format!(
                "preferred direct-playable candidate (predicted {:?}) over higher-scored `{}` (predicted {:?}) because no playback_transform worker is configured",
                chosen.predicted_mode,
                ranked[0].candidate.candidate_id,
                ranked[0].predicted_mode,
            ),
        });
    }

    // 4. Resolve chosen candidate into a concrete stream descriptor + sidecar subtitles.
    let mut subtitle_tracks: Vec<SubtitleTrack> = Vec::new();
    let (mut primary_stream, source_plugin_for_session, source_session_id) = if let Some(sm) =
        storage_matches.get(&chosen.candidate.candidate_id)
    {
        let parsed = parse_release_title(&sm.path);
        let container = parsed
            .container
            .or_else(|| file_extension(&sm.path).map(normalize_container))
            .unwrap_or_else(|| "mp4".into());
        let session_id = format!("sess_{}", Uuid::now_v7());

        for (tid, path, fmt, url) in &sm.sidecar_subtitles {
            let lang = infer_subtitle_lang(path);
            subtitle_tracks.push(SubtitleTrack {
                track_id: tid.clone(),
                language: lang.clone(),
                label: format!("Sidecar ({})", lang.to_uppercase()),
                format: fmt.clone(),
                hearing_impaired: false,
                forced: false,
                source_plugin_id: sm.plugin_id.clone(),
                match_confidence: Some(1.0),
                ..Default::default()
            });
            state.subtitle_refs.write().await.insert(
                (profile.profile_id, tid.clone()),
                ResolvedSubtitleRef {
                    track_id: tid.clone(),
                    profile_id: profile.profile_id,
                    format: fmt.clone(),
                    language: lang,
                    direct_url: Some(url.clone()),
                    plugin_id: None,
                    provider_subtitle_id: None,
                },
            );
        }

        let stream = MediaStreamDescriptor {
            session_id: session_id.clone(),
            delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
            stream_url: sm.direct_url.clone(),
            required_headers: sm.headers.clone().into_iter().collect(),
            container,
            video_codec: parsed.video_codec.unwrap_or_else(|| "h264".into()),
            audio_codec: parsed.audio_codec.unwrap_or_else(|| "aac".into()),
            hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
            width: 1920,
            height: parsed.height.unwrap_or(1080),
            size_bytes: sm.size_bytes,
            supports_byte_range: true,
            expires_at: MessageField::none(),
            ..Default::default()
        };
        (stream, None, None)
    } else if let Some((spid, cand)) = release_candidates.get(&chosen.candidate.candidate_id) {
        let cand_clone = cand.clone();
        let ep_clone = ep_ref_proto.clone();
        let allow_uncached = !ranking_profile.cached_only;
        let prefer_redirect = delivery_policy.prefer_direct_redirect;
        let stream = state
            .plugins
            .execute_guarded(spid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = SourcePluginServiceClient::new(http, cfg);
                let resp = client
                    .resolve_stream(ResolveStreamRequest {
                        candidate: MessageField::some(cand_clone),
                        episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                        allow_uncached,
                        prefer_direct_redirect: prefer_redirect,
                        raw_payload: Vec::new(),
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                resp.into_view()
                    .to_owned_message()
                    .stream
                    .into_option()
                    .ok_or_else(|| "source plugin returned empty stream".into())
            })
            .await
            .map_err(|e| ConnectError::unavailable(format!("source ResolveStream failed: {e}")))?;
        let src_sess = stream.session_id.clone();
        (stream, Some(spid.clone()), Some(src_sess))
    } else {
        return Err(ConnectError::internal("selected candidate vanished"));
    };

    let spec = StreamSpec {
        source_plugin_id: chosen.candidate.source_plugin_id.clone(),
        container: normalize_container(&primary_stream.container),
        video_codec: if primary_stream.video_codec.is_empty() {
            "h264".into()
        } else {
            primary_stream.video_codec.to_ascii_lowercase()
        },
        audio_codec: if primary_stream.audio_codec.is_empty() {
            "aac".into()
        } else {
            primary_stream.audio_codec.to_ascii_lowercase()
        },
        hdr_profile: "sdr".into(),
        height: primary_stream.height,
        supports_direct_redirect: primary_stream.delivery_mode
            == EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT),
    };

    let now = OffsetDateTime::now_utc();
    let trace = match negotiate_delivery(
        &spec,
        &client_profile,
        &delivery_policy,
        None,
        prior_decisions.clone(),
        now,
    ) {
        Ok(trace) => trace,
        Err(err) => {
            if let (Some(pid), Some(src_sess)) =
                (source_plugin_for_session.as_deref(), source_session_id)
            {
                release_source_session_best_effort(state, pid, src_sess).await;
            }
            let failure_trace = build_negotiation_failure_trace(
                &spec,
                &client_profile,
                chosen.predicted_mode,
                prior_decisions,
                &err.to_string(),
                now,
            );
            state
                .record_playback_trace(Some(profile.profile_id), Some(media_id), failure_trace)
                .await;
            return Err(ConnectError::failed_precondition(err.to_string()));
        }
    };

    primary_stream.delivery_mode = EnumValue::from(to_proto_delivery_mode(trace.selected_mode));

    // 5. Optional subtitles & skip-segment enrichment plugins (best-effort).
    let canonical_ref = CanonicalRef {
        canonical_id: media.canonical_id.to_string(),
        domain: EnumValue::from(to_proto_domain(media.domain)),
        external_ids: ext_ids_proto.clone(),
        ..Default::default()
    };
    for sub_plugin in state.plugins.by_category("subtitles") {
        let pid = sub_plugin.config.id.clone();
        let cref = canonical_ref.clone();
        let ep_clone = ep_ref_proto.clone();
        let langs = profile.preferred_subtitle_languages.clone();
        let title = chosen.candidate.title.clone();
        if let Ok(tracks) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = SubtitlesPluginServiceClient::new(http, cfg);
                let resp = client
                    .search_subtitles(SearchSubtitlesRequest {
                        media: MessageField::some(cref),
                        episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                        languages: langs,
                        release_title: title,
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message().tracks)
            })
            .await
        {
            for mut t in tracks {
                t.source_plugin_id = pid.clone();
                state.subtitle_refs.write().await.insert(
                    (profile.profile_id, t.track_id.clone()),
                    ResolvedSubtitleRef {
                        track_id: t.track_id.clone(),
                        profile_id: profile.profile_id,
                        format: t.format.clone(),
                        language: t.language.clone(),
                        direct_url: None,
                        plugin_id: Some(pid.clone()),
                        provider_subtitle_id: Some(t.track_id.clone()),
                    },
                );
                subtitle_tracks.push(t);
            }
        }
    }

    let mut segments = Vec::new();
    for enrich in state.plugins.by_category("playback_enrichment") {
        let pid = enrich.config.id.clone();
        let cref = canonical_ref.clone();
        let ep_clone = ep_ref_proto.clone();
        if let Ok(segs) = state
            .plugins
            .execute_guarded(&pid, |cfg| async move {
                let http = PluginRegistry::http_client_for(&cfg)?;
                let client = PlaybackEnrichmentPluginServiceClient::new(http, cfg);
                let resp = client
                    .get_playback_segments(GetPlaybackSegmentsRequest {
                        media: MessageField::some(cref),
                        episode: ep_clone.map(MessageField::some).unwrap_or_default(),
                        ..Default::default()
                    })
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(resp.into_view().to_owned_message().segments)
            })
            .await
        {
            segments.extend(segs);
        }
    }

    state.active_playback_sessions.write().await.insert(
        primary_stream.session_id.clone(),
        ActivePlaybackSession {
            profile_id: profile.profile_id,
            source_plugin_id: source_plugin_for_session,
            source_session_id,
        },
    );
    state
        .record_playback_trace(Some(profile.profile_id), Some(media_id), trace.clone())
        .await;

    let fallback_options: Vec<RankedStreamOption> = ranked
        .iter()
        .map(|r| RankedStreamOption {
            option_id: r.candidate.candidate_id.clone(),
            release_title: r.candidate.title.clone(),
            total_score: r.total_score,
            badges: r.badges.clone(),
            availability: EnumValue::from(match r.candidate.availability {
                CandidateAvailabilityState::InstantCached => {
                    AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED
                }
                CandidateAvailabilityState::OnDemandStreamable => {
                    AvailabilityState::AVAILABILITY_STATE_ON_DEMAND_STREAMABLE
                }
                CandidateAvailabilityState::UncachedDownloadRequired => {
                    AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED
                }
                CandidateAvailabilityState::Unavailable => {
                    AvailabilityState::AVAILABILITY_STATE_UNAVAILABLE
                }
            }),
            predicted_mode: EnumValue::from(to_proto_delivery_mode(r.predicted_mode)),
            size_bytes: r.candidate.size_bytes,
            ..Default::default()
        })
        .collect();

    Ok(Response::new(ResolvePlaybackResponse {
        primary_stream: MessageField::some(primary_stream),
        fallback_options,
        subtitles: subtitle_tracks,
        segments,
        chapters: Vec::new(),
        trickplay: MessageField::none(),
        trace: MessageField::some(trace_to_proto(&trace)),
        ..Default::default()
    }))
}

fn select_candidate_index(
    ranked: &[RankedCandidate],
    preferred_option_id: Option<&str>,
    has_transform_worker: bool,
) -> usize {
    let explicit_pref = preferred_option_id.map(str::trim).filter(|s| !s.is_empty());
    if let Some(pref) = explicit_pref
        && let Some(idx) = ranked.iter().position(|r| r.candidate.candidate_id == pref)
    {
        return idx;
    }

    if !has_transform_worker
        && explicit_pref.is_none()
        && let Some(idx) = ranked.iter().position(|r| {
            matches!(
                r.predicted_mode,
                DeliveryMode::DirectRedirect | DeliveryMode::DirectStream
            )
        })
    {
        return idx;
    }

    0
}

fn build_negotiation_failure_trace(
    spec: &StreamSpec,
    client: &ClientProfile,
    predicted_mode: DeliveryMode,
    mut decisions: Vec<FallbackDecisionRecord>,
    error_reason: &str,
    now: OffsetDateTime,
) -> FallbackTraceRecord {
    let container_ok = client
        .direct_containers
        .iter()
        .any(|c| c.eq_ignore_ascii_case(&spec.container));
    let hdr_ok = client
        .hdr_profiles
        .iter()
        .any(|h| h.eq_ignore_ascii_case(&spec.hdr_profile));
    let height_ok = client.max_height == 0 || spec.height <= client.max_height;
    let video_ok = client
        .video_codecs
        .iter()
        .any(|v| v.eq_ignore_ascii_case(&spec.video_codec))
        && hdr_ok
        && height_ok;
    let audio_ok = client
        .audio_codecs
        .iter()
        .any(|a| a.eq_ignore_ascii_case(&spec.audio_codec));

    decisions.push(FallbackDecisionRecord {
        step: "direct_play".into(),
        candidate_id: spec.source_plugin_id.clone(),
        outcome: "skipped".into(),
        reason: format!(
            "direct play incompatible for {}/{}/{} ({}, {}p): container_ok={container_ok}, video_ok={video_ok}, audio_ok={audio_ok}, hdr_ok={hdr_ok}, height_ok={height_ok}",
            spec.container, spec.video_codec, spec.audio_codec, spec.hdr_profile, spec.height
        ),
    });
    decisions.push(FallbackDecisionRecord {
        step: "negotiation".into(),
        candidate_id: spec.source_plugin_id.clone(),
        outcome: "rejected".into(),
        reason: error_reason.to_owned(),
    });

    FallbackTraceRecord {
        trace_id: Uuid::now_v7(),
        selected_mode: predicted_mode,
        selected_source_plugin_id: spec.source_plugin_id.clone(),
        transform_worker_plugin_id: String::new(),
        selected_hw_accel: "none".into(),
        decisions,
        evaluated_at: now,
    }
}

fn build_indexer_canonical_ref(
    media: &CanonicalMedia,
    ext_ids_proto: &[ExternalId],
) -> CanonicalRef {
    let mut external_ids = ext_ids_proto.to_vec();
    if !media.primary_title.trim().is_empty() && !external_ids.iter().any(|e| e.provider == "title")
    {
        external_ids.push(ExternalId {
            provider: "title".into(),
            domain: EnumValue::from(to_proto_domain(media.domain)),
            value: media.primary_title.clone(),
            confidence: 1.0,
            ..Default::default()
        });
    }
    CanonicalRef {
        canonical_id: media.canonical_id.to_string(),
        domain: EnumValue::from(to_proto_domain(media.domain)),
        external_ids,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suyori_domain::media::{AnimeFormat, MediaDomain, ReleaseStatus};

    fn sample_media(primary_title: &str) -> CanonicalMedia {
        CanonicalMedia {
            canonical_id: Uuid::now_v7(),
            domain: MediaDomain::Anime,
            anime_format: Some(AnimeFormat::Tv),
            release_status: ReleaseStatus::Finished,
            primary_title: primary_title.into(),
            titles: vec![],
            synopses: vec![],
            release_year: Some(2023),
            started_at: None,
            ended_at: None,
            total_episodes: Some(28),
            runtime_seconds: Some(1440),
            genres: vec![],
            tags: vec![],
            studios: vec![],
            community_score: None,
            artwork: vec![],
            is_adult: false,
            franchise_root_id: None,
            external_ids: vec![],
            relations: vec![],
            updated_at: OffsetDateTime::now_utc(),
        }
    }

    #[test]
    fn indexer_ref_appends_primary_title_hint_when_missing() {
        let media = sample_media("Frieren: Beyond Journey's End");
        let existing = vec![ExternalId {
            provider: "anilist".into(),
            domain: EnumValue::from(to_proto_domain(MediaDomain::Anime)),
            value: "154587".into(),
            confidence: 1.0,
            ..Default::default()
        }];

        let cref = build_indexer_canonical_ref(&media, &existing);
        assert_eq!(cref.external_ids.len(), 2);
        let title_hint = cref
            .external_ids
            .iter()
            .find(|e| e.provider == "title")
            .expect("title external ID hint should be appended");
        assert_eq!(title_hint.value, "Frieren: Beyond Journey's End");
        assert_eq!(
            title_hint.domain,
            EnumValue::from(to_proto_domain(MediaDomain::Anime))
        );
        assert_eq!(title_hint.confidence, 1.0);
        assert!(media.external_ids.is_empty());
    }

    #[test]
    fn indexer_ref_does_not_duplicate_existing_title_hint() {
        let media = sample_media("Frieren: Beyond Journey's End");
        let existing = vec![ExternalId {
            provider: "title".into(),
            domain: EnumValue::from(to_proto_domain(MediaDomain::Anime)),
            value: "Existing Title".into(),
            confidence: 0.9,
            ..Default::default()
        }];

        let cref = build_indexer_canonical_ref(&media, &existing);
        assert_eq!(cref.external_ids.len(), 1);
        assert_eq!(cref.external_ids[0].value, "Existing Title");
    }

    #[test]
    fn indexer_ref_skips_blank_primary_title() {
        let media = sample_media("   ");
        let cref = build_indexer_canonical_ref(&media, &[]);
        assert!(cref.external_ids.is_empty());
    }

    fn sample_ranked(id: &str, score: i32, mode: DeliveryMode) -> RankedCandidate {
        RankedCandidate {
            candidate: CandidateInput {
                candidate_id: id.into(),
                title: id.into(),
                protocol: "http_direct".into(),
                size_bytes: 1_000_000,
                availability: CandidateAvailabilityState::InstantCached,
                source_plugin_id: "source_mock".into(),
            },
            parsed: Default::default(),
            total_score: score,
            badges: Vec::new(),
            predicted_mode: mode,
        }
    }

    #[test]
    fn select_candidate_prefers_direct_playable_when_no_transform_worker() {
        let ranked = vec![
            sample_ranked("mkv_remux", 550, DeliveryMode::LosslessRemux),
            sample_ranked("mp4_direct", 480, DeliveryMode::DirectStream),
            sample_ranked("mp4_redirect", 460, DeliveryMode::DirectRedirect),
        ];

        assert_eq!(select_candidate_index(&ranked, None, false), 1);
        assert_eq!(select_candidate_index(&ranked, Some(""), false), 1);
        assert_eq!(select_candidate_index(&ranked, Some("   "), false), 1);
        assert_eq!(select_candidate_index(&ranked, Some("mkv_remux"), false), 0);
        assert_eq!(select_candidate_index(&ranked, None, true), 0);
    }

    #[test]
    fn select_candidate_falls_back_to_top_ranked_when_no_direct_playable_exists() {
        let ranked = vec![
            sample_ranked("mkv_remux", 550, DeliveryMode::LosslessRemux),
            sample_ranked("hevc_transcode", 400, DeliveryMode::VideoTranscode),
        ];

        assert_eq!(select_candidate_index(&ranked, None, false), 0);
    }

    #[test]
    fn negotiation_failure_trace_preserves_prior_decisions_and_mismatch_without_urls() {
        let spec = StreamSpec {
            source_plugin_id: "source_mock".into(),
            container: "mkv".into(),
            video_codec: "h264".into(),
            audio_codec: "aac".into(),
            hdr_profile: "sdr".into(),
            height: 1080,
            supports_direct_redirect: false,
        };
        let client = ClientProfile {
            direct_containers: vec!["mp4".into()],
            video_codecs: vec!["h264".into()],
            audio_codecs: vec!["aac".into()],
            subtitle_formats: vec!["vtt".into()],
            hdr_profiles: vec!["sdr".into()],
            max_height: 1080,
            supports_direct_redirect: true,
        };
        let prior = vec![FallbackDecisionRecord {
            step: "ranking".into(),
            candidate_id: "cand-1".into(),
            outcome: "accepted".into(),
            reason: "scored 440 (predicted LosslessRemux)".into(),
        }];

        let trace = build_negotiation_failure_trace(
            &spec,
            &client,
            DeliveryMode::LosslessRemux,
            prior,
            "stream requires remux/transcode but no playback_transform worker is configured",
            OffsetDateTime::now_utc(),
        );

        assert_eq!(trace.selected_source_plugin_id, "source_mock");
        assert_eq!(trace.decisions.len(), 3);
        assert_eq!(trace.decisions[0].step, "ranking");
        assert_eq!(trace.decisions[1].step, "direct_play");
        assert!(trace.decisions[1].reason.contains("container_ok=false"));
        assert!(trace.decisions[1].reason.contains("video_ok=true"));
        assert_eq!(trace.decisions[2].step, "negotiation");
        assert_eq!(trace.decisions[2].outcome, "rejected");
        assert!(
            trace.decisions[2]
                .reason
                .contains("no playback_transform worker")
        );
    }
}
