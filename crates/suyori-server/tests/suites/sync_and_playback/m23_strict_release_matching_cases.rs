//! End-to-end integration tests for M23 (`core#67`):
//! - Persisted `Numbering` rules drive `EpisodeRef.season_number` and accurate `absolute_number`
//!   during playback discovery (never claiming `absolute_number == episode_number` on Season 2+).
//! - Strict `release_match` guardrail rejects wrong-season, unscoped seasonless S2+, wrong-episode,
//!   auxiliary, special, and unrelated-title candidates BEFORE `CheckAvailability` / `AnalyzeCandidates`,
//!   recording structured `release_match` rejections in `FallbackTrace`.
//! - `GetIndexerCapabilities.supported_id_providers` and `attributes["match_scope"] == "exact_media_id"`
//!   propagate `id_scoped` (including across cross-indexer merges), and `Unimplemented` capabilities
//!   gracefully fall back to unscoped without failing search.
//! - Localized `title` / `romaji` / `english` hints are passed on indexer `CanonicalRef`, and
//!   per-indexer cap is raised to 100.

use std::collections::HashMap;
use std::sync::Arc;

use crate::store::media_pg::MetadataRecord;
use http::Uri;
use suyori_config::{EffectiveConfig, ServerConfig};
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::client::ServiceTransport;
use suyori_contracts::connectrpc::{
    ConnectError, ConnectRpcService, Encodable, RequestContext, Response, Router, ServiceRequest,
    ServiceResult,
};
use suyori_contracts::suyori::api::v1::{ListPlaybackOptionsRequest, PlaybackServiceClient};
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_contracts::suyori::plugin::v1::{
    AnalyzeCandidatesRequest, AnalyzeCandidatesResponse, AvailabilityState, CandidateAvailability,
    CandidateSignal, CheckAvailabilityRequest, CheckAvailabilityResponse,
    FetchReleasePayloadRequest, FetchReleasePayloadResponse, FetchRulePackRequest,
    FetchRulePackResponse, GetIndexerCapabilitiesRequest, GetIndexerCapabilitiesResponse,
    GetReleaseIntelligenceCapabilitiesRequest, GetReleaseIntelligenceCapabilitiesResponse,
    GetSourceCapabilitiesRequest, GetSourceCapabilitiesResponse, IndexerCapabilities,
    IndexerPluginService, IndexerPluginServiceExt, ListRulePacksRequest, ListRulePacksResponse,
    PrewarmCandidateRequest, PrewarmCandidateResponse, ReleaseCandidate,
    ReleaseIntelligencePluginService, ReleaseIntelligencePluginServiceExt, ReleaseProtocol,
    ReleaseSourceSessionRequest, ReleaseSourceSessionResponse, ResolveStreamRequest,
    ResolveStreamResponse, SearchByIdsRequest, SearchByIdsResponse, SourceCapabilities,
    SourcePluginService, SourcePluginServiceExt,
};
use suyori_domain::media::{
    AnimeFormat, CanonicalEpisode, CanonicalMedia, EpisodeKind, ExternalId as DomainExternalId,
    LocalizedText as DomainLocalizedText, MediaDomain, ReleaseStatus,
    numbering::{EpisodeOffset, Numbering, ProviderId},
};
use suyori_server::state::LoadedPresentation;
use suyori_server::{CoreSecrets, CoreState, build_public_router};
use time::OffsetDateTime;
use tokio::sync::Mutex;
use uuid::Uuid;

use super::{
    IdentityPluginServiceExt, MockAuthPlugin, PluginServiceExt, login_owner, spawn_router,
};

fn build_config(plugins_yaml: &str) -> EffectiveConfig {
    let yaml = format!(
        r#"
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "127.0.0.1:0"
  ops_listen: "127.0.0.1:0"
  ha_mode: false
  cookie_secure: false
database:
  postgres:
    dsn_file: "file:///run/secrets/pg-dsn"
security:
  token_encryption_key_file: "file:///run/secrets/token-kek"
  session_signing_key_file: "file:///run/secrets/session-key"
infrastructure:
  event_bus: {{ backend: in_memory }}
  client_transport: {{ backend: websocket }}
  distributed_cache: {{ backend: in_memory }}
  presence_store: {{ backend: in_memory }}
  outbox_queue: {{ backend: postgres }}
  lease_coordinator: {{ backend: in_memory }}
identity:
  default_provider_plugin_id: mock_identity
  rbac:
    roles:
      owner:
        ops_read: true
        multi_profile: true
        max_profiles: 4
        watch_together_host: true
    group_mappings:
      owners: [owner]
ranking_profiles:
  default:
    cached_only: true
    allowed_protocols: [http_direct, bittorrent]
    discovery_cache_ttl_seconds: 300
delivery_policies:
  default:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: true
plugins:
{plugins_yaml}
"#
    );
    ServerConfig::from_yaml_str(&yaml).expect("valid ServerConfig")
}

struct RecordingIndexer {
    caps_providers: Option<Vec<String>>,
    candidates: Vec<ReleaseCandidate>,
    seen_requests: Mutex<Vec<SearchByIdsRequest>>,
}

impl IndexerPluginService for RecordingIndexer {
    async fn get_indexer_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>> {
        let Some(providers) = &self.caps_providers else {
            return Err(ConnectError::unimplemented("caps not implemented"));
        };
        Ok(Response::new(GetIndexerCapabilitiesResponse {
            capabilities: MessageField::some(IndexerCapabilities {
                supported_protocols: vec![
                    EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                    EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT),
                ],
                supported_id_providers: providers.clone(),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn search_by_ids<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, SearchByIdsRequest>,
    ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
        self.seen_requests.lock().await.push(req.to_owned_message());
        Ok(Response::new(SearchByIdsResponse {
            candidates: self.candidates.clone(),
            ..Default::default()
        }))
    }

    async fn fetch_release_payload<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, FetchReleasePayloadRequest>,
    ) -> ServiceResult<impl Encodable<FetchReleasePayloadResponse> + Send + use<'a>> {
        Ok(Response::new(FetchReleasePayloadResponse::default()))
    }
}

struct RecordingSourceAndAnalyst {
    seen_availability: Mutex<Vec<CheckAvailabilityRequest>>,
    seen_analysis: Mutex<Vec<AnalyzeCandidatesRequest>>,
}

impl SourcePluginService for RecordingSourceAndAnalyst {
    async fn get_source_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetSourceCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetSourceCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetSourceCapabilitiesResponse {
            capabilities: MessageField::some(SourceCapabilities {
                supported_protocols: vec![
                    EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
                    EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT),
                ],
                supports_instant_cache_check: true,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn check_availability<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, CheckAvailabilityRequest>,
    ) -> ServiceResult<impl Encodable<CheckAvailabilityResponse> + Send + use<'a>> {
        let owned = req.to_owned_message();
        let items = owned
            .candidates
            .iter()
            .map(|c| CandidateAvailability {
                candidate_id: c.candidate_id.clone(),
                state: EnumValue::from(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED),
                ..Default::default()
            })
            .collect();
        self.seen_availability.lock().await.push(owned);
        Ok(Response::new(CheckAvailabilityResponse {
            items,
            ..Default::default()
        }))
    }

    async fn resolve_stream<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ResolveStreamRequest>,
    ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
        Ok(Response::new(ResolveStreamResponse::default()))
    }

    async fn release_source_session<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ReleaseSourceSessionRequest>,
    ) -> ServiceResult<impl Encodable<ReleaseSourceSessionResponse> + Send + use<'a>> {
        Ok(Response::new(ReleaseSourceSessionResponse::default()))
    }

    async fn prewarm_candidate<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PrewarmCandidateRequest>,
    ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
        Ok(Response::new(PrewarmCandidateResponse::default()))
    }
}

impl ReleaseIntelligencePluginService for RecordingSourceAndAnalyst {
    async fn get_release_intelligence_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetReleaseIntelligenceCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetReleaseIntelligenceCapabilitiesResponse> + Send + use<'a>>
    {
        Ok(Response::new(
            GetReleaseIntelligenceCapabilitiesResponse::default(),
        ))
    }

    async fn analyze_candidates<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, AnalyzeCandidatesRequest>,
    ) -> ServiceResult<impl Encodable<AnalyzeCandidatesResponse> + Send + use<'a>> {
        let owned = req.to_owned_message();
        let signals = owned
            .candidates
            .iter()
            .map(|c| CandidateSignal {
                candidate_id: c.candidate_id.clone(),
                signal_key: "verified".into(),
                score_delta_hint: 5,
                badges: vec!["Checked".into()],
                ..Default::default()
            })
            .collect();
        self.seen_analysis.lock().await.push(owned);
        Ok(Response::new(AnalyzeCandidatesResponse {
            signals,
            ..Default::default()
        }))
    }

    async fn list_rule_packs<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ListRulePacksRequest>,
    ) -> ServiceResult<impl Encodable<ListRulePacksResponse> + Send + use<'a>> {
        Ok(Response::new(ListRulePacksResponse::default()))
    }

    async fn fetch_rule_pack<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, FetchRulePackRequest>,
    ) -> ServiceResult<impl Encodable<FetchRulePackResponse> + Send + use<'a>> {
        Ok(Response::new(FetchRulePackResponse::default()))
    }
}

fn direct_candidate(id: &str, title: &str) -> ReleaseCandidate {
    ReleaseCandidate {
        candidate_id: id.into(),
        title: title.into(),
        indexer_name: "mock_indexer".into(),
        protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT),
        payload_uri: format!("https://origin.example.test/{id}.mp4"),
        size_bytes: 600_000_000,
        ..Default::default()
    }
}

fn default_client() -> ClientCapabilities {
    ClientCapabilities {
        platform: "web".into(),
        player_engine: "webgpu".into(),
        direct_containers: vec!["mp4".into(), "mkv".into()],
        video_codecs: vec!["h264".into(), "hevc".into()],
        audio_codecs: vec!["aac".into(), "opus".into()],
        max_height: 2160,
        supports_webgpu: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn numbering_coordinates_and_strict_release_match_guardrail_run_before_source_and_intel() {
    let auth = Arc::new(MockAuthPlugin);
    let auth_router = PluginServiceExt::register(
        auth.clone(),
        IdentityPluginServiceExt::register(auth, Router::new()),
    );
    let (auth_addr, auth_tx, auth_handle) = spawn_router(auth_router).await;

    let shared_hash = "cd".repeat(20);
    let unscoped_indexer = Arc::new(RecordingIndexer {
        caps_providers: None, // Simulates Unimplemented GetIndexerCapabilities -> unscoped.
        candidates: vec![
            direct_candidate(
                "ok-s02e08",
                "[Orbit] Starlight Idol S02E08 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "ok-ordinal",
                "[Orbit] Starlight Idol 2nd Season - 08 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "ok-cjk",
                "[Orbit] 星光アイドル 第2期 - 08 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "ok-abs-s1",
                "[Orbit] Starlight Idol S01E19 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "ok-multiseason",
                "[Orbit] Starlight Idol S01-S02 Complete 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "ok-pack-bonus",
                "[Orbit] Starlight Idol S02 (01-13) + OVA + NCOP 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "bad-s01e08",
                "[Orbit] Starlight Idol S01E08 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "bad-s03e08",
                "[Orbit] Starlight Idol S03E08 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "bad-seasonless",
                "[Orbit] Starlight Idol - 08 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "bad-ep09",
                "[Orbit] Starlight Idol S02E09 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "bad-aux",
                "[Orbit] Starlight Idol S02 NCOP 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "bad-ova",
                "[Orbit] Starlight Idol S02 OVA 01 1080p H264 AAC.mp4",
            ),
            direct_candidate(
                "bad-title",
                "[Orbit] Hero Academy S02E08 1080p H264 AAC.mp4",
            ),
            // Seasonless torrent also reported by the ID-scoped indexer -> merged release inherits id_scoped = true!
            ReleaseCandidate {
                candidate_id: "merged-unscoped".into(),
                title: "[Orbit] Starlight Idol - 08 1080p H264 AAC.mp4".into(),
                indexer_name: "idx_unscoped".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT),
                info_hash: shared_hash.clone(),
                size_bytes: 700_000_000,
                ..Default::default()
            },
        ],
        seen_requests: Mutex::new(Vec::new()),
    });

    let mut exact_attr_cand = direct_candidate(
        "ok-attr-scoped",
        "[Pine] Starlight Idol - 08 1080p H264 AAC.mp4",
    );
    exact_attr_cand
        .attributes
        .insert("match_scope".into(), "exact_media_id".into());

    let scoped_indexer = Arc::new(RecordingIndexer {
        caps_providers: Some(vec!["catalog_a".into()]),
        candidates: vec![
            exact_attr_cand,
            // Same info_hash as unscoped_indexer's seasonless release -> merged release becomes id_scoped!
            ReleaseCandidate {
                candidate_id: "merged-scoped".into(),
                title: "[Orbit] Starlight Idol - 08 1080p H264 AAC.mp4".into(),
                indexer_name: "idx_scoped".into(),
                protocol: EnumValue::from(ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT),
                info_hash: shared_hash,
                size_bytes: 700_000_000,
                ..Default::default()
            },
            // Even on an ID-scoped indexer, explicit wrong season S01E08 is still rejected.
            direct_candidate(
                "bad-scoped-s1",
                "[Pine] Starlight Idol S01E08 1080p H264 AAC.mp4",
            ),
        ],
        seen_requests: Mutex::new(Vec::new()),
    });

    let observer = Arc::new(RecordingSourceAndAnalyst {
        seen_availability: Mutex::new(Vec::new()),
        seen_analysis: Mutex::new(Vec::new()),
    });

    let (unscoped_addr, unscoped_tx, unscoped_handle) = spawn_router(
        IndexerPluginServiceExt::register(unscoped_indexer.clone(), Router::new()),
    )
    .await;
    let (scoped_addr, scoped_tx, scoped_handle) = spawn_router(IndexerPluginServiceExt::register(
        scoped_indexer.clone(),
        Router::new(),
    ))
    .await;
    let (obs_addr, obs_tx, obs_handle) =
        spawn_router(ReleaseIntelligencePluginServiceExt::register(
            observer.clone(),
            SourcePluginServiceExt::register(observer.clone(), Router::new()),
        ))
        .await;

    let plugins_yaml = format!(
        r#"
  - id: mock_identity
    endpoint: "http://{auth_addr}"
    categories: ["identity"]
  - id: idx_unscoped
    endpoint: "http://{unscoped_addr}"
    categories: ["indexer"]
    timeout_ms: 5000
  - id: idx_scoped
    endpoint: "http://{scoped_addr}"
    categories: ["indexer"]
    timeout_ms: 5000
  - id: source_obs
    endpoint: "http://{obs_addr}"
    categories: ["source"]
    timeout_ms: 5000
  - id: intel_obs
    endpoint: "http://{obs_addr}"
    categories: ["release_intelligence"]
    timeout_ms: 5000
"#
    );
    let state = CoreState::new_in_memory(
        build_config(&plugins_yaml),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .expect("CoreState");

    let media_id = Uuid::now_v7();
    let ep_id = Uuid::now_v7();
    let media = CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Starlight Idol Season 2".into(),
        titles: vec![
            DomainLocalizedText {
                language: "ja-Latn".into(),
                value: "Hikari no Idol 2nd Season".into(),
            },
            DomainLocalizedText {
                language: "en".into(),
                value: "Starlight Idol Season 2".into(),
            },
            DomainLocalizedText {
                language: "ja".into(),
                value: "星光アイドル 第2期".into(),
            },
        ],
        synopses: vec![],
        release_year: Some(2025),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(13),
        runtime_seconds: Some(1440),
        genres: vec![],
        tags: vec![],
        studios: vec![],
        community_score: None,
        artwork: vec![],
        is_adult: false,
        franchise_root_id: None,
        external_ids: vec![DomainExternalId {
            provider: "catalog_a".into(),
            domain: MediaDomain::Anime,
            value: "2001".into(),
            confidence: 1.0,
            source_plugin_id: "meta_a".into(),
            globally_unique_episode_id: false,
        }],
        relations: vec![],
        updated_at: OffsetDateTime::now_utc(),
    };
    let episode = CanonicalEpisode {
        canonical_episode_id: ep_id,
        canonical_media_id: media_id,
        kind: EpisodeKind::Regular,
        season_number: None,
        episode_number: 8,
        // Deliberately seed stale absolute_number == episode_number to verify Numbering overrides it.
        absolute_number: Some(8),
        titles: vec![],
        still_url: None,
        is_filler: None,
        is_recap: None,
        external_ids: vec![],
        aired_at: None,
        runtime_seconds: Some(1440),
    };
    let numbering = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "2001")),
        rules: vec![
            EpisodeOffset {
                plugin_id: "mapping_synthetic".into(),
                source: ProviderId::new("catalog_a", "2001"),
                target: ProviderId::new("guide_a", "900"),
                target_season: Some(2),
                start: 1,
                end: Some(13),
                offset: 0,
            },
            EpisodeOffset {
                plugin_id: "mapping_synthetic".into(),
                source: ProviderId::new("catalog_a", "2001"),
                target: ProviderId::new("guide_b", "900"),
                target_season: Some(1),
                start: 1,
                end: Some(13),
                offset: 11,
            },
        ],
    };
    state
        .store
        .persist_media(
            media,
            vec![episode],
            Some(MetadataRecord {
                numbering,
                sources: vec![],
                config_key: "test".into(),
                refresh_after: OffsetDateTime::now_utc(),
            }),
        )
        .await
        .expect("seed media + numbering");

    let transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (authed_cfg, profile_id) = login_owner(&transport, &base_uri).await;
    let playback = PlaybackServiceClient::new(transport, authed_cfg);

    let listed = playback
        .list_playback_options(ListPlaybackOptionsRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep_id.to_string()),
            client: MessageField::some(default_client()),
            ..Default::default()
        })
        .await
        .expect("ListPlaybackOptions succeeds")
        .into_view()
        .to_owned_message();

    // Verify SearchByIdsRequest received derived S2 / abs=19, max_results=100, and localized hints.
    let search_reqs = unscoped_indexer.seen_requests.lock().await;
    assert_eq!(search_reqs.len(), 1);
    let req = &search_reqs[0];
    assert_eq!(req.max_results, 100);
    let ep_ref = req.episode.as_option().expect("episode ref passed");
    assert_eq!(ep_ref.season_number, Some(2));
    assert_eq!(ep_ref.episode_number, Some(8));
    assert_eq!(ep_ref.absolute_number, Some(19));
    let media_ref = req.media.as_option().expect("media ref passed");
    let ext_map: HashMap<&str, &str> = media_ref
        .external_ids
        .iter()
        .map(|e| (e.provider.as_str(), e.value.as_str()))
        .collect();
    assert_eq!(ext_map.get("title"), Some(&"Starlight Idol Season 2"));
    assert_eq!(ext_map.get("romaji"), Some(&"Hikari no Idol 2nd Season"));
    assert_eq!(ext_map.get("english"), Some(&"Starlight Idol Season 2"));

    // Verify CheckAvailability and AnalyzeCandidates ONLY saw the 8 valid candidates and received S2 / abs=19.
    let avail_reqs = observer.seen_availability.lock().await;
    assert_eq!(avail_reqs.len(), 1);
    let avail_ep = avail_reqs[0].episode.as_option().unwrap();
    assert_eq!(avail_ep.season_number, Some(2));
    assert_eq!(avail_ep.absolute_number, Some(19));
    let observed_ids: Vec<&str> = avail_reqs[0]
        .candidates
        .iter()
        .map(|c| c.candidate_id.as_str())
        .collect();
    assert_eq!(
        observed_ids.len(),
        8,
        "observed candidates: {observed_ids:?}"
    );
    for bad_id in [
        "bad-s01e08",
        "bad-s03e08",
        "bad-seasonless",
        "bad-ep09",
        "bad-aux",
        "bad-ova",
        "bad-title",
        "bad-scoped-s1",
    ] {
        assert!(
            !observed_ids.contains(&bad_id),
            "rejected candidate `{bad_id}` must never reach CheckAvailability"
        );
    }
    let analysis_reqs = observer.seen_analysis.lock().await;
    assert_eq!(analysis_reqs.len(), 1);
    assert_eq!(analysis_reqs[0].candidates.len(), 8);

    // Verify all 8 rejected candidates were recorded as structured `release_match` trace entries.
    assert_eq!(listed.options.len(), 8);
    let trace = listed.trace.into_option().expect("trace present");
    let release_match_rejections: Vec<&str> = trace
        .decisions
        .iter()
        .filter(|d| d.step == "release_match" && d.outcome == "rejected")
        .map(|d| d.reason.as_str())
        .collect();
    assert_eq!(
        release_match_rejections.len(),
        8,
        "expected 8 release_match rejections, got: {release_match_rejections:?}"
    );
    assert!(
        release_match_rejections
            .iter()
            .any(|r| r.contains("season 1"))
    );
    assert!(
        release_match_rejections
            .iter()
            .any(|r| r.contains("season 3"))
    );
    assert!(
        release_match_rejections
            .iter()
            .any(|r| r.contains("omits season 2"))
    );
    assert!(
        release_match_rejections
            .iter()
            .any(|r| r.contains("episode 9"))
    );
    assert!(
        release_match_rejections
            .iter()
            .any(|r| r.contains("auxiliary"))
    );
    assert!(
        release_match_rejections
            .iter()
            .any(|r| r.contains("special/OVA"))
    );
    assert!(
        release_match_rejections
            .iter()
            .any(|r| r.contains("does not match target media"))
    );

    let _ = obs_tx.send(());
    let _ = obs_handle.await;
    let _ = scoped_tx.send(());
    let _ = scoped_handle.await;
    let _ = unscoped_tx.send(());
    let _ = unscoped_handle.await;
    let _ = auth_tx.send(());
    let _ = auth_handle.await;
}

#[tokio::test]
async fn season_2_without_continuous_offset_clears_stale_absolute_number_and_cap_is_100() {
    let auth = Arc::new(MockAuthPlugin);
    let auth_router = PluginServiceExt::register(
        auth.clone(),
        IdentityPluginServiceExt::register(auth, Router::new()),
    );
    let (auth_addr, auth_tx, auth_handle) = spawn_router(auth_router).await;

    // Return 100 valid candidates from a single indexer to verify the raised 100-item cap.
    let candidates: Vec<ReleaseCandidate> = (0..100)
        .map(|i| {
            let mut c = direct_candidate(
                &format!("cap-{i:03}"),
                &format!("[Orbit] Blade Arc S02E08 Release {i:03} 1080p H264 AAC.mp4"),
            );
            c.content_identity = Some(format!("cap-id-{i:03}"));
            c
        })
        .collect();
    let indexer = Arc::new(RecordingIndexer {
        caps_providers: Some(vec![]),
        candidates,
        seen_requests: Mutex::new(Vec::new()),
    });
    let observer = Arc::new(RecordingSourceAndAnalyst {
        seen_availability: Mutex::new(Vec::new()),
        seen_analysis: Mutex::new(Vec::new()),
    });

    let (idx_addr, idx_tx, idx_handle) = spawn_router(IndexerPluginServiceExt::register(
        indexer.clone(),
        Router::new(),
    ))
    .await;
    let (obs_addr, obs_tx, obs_handle) = spawn_router(SourcePluginServiceExt::register(
        observer.clone(),
        Router::new(),
    ))
    .await;

    let plugins_yaml = format!(
        r#"
  - id: mock_identity
    endpoint: "http://{auth_addr}"
    categories: ["identity"]
  - id: idx_cap
    endpoint: "http://{idx_addr}"
    categories: ["indexer"]
    timeout_ms: 5000
  - id: source_cap
    endpoint: "http://{obs_addr}"
    categories: ["source"]
    timeout_ms: 5000
"#
    );
    let state = CoreState::new_in_memory(
        build_config(&plugins_yaml),
        LoadedPresentation::default(),
        CoreSecrets::default(),
    )
    .expect("CoreState");

    let media_id = Uuid::now_v7();
    let ep_id = Uuid::now_v7();
    let media = CanonicalMedia {
        canonical_id: media_id,
        domain: MediaDomain::Anime,
        anime_format: Some(AnimeFormat::Tv),
        release_status: ReleaseStatus::Finished,
        primary_title: "Blade Arc".into(),
        titles: vec![],
        synopses: vec![],
        release_year: Some(2025),
        started_at: None,
        ended_at: None,
        backdrop_url: None,
        next_airing_episode: None,
        next_airing_at: None,
        total_episodes: Some(12),
        runtime_seconds: Some(1440),
        genres: vec![],
        tags: vec![],
        studios: vec![],
        community_score: None,
        artwork: vec![],
        is_adult: false,
        franchise_root_id: None,
        external_ids: vec![DomainExternalId {
            provider: "catalog_a".into(),
            domain: MediaDomain::Anime,
            value: "3002".into(),
            confidence: 1.0,
            source_plugin_id: "meta_a".into(),
            globally_unique_episode_id: false,
        }],
        relations: vec![],
        updated_at: OffsetDateTime::now_utc(),
    };
    let episode = CanonicalEpisode {
        canonical_episode_id: ep_id,
        canonical_media_id: media_id,
        kind: EpisodeKind::Regular,
        season_number: None,
        episode_number: 8,
        // Stale absolute_number == episode_number must be cleared for Season 2 without offset rule.
        absolute_number: Some(8),
        titles: vec![],
        still_url: None,
        is_filler: None,
        is_recap: None,
        external_ids: vec![],
        aired_at: None,
        runtime_seconds: Some(1440),
    };
    let numbering = Numbering {
        anchor: Some(ProviderId::new("catalog_a", "3002")),
        rules: vec![EpisodeOffset {
            plugin_id: "mapping_synthetic".into(),
            source: ProviderId::new("catalog_a", "3002"),
            target: ProviderId::new("guide_a", "555"),
            target_season: Some(2),
            start: 1,
            end: Some(12),
            offset: 0,
        }],
    };
    state
        .store
        .persist_media(
            media,
            vec![episode],
            Some(MetadataRecord {
                numbering,
                sources: vec![],
                config_key: "test".into(),
                refresh_after: OffsetDateTime::now_utc(),
            }),
        )
        .await
        .expect("seed media + numbering");

    let transport =
        ServiceTransport::new(ConnectRpcService::new(build_public_router(state.clone())));
    let base_uri: Uri = "http://localhost".parse().unwrap();
    let (authed_cfg, profile_id) = login_owner(&transport, &base_uri).await;
    let playback = PlaybackServiceClient::new(transport, authed_cfg);

    let listed = playback
        .list_playback_options(ListPlaybackOptionsRequest {
            profile_id: profile_id.to_string(),
            canonical_media_id: media_id.to_string(),
            canonical_episode_id: Some(ep_id.to_string()),
            client: MessageField::some(default_client()),
            ..Default::default()
        })
        .await
        .expect("ListPlaybackOptions succeeds")
        .into_view()
        .to_owned_message();

    assert_eq!(listed.options.len(), 100);
    let search_reqs = indexer.seen_requests.lock().await;
    let ep_ref = search_reqs[0].episode.as_option().unwrap();
    assert_eq!(ep_ref.season_number, Some(2));
    assert_eq!(ep_ref.episode_number, Some(8));
    assert_eq!(ep_ref.absolute_number, None);

    let _ = obs_tx.send(());
    let _ = obs_handle.await;
    let _ = idx_tx.send(());
    let _ = idx_handle.await;
    let _ = auth_tx.send(());
    let _ = auth_handle.await;
}
