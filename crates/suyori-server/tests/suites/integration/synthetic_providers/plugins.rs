use std::sync::{Arc, Mutex};

use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::common::v1::{
    EpisodeKind as ProtoEpisodeKind, EpisodeRef, ExternalId, HealthState, LocalizedText,
    MediaDomain as ProtoMediaDomain, ReleaseStatus as ProtoReleaseStatus,
    WatchStatus as ProtoWatchStatus,
};
use suyori_contracts::suyori::plugin::v1::{
    BatchGetMediaMetadataRequest, BatchGetMediaMetadataResponse, CatalogEntry,
    DeleteRemoteEntriesRequest, DeleteRemoteEntriesResponse, EpisodeMetadata,
    ExchangeTrackerOAuthRequest, ExchangeTrackerOAuthResponse, FetchSubtitleRequest,
    FetchSubtitleResponse, GetActivityWatermarkRequest, GetActivityWatermarkResponse,
    GetEpisodesMetadataRequest, GetEpisodesMetadataResponse, GetLibraryCapabilitiesRequest,
    GetLibraryCapabilitiesResponse, GetManifestRequest, GetManifestResponse,
    GetMediaMetadataRequest, GetMediaMetadataResponse, GetMetadataCapabilitiesRequest,
    GetMetadataCapabilitiesResponse, GetRateLimitStatusRequest, GetRateLimitStatusResponse,
    GetRecommendationCapabilitiesRequest, GetRecommendationCapabilitiesResponse,
    GetRecommendationsRequest, GetRecommendationsResponse, GetStorageCapabilitiesRequest,
    GetStorageCapabilitiesResponse, GetStorageDirectUrlRequest, GetStorageDirectUrlResponse,
    GetSubtitleCapabilitiesRequest, GetSubtitleCapabilitiesResponse, HealthCheckRequest,
    HealthCheckResponse, LibraryCapabilities, LibraryPluginService, ListRemoteDeltaRequest,
    ListRemoteDeltaResponse, ListRemoteEntriesRequest, ListRemoteEntriesResponse,
    ListStorageItemsRequest, ListStorageItemsResponse, MediaMetadata, MetadataCapabilities,
    MetadataPluginService, PluginCategory, PluginManifest, PluginService,
    RecommendationCapabilities, RecommendationPluginService, RecommendationSeed,
    RefreshTrackerOAuthRequest, RefreshTrackerOAuthResponse, RemoteLibraryEntry,
    SearchMediaMetadataRequest, SearchMediaMetadataResponse, SearchSubtitlesRequest,
    SearchSubtitlesResponse, StartTrackerOAuthRequest, StartTrackerOAuthResponse,
    StatStorageItemRequest, StatStorageItemResponse, StorageCapabilities, StorageItem,
    StoragePluginService, SubtitleCapabilities, SubtitleTrack, SubtitlesPluginService,
    UpsertRemoteEntriesRequest, UpsertRemoteEntriesResponse, ValidateConfigRequest,
    ValidateConfigResponse,
};

pub(super) struct ManifestPlugin {
    pub id: String,
    pub name: String,
    pub categories: Vec<PluginCategory>,
}

impl PluginService for ManifestPlugin {
    async fn get_manifest<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetManifestRequest>,
    ) -> ServiceResult<impl Encodable<GetManifestResponse> + Send + use<'a>> {
        Ok(Response::new(GetManifestResponse {
            manifest: MessageField::some(PluginManifest {
                id: self.id.clone(),
                name: self.name.clone(),
                version: "1.1.0".into(),
                contract_version: suyori_contracts::CONTRACT_VERSION.into(),
                license_spdx: "Apache-2.0".into(),
                categories: self.categories.iter().copied().map(Into::into).collect(),
                supported_domains: vec![ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into()],
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn health_check<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, HealthCheckRequest>,
    ) -> ServiceResult<impl Encodable<HealthCheckResponse> + Send + use<'a>> {
        Ok(Response::new(HealthCheckResponse {
            state: EnumValue::from(HealthState::HEALTH_STATE_HEALTHY),
            ..Default::default()
        }))
    }

    async fn validate_config<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ValidateConfigRequest>,
    ) -> ServiceResult<impl Encodable<ValidateConfigResponse> + Send + use<'a>> {
        Ok(Response::new(ValidateConfigResponse {
            valid: true,
            ..Default::default()
        }))
    }

    async fn get_rate_limit_status<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetRateLimitStatusRequest>,
    ) -> ServiceResult<impl Encodable<GetRateLimitStatusResponse> + Send + use<'a>> {
        Ok(Response::new(GetRateLimitStatusResponse::default()))
    }
}

pub(super) struct AcmeTrackerState {
    pub progress: u32,
    pub notes: String,
    pub pushed_ids: Vec<ExternalId>,
}

pub(super) struct AcmeTrackerPlugin {
    pub state: Arc<Mutex<AcmeTrackerState>>,
}

impl LibraryPluginService for AcmeTrackerPlugin {
    async fn get_library_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetLibraryCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetLibraryCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetLibraryCapabilitiesResponse {
            capabilities: MessageField::some(LibraryCapabilities {
                supported_domains: vec![ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into()],
                supported_statuses: vec![
                    ProtoWatchStatus::WATCH_STATUS_WATCHING.into(),
                    ProtoWatchStatus::WATCH_STATUS_COMPLETED.into(),
                ],
                supports_pull: true,
                supports_push: true,
                supports_delete: true,
                supports_notes: true,
                score_max: 100,
                score_step: 1.0,
                native_id_provider: "acme_id".into(),
                supported_id_providers: vec!["acme_id".into(), "beta_id".into()],
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_activity_watermark<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetActivityWatermarkRequest>,
    ) -> ServiceResult<impl Encodable<GetActivityWatermarkResponse> + Send + use<'a>> {
        Err::<Response<GetActivityWatermarkResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn list_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ListRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<ListRemoteEntriesResponse> + Send + use<'a>> {
        Err::<Response<ListRemoteEntriesResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn list_remote_delta<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ListRemoteDeltaRequest>,
    ) -> ServiceResult<impl Encodable<ListRemoteDeltaResponse> + Send + use<'a>> {
        let guard = self.state.lock().expect("lock acme tracker");
        Ok(Response::new(ListRemoteDeltaResponse {
            upserted: vec![RemoteLibraryEntry {
                external_id: MessageField::some(ExternalId {
                    provider: "acme_id".into(),
                    domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                    value: "42".into(),
                    confidence: 1.0,
                    ..Default::default()
                }),
                status: ProtoWatchStatus::WATCH_STATUS_WATCHING.into(),
                progress_count: guard.progress,
                score_normalized: Some(85),
                notes: guard.notes.clone(),
                remote_entry_id: "acme-entry-42".into(),
                ..Default::default()
            }],
            is_full_snapshot: true,
            next_cursor: "acme-v1".into(),
            ..Default::default()
        }))
    }

    async fn upsert_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, UpsertRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<UpsertRemoteEntriesResponse> + Send + use<'a>> {
        let owned = req.to_owned_message();
        let mut guard = self.state.lock().expect("lock acme tracker");
        for entry in &owned.entries {
            if let Some(ext) = entry.external_id.as_option() {
                guard.pushed_ids.push(ext.clone());
            }
            guard.progress = entry.progress_count;
            guard.notes = entry.notes.clone();
        }
        Ok(Response::new(UpsertRemoteEntriesResponse {
            saved: owned.entries,
            ..Default::default()
        }))
    }

    async fn delete_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, DeleteRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<DeleteRemoteEntriesResponse> + Send + use<'a>> {
        Ok(Response::new(DeleteRemoteEntriesResponse::default()))
    }

    async fn start_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StartTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<StartTrackerOAuthResponse> + Send + use<'a>> {
        Err::<Response<StartTrackerOAuthResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn exchange_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ExchangeTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<ExchangeTrackerOAuthResponse> + Send + use<'a>> {
        Err::<Response<ExchangeTrackerOAuthResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn refresh_tracker_o_auth<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, RefreshTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<RefreshTrackerOAuthResponse> + Send + use<'a>> {
        Err::<Response<RefreshTrackerOAuthResponse>, _>(ConnectError::unimplemented("unused"))
    }
}

pub(super) struct SyntheticMetaPlugin {
    pub native_provider: String,
    pub supported_providers: Vec<String>,
}

impl SyntheticMetaPlugin {
    fn show_700() -> MediaMetadata {
        MediaMetadata {
            domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
            external_ids: vec![
                ExternalId {
                    provider: "acme_id".into(),
                    domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                    value: "42".into(),
                    confidence: 1.0,
                    ..Default::default()
                },
                ExternalId {
                    provider: "beta_id".into(),
                    domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                    value: "700".into(),
                    confidence: 1.0,
                    ..Default::default()
                },
                ExternalId {
                    provider: "zeta_id".into(),
                    domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                    value: "900".into(),
                    confidence: 1.0,
                    ..Default::default()
                },
            ],
            release_status: ProtoReleaseStatus::RELEASE_STATUS_RELEASING.into(),
            titles: vec![LocalizedText {
                language: "en".into(),
                value: "Starlight Chronicles".into(),
                ..Default::default()
            }],
            synopses: vec![LocalizedText {
                language: "en".into(),
                value: "Fictional synthetic series for agnosticism verification.".into(),
                ..Default::default()
            }],
            total_episodes: Some(10),
            runtime_seconds: Some(2400),
            ..Default::default()
        }
    }

    fn show_701() -> MediaMetadata {
        MediaMetadata {
            domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
            external_ids: vec![ExternalId {
                provider: "beta_id".into(),
                domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                value: "701".into(),
                confidence: 1.0,
                ..Default::default()
            }],
            release_status: ProtoReleaseStatus::RELEASE_STATUS_FINISHED.into(),
            titles: vec![LocalizedText {
                language: "en".into(),
                value: "Nebula Echoes".into(),
                ..Default::default()
            }],
            synopses: vec![LocalizedText {
                language: "en".into(),
                value: "Recommended synthetic show.".into(),
                ..Default::default()
            }],
            total_episodes: Some(8),
            runtime_seconds: Some(2100),
            ..Default::default()
        }
    }

    fn lookup(&self, ext: &ExternalId) -> Option<MediaMetadata> {
        match (ext.provider.as_str(), ext.value.as_str()) {
            ("acme_id", "42") | ("beta_id", "700") | ("zeta_id", "900") => Some(Self::show_700()),
            ("beta_id", "701") => Some(Self::show_701()),
            _ => None,
        }
    }
}

impl MetadataPluginService for SyntheticMetaPlugin {
    async fn get_metadata_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetMetadataCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetMetadataCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetMetadataCapabilitiesResponse {
            capabilities: MessageField::some(MetadataCapabilities {
                supported_domains: vec![ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into()],
                native_id_provider: self.native_provider.clone(),
                supported_id_providers: self.supported_providers.clone(),
                supports_episodes: true,
                max_batch_size: 50,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_media_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, GetMediaMetadataRequest>,
    ) -> ServiceResult<impl Encodable<GetMediaMetadataResponse> + Send + use<'a>> {
        let ext = req
            .to_owned_message()
            .external_id
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing external_id"))?;
        let meta = self
            .lookup(&ext)
            .ok_or_else(|| ConnectError::not_found("not found"))?;
        Ok(Response::new(GetMediaMetadataResponse {
            metadata: MessageField::some(meta),
            ..Default::default()
        }))
    }

    async fn batch_get_media_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, BatchGetMediaMetadataRequest>,
    ) -> ServiceResult<impl Encodable<BatchGetMediaMetadataResponse> + Send + use<'a>> {
        let items = req
            .to_owned_message()
            .external_ids
            .iter()
            .filter_map(|ext| self.lookup(ext))
            .collect();
        Ok(Response::new(BatchGetMediaMetadataResponse {
            items,
            ..Default::default()
        }))
    }

    async fn get_episodes_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, GetEpisodesMetadataRequest>,
    ) -> ServiceResult<impl Encodable<GetEpisodesMetadataResponse> + Send + use<'a>> {
        let ext = req
            .to_owned_message()
            .external_id
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing external_id"))?;
        if self.native_provider != "beta_id" || ext.value != "700" {
            return Ok(Response::new(GetEpisodesMetadataResponse::default()));
        }
        Ok(Response::new(GetEpisodesMetadataResponse {
            episodes: vec![EpisodeMetadata {
                episode_ref: MessageField::some(EpisodeRef {
                    kind: ProtoEpisodeKind::EPISODE_KIND_REGULAR.into(),
                    season_number: Some(1),
                    episode_number: Some(1),
                    external_ids: vec![
                        ExternalId {
                            provider: "beta_ep".into(),
                            domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                            value: "ep-700-1".into(),
                            confidence: 1.0,
                            globally_unique_episode_id: true,
                            ..Default::default()
                        },
                        ExternalId {
                            provider: "local_slot".into(),
                            domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                            value: "1".into(),
                            confidence: 1.0,
                            globally_unique_episode_id: false,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }),
                titles: vec![LocalizedText {
                    language: "en".into(),
                    value: "First Horizon".into(),
                    ..Default::default()
                }],
                runtime_seconds: Some(2400),
                ..Default::default()
            }],
            ..Default::default()
        }))
    }

    async fn search_media_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, SearchMediaMetadataRequest>,
    ) -> ServiceResult<impl Encodable<SearchMediaMetadataResponse> + Send + use<'a>> {
        Ok(Response::new(SearchMediaMetadataResponse::default()))
    }
}

pub(super) struct GammaRecPlugin {
    pub observed_seeds: Arc<Mutex<Vec<RecommendationSeed>>>,
}

impl RecommendationPluginService for GammaRecPlugin {
    async fn get_recommendation_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetRecommendationCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetRecommendationCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetRecommendationCapabilitiesResponse {
            capabilities: MessageField::some(RecommendationCapabilities {
                supported_domains: vec![ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into()],
                supports_seed_media: true,
                supports_profile_history: true,
                supported_seed_id_providers: vec!["beta_id".into()],
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn get_recommendations<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, GetRecommendationsRequest>,
    ) -> ServiceResult<impl Encodable<GetRecommendationsResponse> + Send + use<'a>> {
        let owned = req.to_owned_message();
        self.observed_seeds
            .lock()
            .expect("lock gamma seeds")
            .extend(owned.seeds);
        Ok(Response::new(GetRecommendationsResponse {
            recommendations: vec![CatalogEntry {
                external_id: MessageField::some(ExternalId {
                    provider: "beta_id".into(),
                    domain: ProtoMediaDomain::MEDIA_DOMAIN_SHOW.into(),
                    value: "701".into(),
                    confidence: 1.0,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }))
    }
}

pub(super) struct DeltaSubPlugin {
    pub observed_requests: Arc<Mutex<Vec<SearchSubtitlesRequest>>>,
}

impl SubtitlesPluginService for DeltaSubPlugin {
    async fn get_subtitle_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetSubtitleCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetSubtitleCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetSubtitleCapabilitiesResponse {
            capabilities: MessageField::some(SubtitleCapabilities {
                supports_file_hash_search: true,
                supported_hash_algorithms: vec!["custom_hash_64".into()],
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn search_subtitles<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, SearchSubtitlesRequest>,
    ) -> ServiceResult<impl Encodable<SearchSubtitlesResponse> + Send + use<'a>> {
        let owned = req.to_owned_message();
        self.observed_requests
            .lock()
            .expect("lock delta sub requests")
            .push(owned);
        Ok(Response::new(SearchSubtitlesResponse {
            tracks: vec![SubtitleTrack {
                track_id: "delta-sub-1".into(),
                label: "English (Delta)".into(),
                language: "en".into(),
                format: "srt".into(),
                ..Default::default()
            }],
            ..Default::default()
        }))
    }

    async fn fetch_subtitle<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, FetchSubtitleRequest>,
    ) -> ServiceResult<impl Encodable<FetchSubtitleResponse> + Send + use<'a>> {
        Ok(Response::new(FetchSubtitleResponse {
            format: "srt".into(),
            content_type: "text/plain; charset=utf-8".into(),
            payload: b"1\n00:00:00,000 --> 00:00:02,000\nSynthetic caption\n".to_vec(),
            ..Default::default()
        }))
    }
}

pub(super) struct EpsilonStoragePlugin {
    pub stream_url: String,
    pub stat_calls: Arc<Mutex<usize>>,
}

impl EpsilonStoragePlugin {
    fn base_item() -> StorageItem {
        StorageItem {
            item_id: "eps-item-1".into(),
            path: "/library/Starlight.Chronicles.S01E01.VP9.Opus.webm".into(),
            size_bytes: 1_048_576,
            ..Default::default()
        }
    }
}

impl StoragePluginService for EpsilonStoragePlugin {
    async fn get_storage_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetStorageCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetStorageCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetStorageCapabilitiesResponse {
            capabilities: MessageField::some(StorageCapabilities {
                read_only: true,
                supports_direct_url: true,
                supports_byte_range: true,
                supports_file_hashing: true,
                hash_algorithms: vec!["custom_hash_64".into(), "unused_hash".into()],
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn list_storage_items<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ListStorageItemsRequest>,
    ) -> ServiceResult<impl Encodable<ListStorageItemsResponse> + Send + use<'a>> {
        Ok(Response::new(ListStorageItemsResponse {
            items: vec![Self::base_item()],
            ..Default::default()
        }))
    }

    async fn stat_storage_item<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StatStorageItemRequest>,
    ) -> ServiceResult<impl Encodable<StatStorageItemResponse> + Send + use<'a>> {
        *self.stat_calls.lock().expect("lock stat calls") += 1;
        let mut item = Self::base_item();
        item.hashes
            .insert("custom_hash_64".into(), "DEADBEEFCAFEBABE".into());
        item.hashes
            .insert("unused_hash".into(), "1122334455667788".into());
        Ok(Response::new(StatStorageItemResponse {
            item: MessageField::some(item),
            ..Default::default()
        }))
    }

    async fn get_storage_direct_url<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetStorageDirectUrlRequest>,
    ) -> ServiceResult<impl Encodable<GetStorageDirectUrlResponse> + Send + use<'a>> {
        Ok(Response::new(GetStorageDirectUrlResponse {
            url: self.stream_url.clone(),
            ..Default::default()
        }))
    }
}
