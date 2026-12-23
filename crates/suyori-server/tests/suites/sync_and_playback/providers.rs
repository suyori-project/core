use super::*;

pub(super) struct MockLibraryPlugin {
    pub(super) entries: Vec<RemoteLibraryEntry>,
}

impl LibraryPluginService for MockLibraryPlugin {
    async fn get_library_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetLibraryCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetLibraryCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetLibraryCapabilitiesResponse {
            capabilities: MessageField::some(LibraryCapabilities {
                supported_domains: vec![EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME)],
                supported_statuses: vec![
                    EnumValue::from(ProtoWatchStatus::WATCH_STATUS_WATCHING),
                    EnumValue::from(ProtoWatchStatus::WATCH_STATUS_COMPLETED),
                ],
                supports_pull: true,
                supports_push: false,
                native_id_provider: "anilist".into(),
                supported_id_providers: vec!["anilist".into()],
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
        Ok(Response::new(ListRemoteDeltaResponse {
            upserted: self.entries.clone(),
            is_full_snapshot: true,
            next_cursor: "cursor-v1".into(),
            ..Default::default()
        }))
    }

    async fn upsert_remote_entries<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, UpsertRemoteEntriesRequest>,
    ) -> ServiceResult<impl Encodable<UpsertRemoteEntriesResponse> + Send + use<'a>> {
        Ok(Response::new(UpsertRemoteEntriesResponse::default()))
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

pub(super) struct MockMetadataPlugin {
    pub(super) fail_batch_with_rate_limit: AtomicBool,
    pub(super) batch_unimplemented: bool,
    pub(super) batch_calls: AtomicUsize,
    pub(super) single_calls: AtomicUsize,
    pub(super) episode_calls: AtomicUsize,
    pub(super) catalog: Vec<(String, String, u32)>, // (ext_value, title, total_episodes)
}

impl MockMetadataPlugin {
    fn build_item(&self, value: &str) -> Option<MediaMetadata> {
        let (_, title, total_eps) = self.catalog.iter().find(|(v, _, _)| v == value)?;
        Some(MediaMetadata {
            domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
            external_ids: vec![ExternalId {
                provider: "anilist".into(),
                domain: EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME),
                value: value.to_owned(),
                confidence: 1.0,
                ..Default::default()
            }],
            anime_format: EnumValue::from(ProtoAnimeFormat::ANIME_FORMAT_TV),
            release_status: EnumValue::from(ProtoReleaseStatus::RELEASE_STATUS_FINISHED),
            titles: vec![LocalizedText {
                language: "en".into(),
                value: title.clone(),
                ..Default::default()
            }],
            synopses: vec![LocalizedText {
                language: "en".into(),
                value: format!("Synopsis for {title}"),
                ..Default::default()
            }],
            total_episodes: Some(*total_eps),
            runtime_seconds: Some(1440),
            artwork: vec![ProtoArtwork {
                kind: "poster".into(),
                url: format!("https://img.example.invalid/{value}.jpg"),
                language: "en".into(),
                width: Some(460),
                height: Some(650),
                ..Default::default()
            }],
            ..Default::default()
        })
    }
}

impl MetadataPluginService for MockMetadataPlugin {
    async fn get_metadata_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetMetadataCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetMetadataCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetMetadataCapabilitiesResponse {
            capabilities: MessageField::some(MetadataCapabilities {
                supported_domains: vec![EnumValue::from(ProtoMediaDomain::MEDIA_DOMAIN_ANIME)],
                native_id_provider: "anilist".into(),
                supported_id_providers: vec!["anilist".into()],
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
        self.single_calls.fetch_add(1, Ordering::SeqCst);
        let r = req.to_owned_message();
        let ext = r
            .external_id
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing external_id"))?;
        let meta = self
            .build_item(&ext.value)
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
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        if self.batch_unimplemented {
            return Err(ConnectError::unimplemented(
                "BatchGetMediaMetadata is not implemented by this plugin",
            ));
        }
        if self.fail_batch_with_rate_limit.load(Ordering::SeqCst) {
            return Err(ConnectError::resource_exhausted("upstream rate limited"));
        }
        let r = req.to_owned_message();
        let items: Vec<MediaMetadata> = r
            .external_ids
            .iter()
            .filter_map(|e| self.build_item(&e.value))
            .collect();
        Ok(Response::new(BatchGetMediaMetadataResponse {
            items,
            ..Default::default()
        }))
    }

    async fn get_episodes_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetEpisodesMetadataRequest>,
    ) -> ServiceResult<impl Encodable<GetEpisodesMetadataResponse> + Send + use<'a>> {
        self.episode_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(GetEpisodesMetadataResponse::default()))
    }

    async fn search_media_metadata<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, SearchMediaMetadataRequest>,
    ) -> ServiceResult<impl Encodable<SearchMediaMetadataResponse> + Send + use<'a>> {
        Ok(Response::new(SearchMediaMetadataResponse::default()))
    }
}
