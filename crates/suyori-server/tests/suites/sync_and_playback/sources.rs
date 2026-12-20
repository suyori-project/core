use super::*;

pub(super) struct MockIndexerPlugin {
    pub(super) candidates: Vec<ReleaseCandidate>,
}

impl IndexerPluginService for MockIndexerPlugin {
    async fn get_indexer_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetIndexerCapabilitiesResponse::default()))
    }

    async fn search_by_ids<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, SearchByIdsRequest>,
    ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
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
        Err::<Response<FetchReleasePayloadResponse>, _>(ConnectError::unimplemented("unused"))
    }
}

pub(super) struct MockSourcePlugin {
    pub(super) resolved_candidates: Mutex<Vec<String>>,
    pub(super) released_sessions: Mutex<Vec<String>>,
    pub(super) stream_container_override: Option<String>,
}

impl SourcePluginService for MockSourcePlugin {
    async fn get_source_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetSourceCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetSourceCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetSourceCapabilitiesResponse::default()))
    }

    async fn check_availability<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, CheckAvailabilityRequest>,
    ) -> ServiceResult<impl Encodable<CheckAvailabilityResponse> + Send + use<'a>> {
        let r = req.to_owned_message();
        let items = r
            .candidates
            .into_iter()
            .map(|c| CandidateAvailability {
                candidate_id: c.candidate_id,
                state: EnumValue::from(AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED),
                ..Default::default()
            })
            .collect();
        Ok(Response::new(CheckAvailabilityResponse {
            items,
            ..Default::default()
        }))
    }

    async fn prewarm_candidate<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PrewarmCandidateRequest>,
    ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
        Err::<Response<PrewarmCandidateResponse>, _>(ConnectError::unimplemented(
            "prewarm not supported",
        ))
    }

    async fn resolve_stream<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, ResolveStreamRequest>,
    ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
        let r = req.to_owned_message();
        let cand = r
            .candidate
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("missing candidate"))?;
        self.resolved_candidates
            .lock()
            .await
            .push(cand.candidate_id.clone());

        let container = self.stream_container_override.clone().unwrap_or_else(|| {
            if cand.title.to_ascii_lowercase().contains(".mp4") {
                "mp4".into()
            } else {
                "mkv".into()
            }
        });
        let session_id = format!("src-sess-{}", cand.candidate_id);

        Ok(Response::new(ResolveStreamResponse {
            stream: MessageField::some(MediaStreamDescriptor {
                session_id,
                delivery_mode: EnumValue::from(ProtoDeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT),
                stream_url: format!(
                    "https://cdn.example.invalid/secret-token/{}.{}",
                    cand.candidate_id, container
                ),
                container,
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                width: 1280,
                height: 720,
                size_bytes: cand.size_bytes,
                supports_byte_range: true,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn release_source_session<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, ReleaseSourceSessionRequest>,
    ) -> ServiceResult<impl Encodable<ReleaseSourceSessionResponse> + Send + use<'a>> {
        let r = req.to_owned_message();
        self.released_sessions.lock().await.push(r.session_id);
        Ok(Response::new(ReleaseSourceSessionResponse::default()))
    }
}
