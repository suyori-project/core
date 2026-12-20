//! A storage adapter with an explicit moviehash and a source with one
//! matched file. The subtitle suite serves the actual video over loopback.
use super::*;

const FILE: &str = "SIGNAL.S01E01.Stat.VP9.Opus.webm";
const ID: &str = "chosen-item";

impl Catalog {
    fn original(&self) -> Result<StorageItem, ConnectError> {
        let size = fs::metadata(self.dir.join("selected.webm"))
            .map_err(|_| ConnectError::not_found("missing fixture"))?
            .len();
        let mut item = StorageItem {
            item_id: ID.into(),
            path: format!("1399/Path-Marker/{FILE}"),
            size_bytes: size,
            ..Default::default()
        };
        item.hashes
            .insert("crc64".into(), "1111222233334444".into());
        Ok(item)
    }

    pub(super) fn subtitle_release(&self) -> Result<SearchByIdsResponse, ConnectError> {
        Ok(SearchByIdsResponse {
            candidates: vec![ReleaseCandidate {
                candidate_id: PRIMARY.into(),
                title: "Harbor Signal S01E01 VP9 Opus.webm".into(),
                indexer_name: "test_catalog".into(),
                protocol: PROTOCOL.into(),
                payload_uri: format!("{}/selected.webm", self.origin),
                size_bytes: self.original()?.size_bytes,
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    pub(super) fn subtitle_match(&self) -> Result<CheckAvailabilityResponse, ConnectError> {
        self.log("matched video");
        Ok(CheckAvailabilityResponse {
            items: vec![CandidateAvailability {
                candidate_id: PRIMARY.into(),
                state: AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED.into(),
                matched_file_names: vec!["Path-Marker/SIGNAL.S01E01.Selected.webm".into()],
                matched_file_size_bytes: Some(self.original()?.size_bytes),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    pub(super) fn subtitle_stream(&self) -> Result<ResolveStreamResponse, ConnectError> {
        Ok(ResolveStreamResponse {
            stream: Some(MediaStreamDescriptor {
                session_id: "opened-source".into(),
                delivery_mode: DeliveryMode::DELIVERY_MODE_DIRECT_STREAM.into(),
                stream_url: format!("{}/selected.webm", self.origin),
                container: "webm".into(),
                video_codec: "vp9".into(),
                audio_codec: "opus".into(),
                hdr_profile: HdrProfile::HDR_PROFILE_SDR.into(),
                height: 240,
                size_bytes: self.original()?.size_bytes,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
    }
}

impl StoragePluginService for Catalog {
    async fn get_storage_capabilities<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, GetStorageCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetStorageCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetStorageCapabilitiesResponse {
            capabilities: Some(StorageCapabilities {
                read_only: true,
                supports_direct_url: true,
                supports_file_hashing: true,
                hash_algorithms: vec!["moviehash".into()],
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }))
    }

    async fn list_storage_items<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, ListStorageItemsRequest>,
    ) -> ServiceResult<impl Encodable<ListStorageItemsResponse> + Send + use<'a>> {
        Ok(Response::new(ListStorageItemsResponse {
            items: vec![self.original()?],
            ..Default::default()
        }))
    }

    async fn stat_storage_item<'a>(
        &'a self,
        _: RequestContext,
        req: ServiceRequest<'_, StatStorageItemRequest>,
    ) -> ServiceResult<impl Encodable<StatStorageItemResponse> + Send + use<'a>> {
        if req.to_owned_message().item_id != ID {
            return Err(ConnectError::not_found("unexpected item"));
        }
        self.log("stat selected");
        let mut item = self.original()?;
        let hash = fs::read_to_string(self.dir.join("moviehash"))
            .map_err(|_| ConnectError::unavailable("hash unavailable"))?;
        item.hashes.insert("moviehash".into(), hash);
        if self.dir.join("changed").exists() {
            item.size_bytes += 1;
        }
        Ok(Response::new(StatStorageItemResponse {
            item: Some(item).into(),
            ..Default::default()
        }))
    }

    async fn get_storage_direct_url<'a>(
        &'a self,
        _: RequestContext,
        req: ServiceRequest<'_, GetStorageDirectUrlRequest>,
    ) -> ServiceResult<impl Encodable<GetStorageDirectUrlResponse> + Send + use<'a>> {
        if req.to_owned_message().item_id != ID {
            return Err(ConnectError::not_found("unexpected item"));
        }
        Ok(Response::new(GetStorageDirectUrlResponse {
            url: format!("{}/selected.webm", self.origin),
            ..Default::default()
        }))
    }
}
