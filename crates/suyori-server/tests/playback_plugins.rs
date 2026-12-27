//! Test-only wire peer for indexer/source behavior that the public HTTP source
//! does not provide. Launched as a separate process by tests/container/features.py.

#[path = "playback_plugins/discovery.rs"]
mod discovery;
#[path = "playback_plugins/ranking.rs"]
mod ranking;
#[path = "playback_plugins/recovery.rs"]
mod recovery;
#[path = "playback_plugins/subtitles.rs"]
mod subtitles;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::common::v1::{DeliveryMode, HdrProfile, MediaDomain};
use suyori_contracts::suyori::plugin::v1::*;
use suyori_plugin_sdk::{HealthReport, ManifestBuilder, PluginLifecycle, PluginServer};
use time::OffsetDateTime;

#[derive(Clone)]
struct Catalog {
    dir: PathBuf,
    origin: String,
    manifest: PluginManifest,
    ledger: Arc<std::sync::Mutex<recovery::Ledger>>,
}

impl Catalog {
    fn mode(&self) -> String {
        fs::read_to_string(self.dir.join("mode")).unwrap()
    }

    fn capture(&self, candidate: &ReleaseCandidate, payload: &[u8]) {
        if self.mode() == "parallel" {
            discovery::verify(std::slice::from_ref(candidate));
            assert!(payload.is_empty());
            return;
        }
        if self.mode() != "releases" {
            assert_eq!(candidate.candidate_id, PRIMARY);
            return;
        }
        // Only a normalized magnet may cross this boundary. Record the
        // actual bytes for a byte-for-byte check in the provider fixture.
        let bytes = if candidate.payload_uri.starts_with("magnet:?xt=") {
            assert!(payload.is_empty());
            format!("{}\r\n", candidate.payload_uri).into_bytes()
        } else {
            assert!(candidate.payload_uri.is_empty());
            assert!(!payload.is_empty());
            payload.to_vec()
        };
        fs::write(self.dir.join("payload"), bytes).unwrap();
        fs::write(self.dir.join("received"), candidate.candidate_id.as_bytes()).unwrap();
    }

    fn log(&self, event: &str) {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("events"))
            .unwrap();
        writeln!(file, "{event}").unwrap();
    }
}

impl PluginLifecycle for Catalog {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn health_check(&self) -> HealthReport {
        HealthReport::healthy("test catalog ready")
    }
}

const PROTOCOL: ReleaseProtocol = ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT;
const PRIMARY: &str = "opaque-upstream-reference";

impl IndexerPluginService for Catalog {
    async fn get_indexer_capabilities<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, GetIndexerCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIndexerCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetIndexerCapabilitiesResponse {
            capabilities: Some(IndexerCapabilities {
                supported_domains: vec![MediaDomain::MEDIA_DOMAIN_ANIME.into()],
                supported_protocols: vec![PROTOCOL.into()],
                supports_episode_filter: true,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }))
    }

    async fn search_by_ids<'a>(
        &'a self,
        _: RequestContext,
        req: ServiceRequest<'_, SearchByIdsRequest>,
    ) -> ServiceResult<impl Encodable<SearchByIdsResponse> + Send + use<'a>> {
        let msg = req.to_owned_message();
        let n = msg.episode.episode_number.unwrap_or(0);
        let title_prefix = if msg.search_title.trim().is_empty() {
            "Test Pattern".to_owned()
        } else {
            msg.search_title
        };
        if self.dir.join("parallel").exists() {
            return Ok(Response::new(discovery::search(self, n.max(1)).await));
        }
        if self.mode() == "subtitles" {
            return Ok(Response::new(self.subtitle_release()?));
        }
        self.log(&format!("search {n}"));
        while self.dir.join("hold-search").exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let color = if self.mode() == "device" && n == 2 {
            "HEVC SDR"
        } else if self.mode() == "hdr" {
            "HEVC HDR10"
        } else {
            "H264 SDR"
        };
        let candidates = vec![
            ReleaseCandidate {
                candidate_id: PRIMARY.into(),
                title: format!(
                    "{title_prefix} Primary E{n:02} 1080p {color} AAC 5.1 Dual Audio.mp4"
                ),
                indexer_name: "test_catalog".into(),
                protocol: PROTOCOL.into(),
                size_bytes: 1_000_000,
                ..Default::default()
            },
            ReleaseCandidate {
                candidate_id: "fallback-reference".into(),
                title: format!("{title_prefix} Backup E{n:02} 240p H264 AAC.mp4"),
                indexer_name: "test_catalog".into(),
                payload_uri: format!("{}/backup.mp4", self.origin),
                protocol: PROTOCOL.into(),
                size_bytes: 200_000,
                ..Default::default()
            },
        ];
        Ok(Response::new(SearchByIdsResponse {
            candidates,
            ..Default::default()
        }))
    }

    async fn fetch_release_payload<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, FetchReleasePayloadRequest>,
    ) -> ServiceResult<impl Encodable<FetchReleasePayloadResponse> + Send + use<'a>> {
        Err::<Response<FetchReleasePayloadResponse>, _>(ConnectError::unimplemented(
            "no binary payload",
        ))
    }
}

impl SourcePluginService for Catalog {
    async fn get_source_capabilities<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, GetSourceCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetSourceCapabilitiesResponse> + Send + use<'a>> {
        self.log("capabilities");
        Ok(Response::new(GetSourceCapabilitiesResponse {
            capabilities: Some(SourceCapabilities {
                supported_protocols: if self.dir.join("deny-protocol").exists() {
                    vec![ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB.into()]
                } else {
                    vec![
                        PROTOCOL.into(),
                        ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT.into(),
                        ReleaseProtocol::RELEASE_PROTOCOL_USENET_NZB.into(),
                    ]
                },
                supports_instant_cache_check: true,
                supports_uncached_acquisition: !self.dir.join("deny-uncached").exists(),
                supports_async_acquisition: self.mode() == "acquire"
                    && !self.dir.join("deny-async").exists(),
                supports_prewarm: self.mode() != "unsupported",
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }))
    }

    async fn check_availability<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, CheckAvailabilityRequest>,
    ) -> ServiceResult<impl Encodable<CheckAvailabilityResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let n = req.episode.episode_number.unwrap_or(0);
        if self.dir.join("parallel").exists() {
            return Ok(Response::new(discovery::availability(self, req).await?));
        }
        if self.mode() == "subtitles" {
            return Ok(Response::new(self.subtitle_match()?));
        }
        self.log(&format!("availability {n}"));
        let state = if self.mode() == "acquire" || (n == 2 && self.mode() == "uncached") {
            AvailabilityState::AVAILABILITY_STATE_UNCACHED_DOWNLOAD_REQUIRED
        } else {
            AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED
        };
        let releases = self.mode() == "releases";
        if releases {
            assert!(req.candidates.iter().all(|c| c.payload_uri.is_empty()));
        }
        let items = req
            .candidates
            .into_iter()
            .filter(|c| {
                releases || c.candidate_id == PRIMARY || (self.mode() == "device" && n == 2)
            })
            .map(|c| CandidateAvailability {
                candidate_id: c.candidate_id,
                state: state.into(),
                ..Default::default()
            })
            .collect();
        Ok(Response::new(CheckAvailabilityResponse {
            items,
            ..Default::default()
        }))
    }

    async fn resolve_stream<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, ResolveStreamRequest>,
    ) -> ServiceResult<impl Encodable<ResolveStreamResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        self.capture(&req.candidate, &req.raw_payload);
        if req.acquisition_key.is_some() || req.acquisition_session_id.is_some() {
            let reply = self.acquire(req)?;
            while self.dir.join("hold").exists() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            return Ok(reply);
        }
        self.log(&format!("resolve {}", req.allow_uncached));
        let mode = self.mode();
        if mode == "subtitles" {
            return Ok(Response::new(self.subtitle_stream()?));
        }
        if mode == "unavailable" {
            return Err(ConnectError::unavailable(
                "test failure with redaction-canary",
            ));
        }
        let hdr = mode == "hdr";
        let mkv = mode == "incompatible";
        let path = if mkv {
            "incompatible.mkv"
        } else if hdr {
            "hdr.mp4"
        } else {
            "primary.mp4"
        };
        Ok(Response::new(ResolveStreamResponse {
            stream: Some(MediaStreamDescriptor {
                session_id: "opened-source".into(),
                delivery_mode: DeliveryMode::DELIVERY_MODE_DIRECT_STREAM.into(),
                stream_url: format!("{}/{path}", self.origin),
                container: if mkv { "mkv" } else { "mp4" }.into(),
                video_codec: if hdr { "hevc" } else { "h264" }.into(),
                audio_codec: "aac".into(),
                hdr_profile: if hdr {
                    HdrProfile::HDR_PROFILE_HDR10
                } else {
                    HdrProfile::HDR_PROFILE_SDR
                }
                .into(),
                height: 240,
                size_bytes: 200_000,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }))
    }

    async fn prewarm_candidate<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, PrewarmCandidateRequest>,
    ) -> ServiceResult<impl Encodable<PrewarmCandidateResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        if self.mode() == "device" {
            self.log(if req.candidate.candidate_id == "fallback-reference" {
                "hint compatible"
            } else {
                "hint primary"
            });
        } else {
            self.capture(&req.candidate, &req.raw_payload);
        }
        self.log(&format!(
            "hint {} {}",
            req.episode.episode_number.unwrap_or(0),
            req.allow_uncached
        ));
        while self.dir.join("hold").exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        self.log("reserved");
        Ok(Response::new(PrewarmCandidateResponse {
            accepted: true,
            session_id: Some("warm-source".into()),
            expires_at: Some(Timestamp {
                seconds: OffsetDateTime::now_utc().unix_timestamp() + 60,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }))
    }

    async fn release_source_session<'a>(
        &'a self,
        _: RequestContext,
        request: ServiceRequest<'_, ReleaseSourceSessionRequest>,
    ) -> ServiceResult<impl Encodable<ReleaseSourceSessionResponse> + Send + use<'a>> {
        self.release(&request.to_owned_message().session_id)?;
        Ok(Response::new(ReleaseSourceSessionResponse::default()))
    }
}

#[tokio::test]
#[ignore = "run by tests/container/features.py as an isolated test peer"]
async fn serve_test_catalog() {
    let dir = PathBuf::from(std::env::var_os("SUYORI_TEST_PLAYBACK_DIR").unwrap());
    let origin = fs::read_to_string(dir.join("origin")).unwrap();
    let manifest =
        ManifestBuilder::new("test_catalog", "Test Catalog", "0.1.0", "AGPL-3.0-or-later")
            .category(PluginCategory::PLUGIN_CATEGORY_INDEXER)
            .category(PluginCategory::PLUGIN_CATEGORY_SOURCE)
            .category(PluginCategory::PLUGIN_CATEGORY_STORAGE)
            .domain(MediaDomain::MEDIA_DOMAIN_ANIME)
            .domain(MediaDomain::MEDIA_DOMAIN_SHOW)
            .domain(MediaDomain::MEDIA_DOMAIN_MOVIE)
            .build()
            .unwrap();
    let service = Catalog {
        dir: dir.clone(),
        origin,
        manifest,
        ledger: Default::default(),
    };
    if dir.join("parallel").exists() {
        let mut peers = tokio::task::JoinSet::new();
        for id in ["alpha", "bravo", "slow", "source", "analyst"] {
            let mut peer = service.clone();
            peer.manifest.id = id.into();
            peers.spawn(serve(peer, id));
        }
        while let Some(done) = peers.join_next().await {
            done.unwrap();
        }
    } else {
        serve(service, "address").await;
    }
}

async fn serve(service: Catalog, address: &str) {
    let dir = service.dir.clone();
    let handler = Arc::new(service.clone());
    let bound = PluginServer::with_lifecycle(service)
        .register(|router| IndexerPluginServiceExt::register(handler.clone(), router))
        .register(|router| SourcePluginServiceExt::register(handler.clone(), router))
        .register(|router| StoragePluginServiceExt::register(handler.clone(), router))
        .register(|router| ReleaseIntelligencePluginServiceExt::register(handler, router))
        .bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    fs::write(dir.join(address), bound.local_addr().to_string()).unwrap();
    bound
        .serve_until(async move {
            while !dir.join("stop").exists() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
}
