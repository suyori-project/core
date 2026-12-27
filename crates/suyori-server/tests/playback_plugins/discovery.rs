//! Independent ConnectRPC endpoints with observable requests and delays.
use super::*;
use suyori_contracts::suyori::common::v1::{CacheProgress, CacheState};

fn hash() -> String {
    "ab".repeat(20)
}

pub(super) async fn search(peer: &Catalog, episode: u32) -> SearchByIdsResponse {
    let name = &peer.manifest.id;
    peer.log(&format!("search {name}"));
    if peer.mode() == "ranking" {
        return ranking::search(peer);
    }
    if peer.mode() != "parallel" {
        return SearchByIdsResponse {
            candidates: (0..50)
                .map(|i| ReleaseCandidate {
                    candidate_id: format!("row-{i}"),
                    title: format!(
                        "Test Pattern {name} E{episode:02} item{i} 240p H264 SDR AAC.mp4"
                    ),
                    protocol: ReleaseProtocol::RELEASE_PROTOCOL_HTTP_DIRECT.into(),
                    size_bytes: 200_000,
                    payload_uri: format!("{}/primary.mp4", peer.origin),
                    content_identity: Some(if i == 0 {
                        "shared".into()
                    } else {
                        format!("{name}-{i}")
                    }),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
    }
    let first = name == "alpha";
    let delay = if name == "slow" { 4000 } else { 480 };
    tokio::time::sleep(Duration::from_millis(delay)).await;
    peer.log(&format!("returned {name}"));
    SearchByIdsResponse {
        candidates: vec![ReleaseCandidate {
            candidate_id: format!("{name}-reference"),
            title: if first {
                "Test Pattern".to_owned()
            } else {
                format!("Test Pattern E{episode:02} 240p H264 SDR AAC.mp4")
            },
            indexer_name: name.clone(),
            protocol: ReleaseProtocol::RELEASE_PROTOCOL_BITTORRENT.into(),
            info_hash: if first {
                hash().to_ascii_uppercase()
            } else {
                hash()
            },
            size_bytes: if first { 0 } else { 200_000 },
            seeders: Some(if first { 23 } else { 12 }),
            audio_languages: vec![if first { "en" } else { "ja" }.into()],
            subtitle_languages: vec!["en".into()],
            merged_indexer_ids: vec!["untrusted".into()],
            ..Default::default()
        }],
        ..Default::default()
    }
}

pub(super) fn verify(candidates: &[ReleaseCandidate]) {
    assert_eq!(candidates.len(), 1);
    let item = &candidates[0];
    assert_eq!(item.info_hash, hash());
    assert_eq!(item.merged_indexer_ids, ["alpha", "bravo"]);
    assert_eq!(item.seeders, Some(23));
    assert_eq!(item.size_bytes, 200_000);
    assert_eq!(item.audio_languages, ["en", "ja"]);
    assert!(item.payload_uri.is_empty());
}

pub(super) async fn availability(
    peer: &Catalog,
    req: CheckAvailabilityRequest,
) -> Result<CheckAvailabilityResponse, ConnectError> {
    if peer.mode() != "parallel" {
        let count = req.candidates.len();
        let uri = format!("{}/primary.mp4", peer.origin);
        assert!(req.candidates.iter().all(|item| item.payload_uri == uri));
        peer.log(&format!("source_batch {count}"));
        if peer.mode() == "partial" && count < 100 {
            return Err(ConnectError::unavailable("late source failure"));
        }
        return Ok(CheckAvailabilityResponse {
            items: req
                .candidates
                .into_iter()
                .map(|item| CandidateAvailability {
                    candidate_id: item.candidate_id,
                    state: AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED.into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
    }
    verify(&req.candidates);
    peer.log("availability");
    tokio::time::sleep(Duration::from_millis(180)).await;
    peer.log("available");
    Ok(CheckAvailabilityResponse {
        items: vec![CandidateAvailability {
            candidate_id: req.candidates[0].candidate_id.clone(),
            state: AvailabilityState::AVAILABILITY_STATE_INSTANT_CACHED.into(),
            cache_progress: Some(CacheProgress {
                state: CacheState::CACHE_STATE_READY.into(),
                progress_percent: Some(100),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }],
        ..Default::default()
    })
}

impl ReleaseIntelligencePluginService for Catalog {
    async fn get_release_intelligence_capabilities<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, GetReleaseIntelligenceCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetReleaseIntelligenceCapabilitiesResponse> + Send + use<'a>>
    {
        Ok(Response::new(
            GetReleaseIntelligenceCapabilitiesResponse::default(),
        ))
    }

    async fn analyze_candidates<'a>(
        &'a self,
        _: RequestContext,
        req: ServiceRequest<'_, AnalyzeCandidatesRequest>,
    ) -> ServiceResult<impl Encodable<AnalyzeCandidatesResponse> + Send + use<'a>> {
        let req = req.to_owned_message();
        if self.mode() != "parallel" {
            assert!(
                req.candidates
                    .iter()
                    .all(|item| item.payload_uri.is_empty())
            );
            if self.mode() == "ranking" {
                ranking::verify(&req.candidates);
                self.log("typed analysis");
            }
            self.log(&format!("intel_batch {}", req.candidates.len()));
            return Ok(Response::new(AnalyzeCandidatesResponse {
                signals: req
                    .candidates
                    .into_iter()
                    .map(|item| CandidateSignal {
                        candidate_id: item.candidate_id,
                        signal_key: "preferred".into(),
                        badges: vec!["Batch".into()],
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }));
        }
        verify(&req.candidates);
        self.log("analyze");
        tokio::time::sleep(Duration::from_millis(180)).await;
        self.log("analyzed");
        Ok(Response::new(AnalyzeCandidatesResponse {
            signals: vec![CandidateSignal {
                candidate_id: req.candidates[0].candidate_id.clone(),
                signal_key: "preferred".into(),
                badges: vec!["Verified".into()],
                ..Default::default()
            }],
            ..Default::default()
        }))
    }

    async fn list_rule_packs<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, ListRulePacksRequest>,
    ) -> ServiceResult<impl Encodable<ListRulePacksResponse> + Send + use<'a>> {
        Err::<Response<ListRulePacksResponse>, _>(ConnectError::unimplemented("no rule packs"))
    }

    async fn fetch_rule_pack<'a>(
        &'a self,
        _: RequestContext,
        _: ServiceRequest<'_, FetchRulePackRequest>,
    ) -> ServiceResult<impl Encodable<FetchRulePackResponse> + Send + use<'a>> {
        Err::<Response<FetchRulePackResponse>, _>(ConnectError::unimplemented("no rule packs"))
    }
}
