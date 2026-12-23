//! Test-only provider ledger. Keep private keys in memory and log event names only.
use super::*;
use suyori_contracts::suyori::common::v1::{CacheProgress, CacheState, EpisodeRef};

#[derive(Default)]
pub(super) struct Ledger(Option<Record>);

struct Record {
    key: String,
    candidate: ReleaseCandidate,
    episode: EpisodeRef,
    polls: u32,
}

const SLOT: &str = "private-source-slot";

impl Catalog {
    pub(super) fn acquire(
        &self,
        req: ResolveStreamRequest,
    ) -> ServiceResult<ResolveStreamResponse> {
        let Some(key) = req.acquisition_key else {
            return Err(ConnectError::invalid_argument("missing key"));
        };
        if !req.allow_uncached
            || key.is_empty()
            || req.candidate.candidate_id != PRIMARY
            || req.episode.episode_number != Some(1)
        {
            return Err(ConnectError::invalid_argument("invalid acquisition scope"));
        }
        let mut ledger = self
            .ledger
            .lock()
            .map_err(|_| ConnectError::internal("ledger unavailable"))?;
        let poll = req.acquisition_session_id.as_deref();
        if poll.is_some() && self.dir.join("gone").exists() {
            ledger.0 = None;
            self.log("expired upstream");
            return Err(ConnectError::not_found("slot expired"));
        }
        if ledger.0.is_none() {
            if poll.is_some() {
                return Err(ConnectError::not_found("slot expired"));
            }
            self.log("created");
            ledger.0 = Some(Record {
                key: key.clone(),
                candidate: (*req.candidate).clone(),
                episode: (*req.episode).clone(),
                polls: 0,
            });
        }
        let entry = ledger
            .0
            .as_mut()
            .ok_or_else(|| ConnectError::not_found("missing slot"))?;
        if entry.key != key
            || entry.candidate != *req.candidate
            || entry.episode != *req.episode
            || poll.is_some_and(|s| s != SLOT)
        {
            self.log("scope mismatch");
            return Err(ConnectError::failed_precondition("scope mismatch"));
        }
        let (state, percent) = if poll.is_none() {
            self.log("start");
            if self.dir.join("lose").exists() {
                return Err(ConnectError::unavailable("lost initial reply"));
            }
            (CacheState::CACHE_STATE_QUEUED, None)
        } else {
            self.log("poll");
            if self.dir.join("outage").exists() {
                return Err(ConnectError::unavailable("temporarily unavailable"));
            }
            entry.polls += 1;
            if self.dir.join("failed").exists() {
                (CacheState::CACHE_STATE_FAILED, None)
            } else if entry.polls == 1 {
                (CacheState::CACHE_STATE_CACHING, Some(47))
            } else {
                (CacheState::CACHE_STATE_READY, Some(100))
            }
        };
        let pending = matches!(
            state,
            CacheState::CACHE_STATE_QUEUED | CacheState::CACHE_STATE_CACHING
        );
        let malformed = self.dir.join("malformed").exists();
        Ok(Response::new(ResolveStreamResponse {
            acquisition_session_id: pending.then(|| SLOT.to_owned()),
            acquisition_expires_at: pending
                .then(|| Timestamp {
                    seconds: OffsetDateTime::now_utc().unix_timestamp()
                        + if self.dir.join("short").exists() {
                            3
                        } else {
                            90
                        },
                    ..Default::default()
                })
                .into(),
            cache_progress: Some(CacheProgress {
                state: state.into(),
                progress_percent: if malformed { Some(101) } else { percent },
                retry_after_seconds: u32::from(pending),
                ..Default::default()
            })
            .into(),
            stream: (state == CacheState::CACHE_STATE_READY)
                .then(|| MediaStreamDescriptor {
                    session_id: "private-ready-stream".into(),
                    delivery_mode: DeliveryMode::DELIVERY_MODE_DIRECT_STREAM.into(),
                    stream_url: format!("{}/primary.mp4", self.origin),
                    container: "mp4".into(),
                    video_codec: "h264".into(),
                    audio_codec: "aac".into(),
                    hdr_profile: HdrProfile::HDR_PROFILE_SDR.into(),
                    height: 240,
                    size_bytes: 200_000,
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        }))
    }

    pub(super) fn release(&self, id: &str) -> Result<(), ConnectError> {
        if self.dir.join("release-failure").exists() {
            self.log("release failed");
            return Err(ConnectError::unavailable("release temporarily unavailable"));
        }
        match id {
            "warm-source" => self.log("released reservation"),
            "opened-source" => self.log("released playback"),
            SLOT | "private-ready-stream" => {
                let mut ledger = self
                    .ledger
                    .lock()
                    .map_err(|_| ConnectError::internal("ledger unavailable"))?;
                if ledger.0.take().is_none() {
                    self.log("already released");
                    return Err(ConnectError::not_found("slot already released"));
                }
                self.log(if id == SLOT {
                    "released pending"
                } else {
                    "released stream"
                });
            }
            _ => return Err(ConnectError::invalid_argument("unrecognized test session")),
        }
        Ok(())
    }
}
