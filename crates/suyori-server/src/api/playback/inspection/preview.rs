//! Standalone previews occupy the same revocable worker slot as a transform.
//! They never replace a direct stream or create a second lease on a transform.
use super::super::{
    cleanup::PendingPlayback, helpers::valid_url, source::OpenedSource,
    transform::mint_stream_grant,
};
use super::{Worker, live};
use crate::{
    api::conversions::proto_ts_to_offset,
    registry::{OptionalFeature, PluginRegistry, chrono_to_proto_ts},
    relay::{GrantAudience, GrantRequest, TicketKind, UpstreamTimeoutProfile, issue_grant},
    state::CoreState,
    store::playback_pg::Handle,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use suyori_contracts::suyori::plugin::v1::{
    GenerateTrickplayRequest, MediaStreamDescriptor, PlaybackTransformPluginServiceClient,
    TrickplaySheet,
};
use time::OffsetDateTime;
use tokio::time::{Instant, timeout_at};

const START_BUDGET: Duration = Duration::from_millis(1000);

pub(in crate::api::playback) struct PendingPreview {
    task: tokio::task::JoinHandle<Option<ReadyPreview>>,
    deadline: Instant,
}

pub(in crate::api::playback) struct ReadyPreview {
    lease: PendingPlayback,
    sheet: TrickplaySheet,
    expires: OffsetDateTime,
}

pub(in crate::api::playback) async fn start_preview(
    state: &Arc<CoreState>,
    worker: Worker,
    source: &OpenedSource,
    worker_input: Option<&MediaStreamDescriptor>,
    pending: &mut PendingPlayback,
) -> Option<PendingPreview> {
    if !worker.preview
        || !live(&source.descriptor)
        || !source.descriptor.supports_byte_range
        || worker.snapshot.active_sessions >= worker.snapshot.max_concurrent_sessions
        || pending.resources.transform.is_some()
    {
        return None;
    }
    let mut original = match worker_input {
        Some(existing) => existing.clone(),
        None => mint_stream_grant(state, pending, source, GrantAudience::Internal)
            .await
            .ok()?,
    };
    original.session_id.clear();
    let limit = OffsetDateTime::now_utc() + time::Duration::hours(4);
    let expires_limit = original
        .expires_at
        .as_option()
        .and_then(proto_ts_to_offset)
        .map_or(limit, |v| v.min(limit));
    if expires_limit - OffsetDateTime::now_utc() <= time::Duration::seconds(3) {
        return None;
    }
    original.expires_at = Some(chrono_to_proto_ts(expires_limit)).into();
    let plugin = worker.snapshot.plugin_id;
    let mut lease = PendingPlayback::new(state, pending.id.user, pending.id.profile);
    let task_state = Arc::clone(state);
    // A slow worker may still return a handle after the player's deadline
    // or disconnect. The detached task owns cleanup until explicit handoff.
    let task = tokio::spawn(async move {
        let source_url = original.stream_url.clone();
        let request = GenerateTrickplayRequest {
            source_stream: Some(original).into(),
            ..Default::default()
        };
        let result = task_state
            .plugins
            .optional_guarded(
                &plugin,
                OptionalFeature::GenerateTrickplay,
                None,
                |cfg| async move {
                    let worker = PlaybackTransformPluginServiceClient::new(
                        PluginRegistry::http_client_for(&cfg)?,
                        cfg,
                    );
                    let response = worker
                        .generate_trickplay(request)
                        .await
                        .map_err(|_| "preview generation failed".to_owned())?;
                    Ok(response.into_view().to_owned_message())
                },
            )
            .await
            .ok()?;
        let id = result.transform_session_id;
        if id.trim().is_empty() {
            return None;
        }
        lease.resources.transform = Some(Handle { plugin, id });
        let expires = proto_ts_to_offset(result.expires_at.as_option()?)?;
        let sheet = result.trickplay.into_option()?;
        if expires <= OffsetDateTime::now_utc()
            || expires > expires_limit
            || !valid(&sheet, &source_url)
        {
            return None;
        }
        Some(ReadyPreview {
            lease,
            sheet,
            expires,
        })
    });
    Some(PendingPreview {
        task,
        deadline: Instant::now() + START_BUDGET,
    })
}

impl PendingPreview {
    pub(in crate::api::playback) async fn wait(self) -> Option<ReadyPreview> {
        if self.task.is_finished() {
            return self.task.await.ok().flatten();
        }
        timeout_at(self.deadline, self.task).await.ok()?.ok()?
    }
}

impl ReadyPreview {
    pub(in crate::api::playback) async fn finalize(
        self,
        state: &Arc<CoreState>,
        pending: &mut PendingPlayback,
    ) -> Option<TrickplaySheet> {
        let Self {
            mut lease,
            mut sheet,
            expires,
        } = self;
        if pending.resources.transform.is_some() {
            return None;
        }

        // Wrap every worker trickplay URL in a public `/media/assets/` relay ticket.
        let raw_vtt = sheet.vtt_url.take()?;
        let minted_vtt = issue_grant(
            state,
            GrantRequest {
                session_id: pending.id.id,
                kind: TicketKind::Asset,
                audience: GrantAudience::Public,
                upstream_url: raw_vtt,
                upstream_headers: BTreeMap::new(),
                content_type: Some("text/vtt; charset=utf-8".to_owned()),
                content_length: None,
                supports_byte_range: true,
                upstream_expires_at: Some(expires),
                session_expires_at: None,
                allow_private_upstream: true,
                timeout_profile: UpstreamTimeoutProfile::ProgressiveTransform,
                renewal: None,
                path_suffix: None,
                max_concurrent_streams: None,
            },
        )
        .await
        .ok()?;
        pending.has_relay_grants = true;
        sheet.vtt_url = Some(minted_vtt.url);

        let mut relayed_sprites = Vec::with_capacity(sheet.sprite_urls.len());
        for raw_sprite in &sheet.sprite_urls {
            let minted = issue_grant(
                state,
                GrantRequest {
                    session_id: pending.id.id,
                    kind: TicketKind::Asset,
                    audience: GrantAudience::Public,
                    upstream_url: raw_sprite.clone(),
                    upstream_headers: BTreeMap::new(),
                    content_type: Some("image/jpeg".to_owned()),
                    content_length: None,
                    supports_byte_range: true,
                    upstream_expires_at: Some(expires),
                    session_expires_at: None,
                    allow_private_upstream: true,
                    timeout_profile: UpstreamTimeoutProfile::ProgressiveTransform,
                    renewal: None,
                    path_suffix: None,
                    max_concurrent_streams: None,
                },
            )
            .await
            .ok()?;
            relayed_sprites.push(minted.url);
        }
        sheet.sprite_urls = relayed_sprites;
        pending.resources.transform = lease.resources.transform.take();
        Some(sheet)
    }
}

fn valid(sheet: &TrickplaySheet, source: &str) -> bool {
    let Some(index) = sheet.vtt_url.as_deref() else {
        return false;
    };
    let Ok(url) = reqwest::Url::parse(index) else {
        return false;
    };
    let origin = url.origin();
    let allowed = |raw: &str| {
        raw != source
            && raw.len() <= 8192
            && valid_url(raw)
            && reqwest::Url::parse(raw).is_ok_and(|v| v.origin() == origin)
    };
    allowed(index)
        && sheet.interval_seconds > 0
        && sheet.tile_width > 0
        && sheet.tile_height > 0
        && sheet.columns > 0
        && sheet.rows > 0
        && (1..=256).contains(&sheet.sprite_urls.len())
        && sheet
            .sprite_urls
            .iter()
            .all(|sprite| sprite != index && allowed(sprite))
}
