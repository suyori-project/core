//! Standalone previews occupy the same revocable worker slot as a transform.
//! They never replace a direct stream or create a second lease on a transform.
use super::super::{cleanup::PendingPlayback, helpers::valid_url};
use super::{Worker, live};
use crate::{
    api::conversions::proto_ts_to_offset,
    registry::{OptionalFeature, PluginRegistry, chrono_to_proto_ts},
    state::CoreState,
    store::playback_pg::Handle,
};
use std::{sync::Arc, time::Duration};
use suyori_contracts::suyori::plugin::v1::{
    GenerateTrickplayRequest, MediaStreamDescriptor, PlaybackTransformPluginServiceClient,
    TrickplaySheet,
};
use time::OffsetDateTime;
use tokio::time::timeout;

const START_BUDGET: Duration = Duration::from_millis(2500);

pub(in crate::api::playback) async fn generate(
    state: &Arc<CoreState>,
    worker: Worker,
    source: &MediaStreamDescriptor,
    pending: &mut PendingPlayback,
) -> Option<TrickplaySheet> {
    if !worker.preview
        || !live(source)
        || !source.supports_byte_range
        || worker.snapshot.active_sessions >= worker.snapshot.max_concurrent_sessions
        || pending.resources.transform.is_some()
    {
        return None;
    }
    let mut original = source.clone();
    original.session_id.clear();
    let limit = OffsetDateTime::now_utc() + time::Duration::hours(4);
    let deadline = source
        .expires_at
        .as_option()
        .and_then(proto_ts_to_offset)
        .map_or(limit, |v| v.min(limit));
    if deadline - OffsetDateTime::now_utc() <= time::Duration::seconds(3) {
        return None;
    }
    original.expires_at = Some(chrono_to_proto_ts(deadline)).into();
    let plugin = worker.snapshot.plugin_id;
    let mut lease = PendingPlayback::new(state, pending.id.user, pending.id.profile);
    let state = Arc::clone(state);
    // A slow worker may still return a handle after the player's deadline
    // or disconnect. The detached task owns cleanup until explicit handoff.
    let task = tokio::spawn(async move {
        let source_url = original.stream_url.clone();
        let request = GenerateTrickplayRequest {
            source_stream: Some(original).into(),
            ..Default::default()
        };
        let result = state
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
        if expires <= OffsetDateTime::now_utc() || expires > deadline || !valid(&sheet, &source_url)
        {
            return None;
        }
        Some((lease, sheet))
    });
    let (mut lease, sheet) = timeout(START_BUDGET, task).await.ok()?.ok()??;
    pending.resources.transform = lease.resources.transform.take();
    Some(sheet)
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
