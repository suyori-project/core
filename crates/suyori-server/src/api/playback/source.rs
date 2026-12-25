//! Open one source URL and retain its upstream handle for cleanup.

use suyori_config::{DeliveryPolicyConfig, RankingProfileConfig};
use suyori_contracts::suyori::common::v1::{DeliveryMode, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{
    GetStorageDirectUrlRequest, GetStorageDirectUrlResponse, MediaStreamDescriptor,
    ReleaseCandidate, ResolveStreamRequest, ResolveStreamResponse, SourceCapabilities,
    SourcePluginServiceClient, StoragePluginServiceClient,
};
use suyori_domain::playback::RankedCandidate;

use crate::registry::PluginRegistry;
use crate::relay::{RenewalRecipe, source_renewal_recipe, upstream_matches_plugin_endpoint};
use crate::state::CoreState;
use crate::store::playback_pg::{Handle, Resources};

use super::discovery::{Candidates, Refs, StorageMatch};
use super::helpers::{file_extension, normalize_container, valid_url};

/// Opened upstream media stream paired with its optional server-side renewal recipe.
pub(super) struct OpenedSource {
    pub descriptor: MediaStreamDescriptor,
    pub renewal: Option<RenewalRecipe>,
    pub allow_private_upstream: bool,
}

pub(super) async fn storage_url(
    state: &CoreState,
    item: Handle,
) -> Result<GetStorageDirectUrlResponse, ()> {
    let id = item.id;
    let direct = state
        .plugins
        .execute_guarded(&item.plugin, |cfg| async move {
            let client =
                StoragePluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
            let resp = client
                .get_storage_direct_url(GetStorageDirectUrlRequest {
                    item_id: id,
                    ttl_seconds: 3600,
                    ..Default::default()
                })
                .await
                .map_err(|_| "storage signing failed".to_string())?;
            Ok(resp.into_view().to_owned_message())
        })
        .await
        .map_err(|_| ())?;
    if !valid_url(&direct.url)
        || direct
            .expires_at
            .as_option()
            .is_some_and(|t| t.seconds <= time::OffsetDateTime::now_utc().unix_timestamp())
    {
        return Err(());
    }
    Ok(direct)
}

/// The same technical fields are available before signing a storage URL.
pub(super) fn storage_descriptor(
    sm: &StorageMatch,
    chosen: &RankedCandidate,
) -> Result<MediaStreamDescriptor, ()> {
    let parsed = &chosen.parsed;
    let container = file_extension(&sm.video.path)
        .map(normalize_container)
        .ok_or(())?;
    Ok(MediaStreamDescriptor {
        delivery_mode: DeliveryMode::DELIVERY_MODE_DIRECT_STREAM.into(),
        container,
        video_codec: parsed.video_codec.clone().unwrap_or_default(),
        audio_codec: parsed.audio_codec.clone().unwrap_or_default(),
        hdr_profile: hdr_profile(&parsed.hdr_profile).into(),
        height: parsed.height.unwrap_or_default(),
        size_bytes: sm.video.size_bytes,
        supports_byte_range: sm.supports_range,
        ..Default::default()
    })
}

pub(super) async fn open(
    state: &CoreState,
    candidates: &Candidates,
    refs: &Refs,
    chosen: &RankedCandidate,
    ranking: &RankingProfileConfig,
    _delivery: &DeliveryPolicyConfig,
    resources: &mut Resources,
) -> Result<OpenedSource, ()> {
    let key = &chosen.candidate.candidate_id;
    if let Some(sm) = candidates.storage.get(key) {
        let plugin = chosen.candidate.source_plugin_id.clone();
        let item_id = sm.video.item_id.clone();
        let direct = storage_url(
            state,
            Handle {
                plugin: plugin.clone(),
                id: item_id.clone(),
            },
        )
        .await?;
        let descriptor = MediaStreamDescriptor {
            stream_url: direct.url,
            required_headers: direct.headers,
            expires_at: direct.expires_at,
            ..storage_descriptor(sm, chosen)?
        };
        return Ok(OpenedSource {
            descriptor,
            renewal: Some(RenewalRecipe::Storage { plugin, item_id }),
            allow_private_upstream: true,
        });
    }
    let route = candidates.releases.get(key).ok_or(())?;
    let plugin = &route.source;
    let (candidate, raw_payload) = super::payload::materialize(state, route).await?;
    // Store the scrubbed `candidate` returned by `materialize` so private indexer
    // HTTP `payload_uri` URLs (which may contain passkeys/API keys) never reach source plugins.
    let renewal = source_renewal_recipe(
        plugin,
        Some(route.indexer.as_str()),
        &candidate,
        &raw_payload,
        refs.episode.as_ref(),
        !ranking.cached_only,
    );
    #[allow(deprecated)]
    let request = ResolveStreamRequest {
        candidate: Some(candidate).into(),
        raw_payload,
        episode: refs.episode.clone().into(),
        allow_uncached: !ranking.cached_only,
        prefer_direct_redirect: false,
        ..Default::default()
    };
    let response = resolve(state, plugin, request).await?.ok_or(())?;
    let stream = response.stream.into_option().ok_or(())?;
    let descriptor = accept(plugin, stream, ranking, resources)?;
    let allow_private_upstream =
        upstream_matches_plugin_endpoint(state, plugin, &descriptor.stream_url);
    Ok(OpenedSource {
        descriptor,
        renewal,
        allow_private_upstream,
    })
}

pub(super) fn can_acquire(caps: &SourceCapabilities, candidate: &ReleaseCandidate) -> bool {
    caps.supports_async_acquisition
        && caps.supports_uncached_acquisition
        && caps.supported_protocols.contains(&candidate.protocol)
}

pub(super) async fn resolve(
    state: &CoreState,
    plugin: &str,
    request: ResolveStreamRequest,
) -> Result<Option<ResolveStreamResponse>, ()> {
    match state
        .plugins
        .execute_connect_guarded(plugin, |cfg| async move {
            let http = PluginRegistry::http_client_for(&cfg).map_err(|_| {
                suyori_contracts::connectrpc::ConnectError::internal(
                    "source HTTP client initialization failed",
                )
            })?;
            let client = SourcePluginServiceClient::new(http, cfg);
            client
                .resolve_stream(request)
                .await
                .map(|r| r.into_view().to_owned_message())
        })
        .await
    {
        Ok(Ok(response)) => Ok(Some(response)),
        Ok(Err(err)) if err.code == suyori_contracts::connectrpc::ErrorCode::NotFound => Ok(None),
        Ok(Err(_)) | Err(_) => Err(()),
    }
}

pub(super) fn accept(
    plugin: &str,
    stream: MediaStreamDescriptor,
    ranking: &RankingProfileConfig,
    resources: &mut Resources,
) -> Result<MediaStreamDescriptor, ()> {
    if !stream.session_id.trim().is_empty() {
        resources.source = Some(Handle {
            plugin: plugin.to_owned(),
            id: stream.session_id.clone(),
        });
    }
    if !valid_url(&stream.stream_url)
        || stream
            .expires_at
            .as_option()
            .is_some_and(|t| t.seconds <= time::OffsetDateTime::now_utc().unix_timestamp())
        || ranking
            .max_size_bytes
            .is_some_and(|limit| stream.size_bytes > limit)
    {
        return Err(());
    }
    Ok(stream)
}

pub(super) fn hdr_profile(name: &str) -> HdrProfile {
    match name {
        "hdr10" => HdrProfile::HDR_PROFILE_HDR10,
        "hdr10_plus" => HdrProfile::HDR_PROFILE_HDR10_PLUS,
        "dolby_vision" => HdrProfile::HDR_PROFILE_DOLBY_VISION,
        "hlg" => HdrProfile::HDR_PROFILE_HLG,
        "sdr" => HdrProfile::HDR_PROFILE_SDR,
        _ => HdrProfile::HDR_PROFILE_UNSPECIFIED,
    }
}
