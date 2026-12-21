//! Advertised features are read from the actual worker, including on recovery.
use super::{CoreState, TransformWorkerSnapshot, mode};
use crate::registry::{OptionalFeature, PluginRegistry};
use suyori_contracts::suyori::common::v1::HardwareAccelKind as Accel;
use suyori_contracts::suyori::plugin::v1::{
    GetTransformCapabilitiesRequest, PlaybackTransformPluginServiceClient,
};

pub(in crate::api::playback) struct Worker {
    pub snapshot: TransformWorkerSnapshot,
    pub probe: bool,
    pub preview: bool,
}

pub(in crate::api::playback) async fn capabilities(
    state: &CoreState,
    id: &str,
    budget_ms: Option<u64>,
) -> Result<Worker, ()> {
    let entry = state.plugins.get(id).map_err(|_| ())?;
    let was_unhealthy = entry.status_record().await.health
        == suyori_contracts::suyori::common::v1::HealthState::HEALTH_STATE_UNHEALTHY;
    let discover = |cfg| async move {
        let client =
            PlaybackTransformPluginServiceClient::new(PluginRegistry::http_client_for(&cfg)?, cfg);
        client
            .get_transform_capabilities(GetTransformCapabilitiesRequest::default())
            .await
            .map_err(|_| "transform capabilities failed".to_string())?
            .into_view()
            .to_owned_message()
            .capabilities
            .into_option()
            .ok_or_else(|| "missing transform capabilities".into())
    };
    let caps = match budget_ms {
        Some(ms) => {
            state
                .plugins
                .optional_guarded(
                    id,
                    OptionalFeature::InspectionCapabilities,
                    Some(ms),
                    discover,
                )
                .await
        }
        None => state.plugins.execute_guarded(id, discover).await,
    }
    .map_err(|_| ())?;
    if was_unhealthy && budget_ms.is_none() {
        // Refresh real health after a successful half-open capability probe.
        let _ = state.plugins.probe_plugin(id).await;
    }
    Ok(Worker {
        probe: caps.supports_probe_media,
        preview: caps.supports_generate_trickplay,
        snapshot: TransformWorkerSnapshot {
            plugin_id: id.to_owned(),
            supported_modes: caps
                .supported_modes
                .iter()
                .filter_map(|m| mode(m.as_known()?))
                .collect(),
            hardware_accel: caps
                .hardware_accel
                .iter()
                .filter_map(|hw| {
                    Some(
                        match hw.as_known()? {
                            Accel::HARDWARE_ACCEL_KIND_QSV => "qsv",
                            Accel::HARDWARE_ACCEL_KIND_VAAPI => "vaapi",
                            Accel::HARDWARE_ACCEL_KIND_NVENC => "nvenc",
                            Accel::HARDWARE_ACCEL_KIND_NONE => "none",
                            _ => return None,
                        }
                        .to_owned(),
                    )
                })
                .collect(),
            preserves_ass_subtitles: caps.preserves_ass_subtitles,
            preserves_embedded_fonts: caps.preserves_embedded_fonts,
            preserves_chapters: caps.preserves_chapters,
            preserves_hdr_metadata: caps.preserves_hdr_metadata,
            max_concurrent_sessions: caps.max_concurrent_sessions,
            active_sessions: caps.active_sessions,
        },
    })
}
