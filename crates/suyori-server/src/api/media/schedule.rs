//! Authenticated UTC airing windows with a cursor bound to the exact filters.
use super::{
    ConnectError, CoreState, GetAiringScheduleRequest, GetAiringScheduleResponse, MessageField,
    RequestContext, episode_to_proto, media_to_proto, require_caller, require_owned_profile,
};
use crate::{
    api::conversions::{attach_entry_progress, proto_domain_to_domain, proto_ts_to_offset},
    store::{
        SecretCipher,
        media_pg::{AiringKey, AiringQuery},
    },
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use suyori_contracts::{
    buffa_types::google::protobuf::Timestamp,
    suyori::{api::v1::AiringScheduleEntry, common::v1::PageResponse},
};
use suyori_domain::media::MediaDomain;
use time::{Duration, OffsetDateTime};

pub(super) async fn get(
    state: &CoreState,
    ctx: &RequestContext,
    req: GetAiringScheduleRequest,
) -> Result<GetAiringScheduleResponse, ConnectError> {
    let caller = require_caller(state, ctx).await?;
    let profile = match req.profile_id.as_deref() {
        Some(raw) => Some(require_owned_profile(state, &caller, raw).await?.profile_id),
        None => None,
    };
    let domain = req
        .domain
        .map(|value| match proto_domain_to_domain(value) {
            Some(d @ (MediaDomain::Anime | MediaDomain::Show)) => Ok(d),
            _ => Err(ConnectError::invalid_argument(
                "schedules require anime or show",
            )),
        })
        .transpose()?;
    let start = instant(req.start_at.as_option())?;
    let end = instant(req.end_at.as_option())?;
    if start >= end {
        return Err(ConnectError::invalid_argument(
            "end_at must follow start_at",
        ));
    }
    let limit = match req.page.page_size {
        0 => 20,
        n => n.min(100),
    };
    let user = caller.user_id;
    let scope = format!(
        "airing:v1:{user}:{profile:?}:{domain:?}:{}:{}",
        start.unix_timestamp_nanos(),
        end.unix_timestamp_nanos()
    );
    let cursor = Cursor {
        cipher: &state.secrets.cipher,
        scope: scope.as_bytes(),
    };
    let after = cursor.decode(&req.page.page_token)?;
    let mut rows = state
        .store
        .scheduled_episodes(AiringQuery {
            user,
            profile,
            domain,
            start: ceiling(start),
            end: ceiling(end),
            after,
            limit: limit + 1,
        })
        .await
        .map_err(|_| ConnectError::internal("cannot read airing schedule"))?;
    let next_page_token = if rows.len() > limit as usize {
        rows.truncate(limit as usize);
        let ep = &rows[limit as usize - 1].episode;
        let at = ep
            .aired_at
            .ok_or_else(|| ConnectError::internal("missing airing date"))?;
        cursor.encode((at, ep.canonical_media_id, ep.canonical_episode_id))?
    } else {
        String::new()
    };
    let progress_map = if let Some(pid) = profile {
        let entry_ids: Vec<uuid::Uuid> = rows
            .iter()
            .filter_map(|r| r.entry.is_some().then_some(r.media.canonical_id))
            .collect();
        state
            .store
            .load_entry_progress_batch(pid, &entry_ids)
            .await
            .map_err(|_| ConnectError::internal("cannot load schedule progress"))?
    } else {
        std::collections::HashMap::new()
    };
    let entries = rows
        .into_iter()
        .map(|row| {
            let mut media =
                media_to_proto(&row.media, profile.unwrap_or_default(), row.entry.as_ref());
            if let Some(proto_entry) = media.profile_entry.as_option_mut() {
                attach_entry_progress(proto_entry, progress_map.get(&row.media.canonical_id));
            }
            AiringScheduleEntry {
                media: MessageField::some(media),
                episode: MessageField::some(episode_to_proto(&row.episode)),
                ..Default::default()
            }
        })
        .collect();
    Ok(GetAiringScheduleResponse {
        entries,
        page: MessageField::some(PageResponse {
            next_page_token,
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn instant(field: Option<&Timestamp>) -> Result<OffsetDateTime, ConnectError> {
    field
        .and_then(proto_ts_to_offset)
        .filter(|t| (1..=9999).contains(&t.year()))
        .ok_or_else(|| ConnectError::invalid_argument("valid start_at and end_at are required"))
}

// PostgreSQL stores whole microseconds. Both inequalities in [start,end)
// require a ceiling to preserve sub-microsecond boundaries.
fn ceiling(t: OffsetDateTime) -> OffsetDateTime {
    let extra = (1000 - t.nanosecond() % 1000) % 1000;
    t.saturating_add(Duration::nanoseconds(i64::from(extra)))
}

struct Cursor<'a> {
    cipher: &'a SecretCipher,
    scope: &'a [u8],
}

impl Cursor<'_> {
    fn decode(&self, raw: &str) -> Result<Option<AiringKey>, ConnectError> {
        let invalid = || ConnectError::invalid_argument("invalid schedule cursor");
        if raw.is_empty() {
            return Ok(None);
        }
        if raw.len() > 512 {
            return Err(invalid());
        }
        let packed = URL_SAFE_NO_PAD.decode(raw).map_err(|_| invalid())?;
        let (nonce, data) = packed.split_at_checked(12).ok_or_else(invalid)?;
        let plain = self
            .cipher
            .decrypt(data, nonce, self.scope)
            .map_err(|_| invalid())?;
        serde_json::from_slice(&plain)
            .map(Some)
            .map_err(|_| invalid())
    }

    fn encode(&self, key: AiringKey) -> Result<String, ConnectError> {
        let error = || ConnectError::internal("cannot encode schedule cursor");
        let data = serde_json::to_vec(&key).map_err(|_| error())?;
        let (sealed, mut nonce) = self
            .cipher
            .encrypt(&data, self.scope)
            .map_err(|_| error())?;
        nonce.extend_from_slice(&sealed);
        Ok(URL_SAFE_NO_PAD.encode(nonce))
    }
}
