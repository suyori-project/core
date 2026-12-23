//! `suyori.api.v1.ProfileService` — strictly scoped to `caller.user_id` with AEAD-encrypted
//! external tracker OAuth credentials persisted in PostgreSQL.

use std::{collections::HashMap, sync::Arc};

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::api::v1::{
    CompleteProfileTrackerOAuthRequest, CompleteProfileTrackerOAuthResponse, CreateProfileRequest,
    CreateProfileResponse, DeleteProfileRequest, DeleteProfileResponse, ListProfilesRequest,
    ListProfilesResponse, ProfileService, StartProfileTrackerOAuthRequest,
    StartProfileTrackerOAuthResponse, UnlinkProfileTrackerRequest, UnlinkProfileTrackerResponse,
    UpdatePlaybackPreferencesRequest, UpdatePlaybackPreferencesResponse, UpdateProfileRequest,
    UpdateProfileResponse,
};
use suyori_contracts::suyori::api::v1::{PlaybackPreferences, Profile, StreamSelectionMode};
use suyori_infra::PresenceStore;
use uuid::Uuid;

use super::conversions::{profile_to_proto, proto_domain_to_domain};
use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::runtime::presence::{BindingCheck, bindings};
use crate::state::CoreState;
use crate::store::{
    PlaybackPrefsJson, ProfileRecord, StreamSelection,
    profiles_pg::{ProfileChange, Removal},
};

mod oauth;

fn name(raw: String) -> Result<String, ConnectError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ConnectError::invalid_argument(
            "profile name must not be empty",
        ));
    }
    Ok(trimmed.to_owned())
}

fn preferences(p: PlaybackPreferences) -> Result<PlaybackPrefsJson, ConnectError> {
    let stream_selection_mode = match p.stream_selection_mode {
        None => None,
        Some(value) => match value.as_known() {
            Some(StreamSelectionMode::STREAM_SELECTION_MODE_UNSPECIFIED) => None,
            Some(StreamSelectionMode::STREAM_SELECTION_MODE_AUTO_BEST) => {
                Some(StreamSelection::AutoBest)
            }
            Some(StreamSelectionMode::STREAM_SELECTION_MODE_ALWAYS_CHOOSE) => {
                Some(StreamSelection::AlwaysChoose)
            }
            None => {
                return Err(ConnectError::invalid_argument(
                    "unknown stream selection mode",
                ));
            }
        },
    };
    Ok(PlaybackPrefsJson {
        stream_selection_mode,
        preferred_audio_languages: p.preferred_audio_languages,
        preferred_subtitle_languages: p.preferred_subtitle_languages,
        auto_skip_intro: p.auto_skip_intro,
        auto_skip_outro: p.auto_skip_outro,
        prefer_original_audio: p.prefer_original_audio,
        presence_plugin_id: p.presence_plugin_id,
    })
}

pub(super) fn profile_cap(
    state: &CoreState,
    caller: &crate::auth_ctx::CallerContext,
) -> Option<u32> {
    let roles = &state.effective_config.config.identity.rbac.roles;
    (!roles.is_empty()).then(|| {
        caller
            .roles
            .iter()
            .filter_map(|role| roles.get(role))
            .filter(|role| role.multi_profile)
            .map(|role| role.max_profiles)
            .max()
            .unwrap_or(1)
    })
}

fn not_owned() -> ConnectError {
    ConnectError::permission_denied("profile does not belong to the authenticated user")
}

/// ConnectRPC `ProfileService` handler.
pub struct ProfileServiceImpl {
    pub(crate) state: Arc<CoreState>,
}

impl ProfileServiceImpl {
    async fn public_profile(
        &self,
        saved: &ProfileRecord,
        available: &mut HashMap<Uuid, Vec<String>>,
    ) -> Profile {
        let mut profile = profile_to_proto(&self.state, saved).await;
        profile.available_presence_plugin_ids =
            available.remove(&saved.profile_id).unwrap_or_default();
        profile
    }

    async fn update(
        &self,
        user: Uuid,
        raw: &str,
        mut change: ProfileChange,
    ) -> Result<Profile, ConnectError> {
        let id = Uuid::parse_str(raw.trim())
            .map_err(|_| ConnectError::invalid_argument("profile_id must be a valid UUID"))?;
        let selection = change
            .preferences
            .as_ref()
            .and_then(|prefs| prefs.presence_plugin_id.as_deref());
        let revoked = selection == Some("");
        let mut checked = None;
        if let Some(choice) = selection.filter(|id| !id.is_empty()) {
            let current = self
                .state
                .store
                .get_owned_profile(id, user)
                .await
                .map_err(|_| ConnectError::internal("profile lookup failed"))?
                .ok_or_else(not_owned)?;
            let available = bindings(&self.state, BindingCheck::Probe).await;
            if current.presence_plugin_id.as_deref() != Some(choice)
                && !available
                    .get(&id)
                    .is_some_and(|ids| ids.iter().any(|value| value == choice))
            {
                return Err(ConnectError::invalid_argument(
                    "presence destination unavailable for this profile",
                ));
            }
            change.expected_presence = Some(current.presence_plugin_id);
            checked = Some(available);
        }
        let saved = self
            .state
            .store
            .update_profile(user, id, change)
            .await
            .map_err(|reason| {
                if reason == "stale presence selection" {
                    ConnectError::failed_precondition("presence selection changed")
                } else {
                    ConnectError::internal("profile update failed")
                }
            })?
            .ok_or_else(not_owned)?;
        let mut available = match checked {
            Some(available) => available,
            None if revoked => bindings(&self.state, BindingCheck::Revocation).await,
            None => bindings(&self.state, BindingCheck::Probe).await,
        };
        Ok(self.public_profile(&saved, &mut available).await)
    }

    pub(crate) fn new(state: Arc<CoreState>) -> Self {
        Self { state }
    }
}

impl ProfileService for ProfileServiceImpl {
    async fn update_profile<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UpdateProfileRequest>,
    ) -> ServiceResult<impl Encodable<UpdateProfileResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        if req.default_domain.is_some_and(|d| d.as_known().is_none()) {
            return Err(ConnectError::invalid_argument("unknown media domain"));
        }
        let saved = self
            .update(
                caller.user_id,
                &req.profile_id,
                ProfileChange {
                    name: req.name.map(name).transpose()?,
                    make_default: req.make_default,
                    default_domain: req.default_domain.map(proto_domain_to_domain),
                    expected_presence: None,
                    preferences: req
                        .playback_preferences
                        .into_option()
                        .map(preferences)
                        .transpose()?,
                },
            )
            .await?;
        Ok(Response::new(UpdateProfileResponse {
            profile: MessageField::some(saved),
            ..Default::default()
        }))
    }

    async fn delete_profile<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, DeleteProfileRequest>,
    ) -> ServiceResult<impl Encodable<DeleteProfileResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let profile =
            require_owned_profile(&self.state, &caller, &request.to_owned_message().profile_id)
                .await?;
        let protected = || {
            ConnectError::failed_precondition(
                "choose another default profile before deleting this one",
            )
        };
        if profile.is_default {
            return Err(protected());
        }
        let id = profile.profile_id;
        let playing = self
            .state
            .store
            .owned_playbacks(caller.user_id, id)
            .await
            .map_err(|_| ConnectError::internal("profile playback lookup failed"))?;
        for session in playing {
            super::playback::stop(&self.state, session).await?;
        }
        match self
            .state
            .store
            .delete_profile(caller.user_id, id)
            .await
            .map_err(|_| ConnectError::internal("profile deletion failed"))?
        {
            Removal::NotOwned => return Err(not_owned()),
            Removal::Protected => return Err(protected()),
            Removal::ActivePlayback => {
                return Err(ConnectError::failed_precondition(
                    "playback cleanup is still in progress",
                ));
            }
            Removal::Deleted(rooms) => {
                let _ = self.state.presence.clear(id).await;
                for (room, revision) in rooms {
                    super::watch_together::notify(&self.state, room, revision).await;
                }
            }
        }
        Ok(Response::new(DeleteProfileResponse::default()))
    }

    async fn list_profiles<'a>(
        &'a self,
        ctx: RequestContext,
        _request: ServiceRequest<'_, ListProfilesRequest>,
    ) -> ServiceResult<impl Encodable<ListProfilesResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let profiles = self
            .state
            .store
            .list_profiles_for_user(caller.user_id)
            .await
            .map_err(|e| ConnectError::internal(format!("failed listing profiles: {e}")))?;

        let mut available = bindings(&self.state, BindingCheck::Probe).await;
        let mut out = Vec::with_capacity(profiles.len());
        for p in &profiles {
            out.push(self.public_profile(p, &mut available).await);
        }
        Ok(Response::new(ListProfilesResponse {
            available_trackers: oauth::available_trackers(&self.state).await,
            profiles: out,
            ..Default::default()
        }))
    }

    async fn create_profile<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CreateProfileRequest>,
    ) -> ServiceResult<impl Encodable<CreateProfileResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let profile_name = name(request.to_owned_message().name)?;
        let cap = profile_cap(&self.state, &caller);
        let record = ProfileRecord::new(caller.user_id, profile_name, caller.roles);
        let saved = self
            .state
            .store
            .create_profile(record, cap)
            .await
            .map_err(|_| ConnectError::internal("profile creation failed"))?
            .ok_or_else(|| {
                ConnectError::permission_denied("profile limit reached for current role")
            })?;

        let mut available = bindings(&self.state, BindingCheck::Probe).await;
        Ok(Response::new(CreateProfileResponse {
            profile: MessageField::some(self.public_profile(&saved, &mut available).await),
            ..Default::default()
        }))
    }

    async fn update_playback_preferences<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UpdatePlaybackPreferencesRequest>,
    ) -> ServiceResult<impl Encodable<UpdatePlaybackPreferencesResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let req = request.to_owned_message();
        let saved = self
            .update(
                caller.user_id,
                &req.profile_id,
                ProfileChange {
                    preferences: req.preferences.into_option().map(preferences).transpose()?,
                    ..Default::default()
                },
            )
            .await?;

        Ok(Response::new(UpdatePlaybackPreferencesResponse {
            profile: MessageField::some(saved),
            ..Default::default()
        }))
    }

    async fn start_profile_tracker_o_auth<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, StartProfileTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<StartProfileTrackerOAuthResponse> + Send + use<'a>> {
        self.start_oauth(ctx, request).await
    }
    async fn complete_profile_tracker_o_auth<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, CompleteProfileTrackerOAuthRequest>,
    ) -> ServiceResult<impl Encodable<CompleteProfileTrackerOAuthResponse> + Send + use<'a>> {
        self.complete_oauth(ctx, request).await
    }
    async fn unlink_profile_tracker<'a>(
        &'a self,
        ctx: RequestContext,
        request: ServiceRequest<'_, UnlinkProfileTrackerRequest>,
    ) -> ServiceResult<impl Encodable<UnlinkProfileTrackerResponse> + Send + use<'a>> {
        self.unlink(ctx, request).await
    }
}
