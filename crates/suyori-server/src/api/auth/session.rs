//! Provision accounts, establish their first profile and rotate active sessions.

use super::*;
use crate::store::{Credential, SessionGrants};

fn bearer_lifetime(session_secs: u64) -> Duration {
    Duration::seconds((session_secs / 2).min(15 * 60) as i64)
}

impl AuthServiceImpl {
    // Cookie and refresh credentials live for the configured session interval.
    // Keep the cookie independent so copying a bearer to a Cookie header
    // cannot extend the native token lifetime.
    fn issue_credentials(&self) -> (SessionGrants, SessionTokens, String) {
        let config = &self.state.effective_config.config;
        let ttl = config.identity.session_ttl_seconds.clamp(300, 2_592_000);
        let now = OffsetDateTime::now_utc();
        let bearer_expires_at = now + bearer_lifetime(ttl);
        let cookie_secret = generate_random_token(32);
        let access_token = generate_random_token(32);
        let refresh_token = generate_random_token(32);
        let grants = SessionGrants {
            cookie_hash: hash_token(&cookie_secret),
            bearer_hash: hash_token(&access_token),
            refresh_hash: hash_token(&refresh_token),
            bearer_expires_at,
            expires_at: now + Duration::seconds(ttl as i64),
        };
        let cookie = build_session_set_cookie(&cookie_secret, ttl, config.server.cookie_secure);
        let tokens = SessionTokens {
            access_token,
            refresh_token,
            expires_at: MessageField::some(chrono_to_proto_ts(bearer_expires_at)),
            ..Default::default()
        };
        (grants, tokens, cookie)
    }

    pub(super) async fn provision_and_issue_session(
        &self,
        plugin_id: &str,
        principal: &IdentityPrincipal,
        idp_refresh_token: Option<&str>,
    ) -> Result<(SessionTokens, UserRecord, String), ConnectError> {
        if principal.external_subject.trim().is_empty() {
            return Err(ConnectError::unauthenticated(
                "identity plugin returned principal without external_subject",
            ));
        }
        if !principal.active {
            return Err(ConnectError::permission_denied(
                "authenticated principal is marked inactive",
            ));
        }

        let roles = self.state.resolve_roles_from_groups(&principal.groups);
        let username = if principal.username.trim().is_empty() {
            principal.external_subject.clone()
        } else {
            principal.username.clone()
        };
        let display_name = if principal.display_name.trim().is_empty() {
            username.clone()
        } else {
            principal.display_name.clone()
        };

        let user = match self
            .state
            .effective_config
            .config
            .identity
            .provisioning_mode
        {
            ProvisioningMode::Jit => self
                .state
                .store
                .upsert_user(
                    plugin_id,
                    &principal.external_subject,
                    &username,
                    &display_name,
                    &principal.email,
                    true,
                    &roles,
                )
                .await
                .map_err(|e| ConnectError::internal(format!("failed provisioning user: {e}")))?,
            ProvisioningMode::ScimOnly => {
                let existing = self
                    .state
                    .store
                    .get_user_by_subject(plugin_id, &principal.external_subject)
                    .await
                    .map_err(|e| ConnectError::internal(format!("user lookup failed: {e}")))?
                    .ok_or_else(|| {
                        ConnectError::permission_denied(
                            "account must be provisioned via SCIM before sign-in",
                        )
                    })?;
                if !existing.active {
                    return Err(ConnectError::permission_denied(
                        "user account is deactivated",
                    ));
                }
                existing
            }
        };

        // The account lock serializes concurrent first logins on separate replicas.
        let profile =
            ProfileRecord::new(user.user_id, user.display_name.clone(), user.roles.clone());
        self.state
            .store
            .create_profile(profile, Some(1))
            .await
            .map_err(|_| ConnectError::internal("failed creating default profile"))?;

        let (grants, tokens, cookie) = self.issue_credentials();
        let session_id = Uuid::now_v7();

        let (idp_refresh_token_aead, idp_refresh_nonce) =
            match idp_refresh_token.map(str::trim).filter(|s| !s.is_empty()) {
                Some(tok) => {
                    let aad = format!("session:{session_id}:idp_refresh");
                    let (ct, nonce) = self
                        .state
                        .secrets
                        .cipher
                        .encrypt(tok.as_bytes(), aad.as_bytes())
                        .map_err(ConnectError::internal)?;
                    (Some(ct), Some(nonce))
                }
                None => (None, None),
            };

        self.state
            .store
            .create_session(SessionRecord {
                session_id,
                user_id: user.user_id,
                identity_plugin_id: plugin_id.to_owned(),
                grants,
                roles: user.roles.clone(),
                idp_refresh_token_aead,
                idp_refresh_nonce,
                #[cfg(test)]
                revoked_at: None,
            })
            .await
            .map_err(|e| ConnectError::internal(format!("failed creating session: {e}")))?;

        Ok((tokens, user, cookie))
    }

    pub(super) async fn rotate<'a>(
        &'a self,
        request: ServiceRequest<'_, RefreshSessionRequest>,
    ) -> ServiceResult<impl Encodable<RefreshSessionResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let refresh = req.refresh_token.trim();
        if refresh.is_empty() {
            return Err(ConnectError::invalid_argument(
                "refresh_token must not be empty",
            ));
        }

        let refresh_hash = hash_token(refresh);
        let session = self
            .state
            .store
            .active_session(Credential::Refresh, &refresh_hash)
            .await
            .map_err(|e| ConnectError::internal(format!("session refresh lookup failed: {e}")))?
            .ok_or_else(|| ConnectError::unauthenticated("invalid or revoked refresh token"))?;

        let user = self
            .state
            .store
            .get_user(session.user_id)
            .await
            .map_err(|e| ConnectError::internal(format!("user lookup failed: {e}")))?
            .ok_or_else(|| ConnectError::unauthenticated("session user not found"))?;
        if !user.active {
            return Err(ConnectError::permission_denied("user account is inactive"));
        }

        let (grants, tokens, cookie) = self.issue_credentials();
        let rotated = self
            .state
            .store
            .rotate_session_tokens(session.session_id, &refresh_hash, grants)
            .await
            .map_err(|_| ConnectError::internal("session rotation failed"))?;
        if !rotated {
            return Err(ConnectError::unauthenticated(
                "invalid or revoked refresh token",
            ));
        }
        let resp = Response::new(RefreshSessionResponse {
            tokens: MessageField::some(tokens),
            user: MessageField::some(user_to_proto(
                &self.state,
                user.user_id,
                &user.username,
                &user.display_name,
                &user.roles,
            )),
            ..Default::default()
        });
        resp.try_with_header(http::header::SET_COOKIE, cookie)
            .map_err(|e| ConnectError::internal(format!("failed setting cookie: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn access_deadline_leaves_a_refresh_window() {
        assert_eq!(bearer_lifetime(300), Duration::seconds(150));
        assert_eq!(bearer_lifetime(600), Duration::minutes(5));
        assert_eq!(bearer_lifetime(604_800), Duration::minutes(15));
    }
}
