use super::*;

pub(super) struct MockAuthPlugin;

impl PluginService for MockAuthPlugin {
    async fn get_manifest<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetManifestRequest>,
    ) -> ServiceResult<impl Encodable<GetManifestResponse> + Send + use<'a>> {
        Ok(Response::new(GetManifestResponse {
            manifest: MessageField::some(PluginManifest {
                id: "mock_identity".into(),
                name: "Mock Identity".into(),
                version: "0.1.0".into(),
                contract_version: "v1".into(),
                license_spdx: "AGPL-3.0-or-later".into(),
                categories: vec![EnumValue::from(PluginCategory::PLUGIN_CATEGORY_IDENTITY)],
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn health_check<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, HealthCheckRequest>,
    ) -> ServiceResult<impl Encodable<HealthCheckResponse> + Send + use<'a>> {
        Ok(Response::new(HealthCheckResponse {
            state: EnumValue::from(HealthState::HEALTH_STATE_HEALTHY),
            message: "ok".into(),
            checked_at: MessageField::some(Timestamp {
                seconds: OffsetDateTime::now_utc().unix_timestamp(),
                nanos: 0,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn validate_config<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ValidateConfigRequest>,
    ) -> ServiceResult<impl Encodable<ValidateConfigResponse> + Send + use<'a>> {
        Ok(Response::new(ValidateConfigResponse {
            valid: true,
            ..Default::default()
        }))
    }

    async fn get_rate_limit_status<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetRateLimitStatusRequest>,
    ) -> ServiceResult<impl Encodable<GetRateLimitStatusResponse> + Send + use<'a>> {
        Ok(Response::new(GetRateLimitStatusResponse::default()))
    }
}

impl IdentityPluginService for MockAuthPlugin {
    async fn get_identity_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, GetIdentityCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetIdentityCapabilitiesResponse> + Send + use<'a>> {
        Ok(Response::new(GetIdentityCapabilitiesResponse {
            capabilities: MessageField::some(IdentityCapabilities {
                supports_oidc_pkce: true,
                supports_group_claims: true,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn start_authorization<'a>(
        &'a self,
        _ctx: RequestContext,
        req: ServiceRequest<'_, StartAuthorizationRequest>,
    ) -> ServiceResult<impl Encodable<StartAuthorizationResponse> + Send + use<'a>> {
        let r = req.to_owned_message();
        Ok(Response::new(StartAuthorizationResponse {
            authorization_url: format!(
                "https://idp.example.invalid/authorize?state={}&nonce={}",
                r.state, r.nonce
            ),
            ..Default::default()
        }))
    }

    async fn complete_authorization<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, CompleteAuthorizationRequest>,
    ) -> ServiceResult<impl Encodable<CompleteAuthorizationResponse> + Send + use<'a>> {
        Ok(Response::new(CompleteAuthorizationResponse {
            principal: MessageField::some(IdentityPrincipal {
                external_subject: "sub-owner".into(),
                username: "owner".into(),
                display_name: "Owner".into(),
                email: "owner@example.invalid".into(),
                active: true,
                groups: vec!["owners".into()],
                ..Default::default()
            }),
            access_token: "idp-access-owner".into(),
            refresh_token: "idp-refresh-owner".into(),
            ..Default::default()
        }))
    }

    async fn start_device_flow<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, StartDeviceFlowRequest>,
    ) -> ServiceResult<impl Encodable<StartDeviceFlowResponse> + Send + use<'a>> {
        Err::<Response<StartDeviceFlowResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn poll_device_flow<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, PollDeviceFlowRequest>,
    ) -> ServiceResult<impl Encodable<PollDeviceFlowResponse> + Send + use<'a>> {
        Err::<Response<PollDeviceFlowResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn validate_credential<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, ValidateCredentialRequest>,
    ) -> ServiceResult<impl Encodable<ValidateCredentialResponse> + Send + use<'a>> {
        Err::<Response<ValidateCredentialResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn refresh_token<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, RefreshTokenRequest>,
    ) -> ServiceResult<impl Encodable<RefreshTokenResponse> + Send + use<'a>> {
        Err::<Response<RefreshTokenResponse>, _>(ConnectError::unimplemented("unused"))
    }

    async fn handle_scim<'a>(
        &'a self,
        _ctx: RequestContext,
        _req: ServiceRequest<'_, HandleScimRequest>,
    ) -> ServiceResult<impl Encodable<HandleScimResponse> + Send + use<'a>> {
        Err::<Response<HandleScimResponse>, _>(ConnectError::unimplemented("unused"))
    }
}
