//! The v1 portable archive API. Authentication always identifies the
//! receiving user. No user, session or tracker identity comes from the file.
mod apply;
mod catalog;
mod merge;
mod records;
mod snapshot;
mod stream;

use crate::auth_ctx::{require_caller, require_owned_profile};
use crate::state::CoreState;
use std::{sync::Arc, time::Duration};
use suyori_contracts::connectrpc::{
    ConnectError as Error, Encodable, InboundStream, RequestContext, Response, ServiceRequest,
    ServiceResult, ServiceStream,
};
use suyori_contracts::suyori::api::v1::{
    DataPortabilityService, ExportUserDataRequest, ExportUserDataResponse, ImportMergePolicy,
    ImportUserDataRequest, ImportUserDataResponse, import_user_data_request::Payload,
};
use suyori_domain::export::{self, ExportScope};
use tokio::sync::Semaphore;
use tokio_stream::StreamExt;

fn bad() -> Error {
    Error::invalid_argument("invalid portable archive or import stream")
}
fn limit() -> Error {
    Error::resource_exhausted("portable data limit exceeded")
}
fn denied() -> Error {
    Error::permission_denied("profile unavailable to this account")
}
fn conflict() -> Error {
    Error::already_exists("portable data conflicts with local records")
}
fn db(error: sqlx::Error) -> Error {
    if error
        .as_database_error()
        .is_some_and(|e| e.is_unique_violation())
    {
        return conflict();
    }
    Error::internal("portable data transaction failed")
}

pub(super) struct Service {
    state: Arc<CoreState>,
    permits: Arc<Semaphore>,
}

impl Service {
    pub(super) fn new(state: Arc<CoreState>) -> Self {
        Self {
            state,
            permits: Arc::new(Semaphore::new(2)),
        }
    }
    fn pool(&self) -> Result<&sqlx::PgPool, Error> {
        self.state
            .store
            .pg_pool()
            .ok_or_else(|| Error::unavailable("portable data requires PostgreSQL"))
    }
}

impl DataPortabilityService for Service {
    async fn export_user_data(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, ExportUserDataRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<ExportUserDataResponse> + Send + use<>>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| limit())?;
        let mut tx = self.pool()?.begin().await.map_err(db)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        sqlx::query("SET LOCAL statement_timeout='30s'")
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        let (scope, ids) = match request.to_owned_message().profile_id {
            Some(raw) => {
                let id = uuid::Uuid::parse_str(&raw).map_err(|_| bad())?;
                let owned = sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(SELECT 1 FROM profiles
                    WHERE profile_id=$1 AND user_id=$2)",
                )
                .bind(id)
                .bind(caller.user_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
                if !owned {
                    return Err(denied());
                }
                (ExportScope::Profile, Some([id]))
            }
            None => (ExportScope::User, None),
        };
        let snapshot = snapshot::capture(
            &mut tx,
            caller.user_id,
            ids.as_ref().map(|ids| ids.as_slice()),
        )
        .await?;
        tx.commit().await.map_err(db)?;
        Ok(Response::new(stream::output(snapshot, scope, permit)))
    }

    async fn import_user_data<'a>(
        &'a self,
        ctx: RequestContext,
        mut requests: InboundStream<ImportUserDataRequest>,
    ) -> ServiceResult<impl Encodable<ImportUserDataResponse> + Send + use<'a>> {
        let caller = require_caller(&self.state, &ctx).await?;
        let _permit = self.permits.try_acquire().map_err(|_| limit())?;
        let first = tokio::time::timeout(Duration::from_secs(15), requests.next())
            .await
            .map_err(|_| Error::deadline_exceeded("missing import options"))?
            .ok_or_else(bad)??;
        let Some(Payload::Options(options)) = first.to_owned_message().payload else {
            return Err(bad());
        };
        let policy = options
            .merge_policy
            .as_known()
            .filter(|v| *v != ImportMergePolicy::Unspecified)
            .ok_or_else(bad)?;
        let target = match options.profile_id.as_deref() {
            Some(id) => Some(
                require_owned_profile(&self.state, &caller, id)
                    .await?
                    .profile_id,
            ),
            None => None,
        };
        let bytes = tokio::time::timeout(Duration::from_secs(120), stream::input(requests))
            .await
            .map_err(|_| Error::deadline_exceeded("import timed out"))??;
        let (manifest, data) = tokio::task::spawn_blocking(move || {
            let (manifest, rows) = export::unpack(&bytes).map_err(|_| bad())?;
            let data = records::Data::read(&rows)?;
            data.validate(manifest.scope)?;
            Ok::<_, Error>((manifest, data))
        })
        .await
        .map_err(|_| Error::internal("cannot decode portable data"))??;

        // A long upload must not keep revoked credentials or roles alive.
        let current = require_caller(&self.state, &ctx).await?;
        if current.user_id != caller.user_id || current.session_id != caller.session_id {
            return Err(denied());
        }
        let request = merge::Request {
            user: current.user_id,
            session: current.session_id,
            roles: current.roles.iter().cloned().collect(),
            target,
            policy,
            scope: manifest.scope,
            cap: super::profiles::profile_cap(&self.state, &current),
        };
        let mut tx = self.pool()?.begin().await.map_err(db)?;
        sqlx::query("SET LOCAL statement_timeout='30s'")
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        let plan = merge::prepare(&mut tx, request, data).await?;
        if options.dry_run {
            tx.rollback().await.map_err(db)?;
        } else {
            plan.apply(&mut tx).await?;
            tx.commit().await.map_err(db)?;
        }
        Ok(Response::new(ImportUserDataResponse {
            archive_id: manifest.archive_id,
            dry_run: options.dry_run,
            ..plan.counts
        }))
    }
}
