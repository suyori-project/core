//! An acquisition is a pending playback row. Commit the private idempotency
//! key first, then serialize individual source calls and stops on that row.
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use suyori_contracts::suyori::api::v1::ResolvePlaybackResponse;
use suyori_contracts::suyori::plugin::v1::ReleaseCandidate;
use suyori_domain::playback::{CandidateInput, FallbackTraceRecord, IntelSignal};
use time::OffsetDateTime;
use uuid::Uuid;

use super::playback_pg::{PlaybackId, Resources, seal};
use super::{DataStore, SecretCipher};

/// One unambiguous file observation, scoped to a source and release.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct MatchedFile {
    pub name: String,
    pub size_bytes: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Acquisition {
    pub policy: [u8; 32],
    pub key: Uuid,
    pub candidate: ReleaseCandidate,
    pub indexer: String,
    #[serde(default)]
    pub renewal_payload_uri: String,
    #[serde(default)]
    pub matched_file: Option<MatchedFile>,
    pub input: CandidateInput,
    pub signals: Vec<IntelSignal>,
    pub excluded: BTreeSet<String>,
    pub reply: Option<ResolvePlaybackResponse>,
    pub poll_at_ms: i64,
}

pub(crate) struct Reservation {
    pub id: PlaybackId,
    pub handles: Resources,
    pub operation: Box<Acquisition>,
    tx: Transaction<'static, Postgres>,
}

impl DataStore {
    pub(crate) async fn reserve(
        &self,
        id: PlaybackId,
        cipher: &SecretCipher,
        scope: &[u8],
        operation: Acquisition,
        roles: &BTreeSet<String>,
    ) -> Result<(), String> {
        let pool = self.pg_pool().ok_or("acquisition requires PostgreSQL")?;
        let handles = Resources {
            acquisition: Some(Box::new(operation)),
            ..Default::default()
        };
        let (bytes, nonce) = seal(id, cipher, &handles)?;
        // A concurrent initial request will use the winner's exact key and
        // provider route. Bound the lifetime of a lost or unanswered start.
        sqlx::query(
            "INSERT INTO playback_sessions (session_id, profile_id, resources_aead, nonce,
                expires_at, acquiring, acquisition_scope)
             SELECT $1,p.profile_id,$4,$5,NOW()+INTERVAL '5 minutes',TRUE,$6
             FROM profiles p JOIN users u ON u.user_id=p.user_id
             WHERE p.profile_id=$2 AND p.user_id=$3 AND u.active
               AND u.roles @> $7::text[] AND u.roles <@ $7::text[]
             ON CONFLICT (acquisition_scope) DO NOTHING",
        )
        .bind(id.id)
        .bind(id.profile)
        .bind(id.user)
        .bind(bytes)
        .bind(nonce)
        .bind(scope)
        .bind(roles.iter().collect::<Vec<_>>())
        .execute(pool)
        .await
        .map_err(|_| "acquisition reservation failed")?;
        Ok(())
    }

    pub(crate) async fn reservation(
        &self,
        user: Uuid,
        profile: Uuid,
        cipher: &SecretCipher,
        scope: &[u8],
        poll: Option<Uuid>,
    ) -> Result<Option<Reservation>, String> {
        let pool = self.pg_pool().ok_or("acquisition requires PostgreSQL")?;
        let mut tx = pool
            .begin()
            .await
            .map_err(|_| "cannot start acquisition lookup")?;
        let row = sqlx::query_as::<_, (Uuid, Vec<u8>, Vec<u8>)>(
            "SELECT s.session_id,s.resources_aead,s.nonce FROM playback_sessions s
             JOIN profiles p ON p.profile_id=s.profile_id JOIN users u ON u.user_id=p.user_id
             WHERE p.user_id=$1 AND p.profile_id=$2 AND u.active AND s.acquisition_scope=$3
               AND ($4::uuid IS NULL OR s.session_id=$4) AND s.stopping_until IS NULL
               AND s.expires_at>clock_timestamp() FOR UPDATE OF s",
        )
        .bind(user)
        .bind(profile)
        .bind(scope)
        .bind(poll)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| "acquisition lookup failed")?;
        let Some((id, bytes, nonce)) = row else {
            return Ok(None);
        };
        let id = PlaybackId { user, profile, id };
        let bytes = cipher.decrypt(&bytes, &nonce, &id.aad())?;
        let mut handles: Resources =
            serde_json::from_slice(&bytes).map_err(|_| "invalid reservation data")?;
        let operation = handles
            .acquisition
            .take()
            .ok_or("missing reservation data")?;
        Ok(Some(Reservation {
            id,
            handles,
            operation,
            tx,
        }))
    }
}

impl Reservation {
    // Discovery and source capability calls can overlap account changes.
    pub(crate) async fn permitted(&mut self, roles: &BTreeSet<String>) -> Result<bool, String> {
        let active = sqlx::query_scalar::<_, Vec<String>>(
            "SELECT u.roles FROM playback_sessions s JOIN profiles p ON p.profile_id=s.profile_id
             JOIN users u ON u.user_id=p.user_id WHERE s.session_id=$1 AND s.profile_id=$2
               AND p.user_id=$3 AND u.active AND s.expires_at>clock_timestamp()
               AND s.stopping_until IS NULL",
        )
        .bind(self.id.id)
        .bind(self.id.profile)
        .bind(self.id.user)
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|_| "cannot check reservation owner")?;
        Ok(active.is_some_and(|current| current.into_iter().collect::<BTreeSet<_>>() == *roles))
    }

    /// Atomically transfer ownership from a pending source to the playable
    /// stream. No second pool connection while holding a reservation lock.
    pub(crate) async fn save(
        mut self,
        cipher: &SecretCipher,
        expires: OffsetDateTime,
        trace: Option<&FallbackTraceRecord>,
        roles: &BTreeSet<String>,
    ) -> Result<Option<Resources>, String> {
        let id = self.id;
        // Read the live grant again after the provider call. Hold this lock
        // only through the commit. Revocation returns the newly opened handles
        // for durable cleanup instead of publishing the result.
        let permitted = sqlx::query_scalar::<_, bool>(
            "SELECT u.active AND u.roles @> $3::text[] AND u.roles <@ $3::text[]
             FROM users u JOIN profiles p ON p.user_id=u.user_id
             WHERE u.user_id=$1 AND p.profile_id=$2 FOR SHARE OF u",
        )
        .bind(id.user)
        .bind(id.profile)
        .bind(roles.iter().collect::<Vec<_>>())
        .fetch_optional(&mut *self.tx)
        .await
        .map_err(|_| "cannot verify reservation permissions")?;
        if permitted != Some(true) {
            return self.terminate(cipher).await.map(Some);
        }
        let acquiring = self.handles.context.is_none();
        self.handles.acquisition = Some(self.operation);
        let (bytes, nonce) = seal(id, cipher, &self.handles)?;
        sqlx::query(
            "UPDATE playback_sessions s SET resources_aead=$4,nonce=$5,expires_at=$6,acquiring=$7
             FROM profiles p JOIN users u ON u.user_id=p.user_id
             WHERE s.session_id=$1 AND s.profile_id=$2 AND p.user_id=$3 AND u.active
               AND p.profile_id=s.profile_id AND s.stopping_until IS NULL AND s.acquiring
               AND s.expires_at>clock_timestamp() AND $6>clock_timestamp() RETURNING s.session_id",
        )
        .bind(id.id)
        .bind(id.profile)
        .bind(id.user)
        .bind(bytes)
        .bind(nonce)
        .bind(expires)
        .bind(acquiring)
        .fetch_one(&mut *self.tx)
        .await
        .map_err(|_| "reservation changed")?;
        if let (Some(trace), Some(context)) = (trace, &self.handles.context) {
            super::runtime_pg::insert_trace(
                &mut self.tx,
                Some(id.profile),
                Some(context.media),
                trace,
            )
            .await?;
        }
        self.tx
            .commit()
            .await
            .map_err(|_| "cannot commit acquisition")?;
        Ok(None)
    }

    /// Transfer the row to normal, retryable teardown before releasing any
    /// upstream handles. A concurrent poll can never resurrect a failed slot.
    pub(crate) async fn terminate(mut self, cipher: &SecretCipher) -> Result<Resources, String> {
        let (bytes, nonce) = seal(self.id, cipher, &self.handles)?;
        sqlx::query(
            "UPDATE playback_sessions s SET resources_aead=$4,nonce=$5,
                expires_at=NOW(),stopping_until=NOW()+INTERVAL '5 minutes'
             FROM profiles p WHERE s.session_id=$1 AND s.profile_id=$2 AND p.user_id=$3
               AND p.profile_id=s.profile_id AND s.acquiring RETURNING s.session_id",
        )
        .bind(self.id.id)
        .bind(self.id.profile)
        .bind(self.id.user)
        .bind(bytes)
        .bind(nonce)
        .fetch_one(&mut *self.tx)
        .await
        .map_err(|_| "reservation disappeared")?;
        self.tx
            .commit()
            .await
            .map_err(|_| "cannot terminate reservation")?;
        Ok(self.handles)
    }
}
