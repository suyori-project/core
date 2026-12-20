//! Compute the complete import plan before writing. A dry run follows the
//! same path, including recipient limits, ownership and alias resolution.
use super::catalog::{self, Additions};
use super::records::{Data, Profile};
use super::{Error, bad, conflict, db, denied, snapshot};
use sqlx::PgConnection;
use std::collections::BTreeMap;
use suyori_contracts::suyori::api::v1::{
    ImportMergePolicy as Policy, ImportUserDataResponse as Counts,
};
use suyori_domain::export::ExportScope;
use uuid::Uuid;

pub(super) struct Request {
    pub user: Uuid,
    pub session: Uuid,
    pub roles: Vec<String>,
    pub target: Option<Uuid>,
    pub cap: Option<u32>,
    pub scope: ExportScope,
    pub policy: Policy,
}

pub(super) struct Plan {
    pub user: Uuid,
    pub counts: Counts,
    pub writes: Data,
    pub catalog: Additions,
    pub unset_default: Option<Uuid>,
}

fn changes<T: PartialEq, K: Ord>(
    incoming: Vec<T>,
    prior: Vec<T>,
    key: impl Fn(&T) -> K,
    policy: Policy,
    counts: &mut Counts,
) -> Result<Vec<T>, Error> {
    let existing: BTreeMap<_, _> = prior.into_iter().map(|r| (key(&r), r)).collect();
    let mut writes = Vec::new();
    for record in incoming {
        match existing.get(&key(&record)) {
            None => counts.inserted_records += 1,
            Some(value) if value == &record || policy == Policy::KeepExisting => {
                counts.skipped_records += 1;
                continue;
            }
            Some(_) if policy == Policy::PreferArchive => counts.updated_records += 1,
            Some(_) => return Err(conflict()),
        }
        writes.push(record);
    }
    Ok(writes)
}

fn target_profile(data: &mut Data, id: Uuid) {
    for p in &mut data.profiles {
        p.profile_id = id;
    }
    for p in &mut data.preferences {
        p.profile_id = id;
    }
    for p in &mut data.entries {
        p.profile_id = id;
    }
    for p in &mut data.lists {
        p.profile_id = id;
    }
    for p in &mut data.watched {
        p.profile_id = id;
    }
    for p in &mut data.progress {
        p.profile_id = id;
    }
}

/// A profile import respects the receiving account's default. Only a user
/// restore with an explicit replacement policy can switch existing defaults.
fn defaults(
    request: &Request,
    profiles: &mut [Profile],
    prior: Option<Uuid>,
) -> Result<Option<Uuid>, Error> {
    let Some(first) = profiles.first() else {
        return Ok(None);
    };
    let archived = profiles
        .iter()
        .find(|p| p.is_default)
        .map_or(first.profile_id, |p| p.profile_id);
    let selected = match (request.scope, request.policy, prior) {
        (_, _, None) => archived,
        (ExportScope::User, Policy::PreferArchive, _) => archived,
        (ExportScope::User, Policy::FailOnConflict, Some(id)) if id != archived => {
            return Err(conflict());
        }
        (_, _, Some(id)) => id,
    };
    for profile in profiles {
        profile.is_default = profile.profile_id == selected;
    }
    Ok(prior.filter(|id| *id != selected))
}

pub(super) async fn prepare(
    conn: &mut PgConnection,
    request: Request,
    mut data: Data,
) -> Result<Plan, Error> {
    let user = request.user;
    // Profile CRUD uses the same owner lock. The profile locks also serialize
    // imports with concurrent history edits made through another replica.
    if !sqlx::query_scalar::<_, bool>(
        "SELECT u.active AND u.roles @> $3::text[] FROM users u
         JOIN user_sessions s ON s.user_id=u.user_id AND s.session_id=$2
         WHERE u.user_id=$1 AND s.revoked_at IS NULL AND s.expires_at>clock_timestamp()
         FOR UPDATE OF u FOR SHARE OF s",
    )
    .bind(user)
    .bind(request.session)
    .bind(&request.roles)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?
    .unwrap_or(false)
    {
        return Err(denied());
    }
    let owned = sqlx::query_as::<_, (Uuid, bool)>(
        "SELECT profile_id,is_default FROM profiles
        WHERE user_id=$1 ORDER BY profile_id FOR UPDATE",
    )
    .bind(user)
    .fetch_all(&mut *conn)
    .await
    .map_err(db)?;
    if let Some(id) = request.target {
        if request.scope != ExportScope::Profile {
            return Err(bad());
        }
        if !owned.iter().any(|p| p.0 == id) {
            return Err(denied());
        }
        target_profile(&mut data, id);
    }
    let ids = data
        .profiles
        .iter()
        .map(|p| p.profile_id)
        .collect::<Vec<_>>();
    // Detect a destination UUID collision without loading another user's data.
    if sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profiles
       WHERE profile_id=ANY($1) AND user_id<>$2)",
    )
    .bind(&ids)
    .bind(user)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?
    {
        return Err(denied());
    }
    let snapshot = snapshot::capture(conn, user, Some(&ids)).await?;
    let prior = Data::read(&snapshot.rows)?;
    let added = ids.len().saturating_sub(prior.profiles.len());
    if added > 0
        && request
            .cap
            .is_some_and(|cap| owned.len() + added > cap as usize)
    {
        return Err(Error::permission_denied("profile limit reached"));
    }
    let current = owned.iter().find(|p| p.1).map(|p| p.0);
    let unset_default = defaults(&request, &mut data.profiles, current)?;
    let catalog = catalog::reconcile(conn, &mut data).await?;
    let policy = request.policy;
    let mut counts = Counts {
        inserted_records: catalog.media.len() as u64,
        skipped_records: catalog.known,
        ..Default::default()
    };
    let writes = Data {
        profiles: changes(
            data.profiles,
            prior.profiles,
            |p| p.profile_id,
            policy,
            &mut counts,
        )?,
        preferences: changes(
            data.preferences,
            prior.preferences,
            |p| p.profile_id,
            policy,
            &mut counts,
        )?,
        entries: changes(
            data.entries,
            prior.entries,
            |p| (p.profile_id, p.canonical_media_id),
            policy,
            &mut counts,
        )?,
        lists: changes(
            data.lists,
            prior.lists,
            |p| (p.profile_id, p.canonical_media_id),
            policy,
            &mut counts,
        )?,
        watched: changes(
            data.watched,
            prior.watched,
            |p| (p.profile_id, p.canonical_episode_id),
            policy,
            &mut counts,
        )?,
        progress: changes(
            data.progress,
            prior.progress,
            |p| (p.profile_id, p.canonical_media_id, p.canonical_episode_id),
            policy,
            &mut counts,
        )?,
        ..Default::default()
    };
    Ok(Plan {
        user,
        counts,
        writes,
        catalog,
        unset_default,
    })
}
