use super::*;

#[test]
fn three_way_sync_preserves_paused_status_on_partial_capability_tracker() {
    let now = OffsetDateTime::now_utc();
    // Tracker only supports watching/completed/plan_to_watch/dropped (no `paused`).
    let caps = TrackerCapabilities {
        supported_domains: BTreeSet::from([MediaDomain::Anime]),
        supported_statuses: BTreeSet::from([
            WatchStatus::Watching,
            WatchStatus::Completed,
            WatchStatus::PlanToWatch,
            WatchStatus::Dropped,
        ]),
        supports_pull: true,
        supports_push: true,
        supports_rewatch_count: false,
        supports_notes: false,
        supports_custom_lists: false,
        supports_private_flag: false,
        score_max: 10,
        score_step: 1.0,
    };
    let policy = SyncReconcilePolicy {
        role: SyncRole::Bidirectional,
        conflict_policy: ConflictPolicy::NonRegressiveMerge,
        unsupported_status_strategy: UnsupportedStatusStrategy::SkipStatusPush,
        status_fallback_map: BTreeMap::new(),
    };

    let base = LibraryEntryState {
        status: WatchStatus::Watching,
        progress_count: 4,
        rewatch_count: 0,
        score_normalized: Some(80),
        started_at: None,
        completed_at: None,
        notes: String::new(),
        is_private: false,
        custom_lists: vec![],
        updated_at: now - Duration::hours(2),
    };
    let mut local = base.clone();
    local.status = WatchStatus::Paused;
    local.progress_count = 6;

    // Remote still reports `watching` at ep 5 (echoing degraded status)
    let mut remote = base.clone();
    remote.status = WatchStatus::Watching;
    remote.progress_count = 5;

    let outcome = reconcile_entry(
        Some(&local),
        Some(&remote),
        Some(&base),
        &caps,
        &policy,
        now,
    )
    .expect("reconcile outcome");

    // Local Paused is NEVER overwritten by remote Watching; higher progress (6) wins.
    assert_eq!(outcome.merged_local.status, WatchStatus::Paused);
    assert_eq!(outcome.merged_local.progress_count, 6);
    assert!(outcome.conflicts.is_empty());

    // Push updates episode progress to 6 while omitting unsupported `Paused` status.
    let push = outcome.remote_push.expect("should push progress delta");
    assert_eq!(push.status, None);
    assert_eq!(push.progress_count, 6);

    // Lossless score scaling check.
    assert_eq!(scale_score_to_normalized(7.5, 10), Some(75));
    assert_eq!(scale_score_from_normalized(85, 10, 0.5), Some(8.5));
}

#[test]
fn three_way_sync_handles_remote_and_local_deletions_without_resurrection() {
    let now = OffsetDateTime::now_utc();
    let caps = TrackerCapabilities {
        supported_domains: BTreeSet::from([MediaDomain::Anime]),
        supported_statuses: BTreeSet::from([
            WatchStatus::Watching,
            WatchStatus::Paused,
            WatchStatus::Completed,
            WatchStatus::PlanToWatch,
            WatchStatus::Dropped,
        ]),
        supports_pull: true,
        supports_push: true,
        supports_rewatch_count: true,
        supports_notes: true,
        supports_custom_lists: true,
        supports_private_flag: true,
        score_max: 100,
        score_step: 1.0,
    };
    let policy = SyncReconcilePolicy {
        role: SyncRole::Bidirectional,
        conflict_policy: ConflictPolicy::NonRegressiveMerge,
        unsupported_status_strategy: UnsupportedStatusStrategy::SkipStatusPush,
        status_fallback_map: BTreeMap::new(),
    };
    let base = LibraryEntryState {
        status: WatchStatus::Watching,
        progress_count: 5,
        rewatch_count: 0,
        score_normalized: Some(80),
        started_at: None,
        completed_at: None,
        notes: "good".into(),
        is_private: false,
        custom_lists: vec![],
        updated_at: now - Duration::hours(1),
    };

    // 1. Deleted remotely while local is unchanged since base -> delete locally (no resurrection!).
    let remote_deleted = reconcile_entry(Some(&base), None, Some(&base), &caps, &policy, now)
        .expect("reconcile remote delete");
    assert!(remote_deleted.should_delete_local);
    assert!(!remote_deleted.should_delete_remote);
    assert!(remote_deleted.remote_push.is_none());

    // 2. Deleted locally while remote is unchanged since base -> delete remotely.
    let local_deleted = reconcile_entry(None, Some(&base), Some(&base), &caps, &policy, now)
        .expect("reconcile local delete");
    assert!(local_deleted.should_delete_remote);
    assert!(!local_deleted.should_delete_local);

    // 3. Deleted remotely while local advanced progress -> preserve local & emit explicit conflict.
    let mut local_advanced = base.clone();
    local_advanced.progress_count = 8;
    let concurrent = reconcile_entry(
        Some(&local_advanced),
        None,
        Some(&base),
        &caps,
        &policy,
        now,
    )
    .expect("reconcile concurrent edit vs remote delete");
    assert!(!concurrent.should_delete_local);
    assert!(concurrent.remote_push.is_none());
    assert_eq!(concurrent.merged_local.progress_count, 8);
    assert_eq!(concurrent.conflicts.len(), 1);
    assert_eq!(concurrent.conflicts[0].field_name, "entry");
    assert_eq!(concurrent.conflicts[0].remote_value, "deleted");

    // 4. With PreferLocal policy, concurrent edit vs remote delete pushes local back cleanly.
    let prefer_local_policy = SyncReconcilePolicy {
        conflict_policy: ConflictPolicy::PreferLocal,
        ..policy
    };
    let prefer_local = reconcile_entry(
        Some(&local_advanced),
        None,
        Some(&base),
        &caps,
        &prefer_local_policy,
        now,
    )
    .expect("reconcile prefer-local");
    assert!(!prefer_local.should_delete_local);
    assert!(prefer_local.remote_push.is_some());
    assert!(prefer_local.conflicts.is_empty());
}
