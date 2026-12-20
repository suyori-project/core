use super::*;

#[test]
fn watch_together_state_machine_projects_clock_and_enforces_revision() {
    let t0 = OffsetDateTime::now_utc();
    let host = Uuid::now_v7();
    let guest = Uuid::now_v7();
    let media = Uuid::now_v7();

    let mut room = WatchTogetherRoomState::create(host, media, None, t0);
    room.join(guest, t0);
    assert_eq!(room.revision, 2);

    // Non-host cannot mutate playback state
    let err = room.apply_sync(guest, true, 10.0, 1.0, 2, t0);
    assert!(matches!(err, Err(DomainError::Forbidden(_))));

    // Stale revision rejected
    let err = room.apply_sync(host, true, 10.0, 1.0, 1, t0);
    assert!(matches!(err, Err(DomainError::RevisionMismatch { .. })));

    // Valid play transition
    room.apply_sync(host, true, 30.0, 1.0, 2, t0)
        .expect("host sync succeeds");
    let projected = room.projected_position(t0 + Duration::seconds(15));
    assert!((projected - 45.0).abs() < 0.01);
    assert!(needs_seek_correction(
        40.0,
        projected,
        DEFAULT_DRIFT_TOLERANCE_SECONDS
    ));
    assert!(!needs_seek_correction(
        44.7,
        projected,
        DEFAULT_DRIFT_TOLERANCE_SECONDS
    ));

    let third = Uuid::now_v7();
    room.join(third, t0 + Duration::seconds(15));
    assert_eq!(room.position_seconds, 45.0);
    let revision = room.revision;
    room.join(third, t0 + Duration::seconds(16));
    room.leave(Uuid::now_v7(), t0 + Duration::seconds(16));
    assert_eq!(room.revision, revision);
    room.leave(third, t0 + Duration::seconds(20));
    assert_eq!(room.position_seconds, 50.0);

    // Host departure cleanly promotes guest
    assert_eq!(
        room.leave(host, t0 + Duration::seconds(21)),
        LeaveOutcome::RemainsOpen
    );
    assert_eq!(room.position_seconds, 51.0);
    assert_eq!(room.host_profile_id, guest);
    assert_eq!(room.leave(guest, t0), LeaveOutcome::ClosedEmpty);
}
