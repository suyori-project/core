use super::*;

#[test]
fn export_archive_round_trips_and_rejects_tampering() {
    let input = ExportBundleInput {
        server_version: "0.1.0".into(),
        scope: ExportScope::Profile,
        exported_at: OffsetDateTime::now_utc(),
        profiles: vec![json!({"profile_id": Uuid::now_v7(), "name": "Owner"})],
        canonical_media_refs: vec![json!({"canonical_id": Uuid::now_v7(), "domain": "anime"})],
        library_entries: vec![json!({"status": "paused", "progress_count": 6})],
        watched_episodes: vec![],
        playback_progress: vec![],
        custom_lists: vec![json!({"name": "Favorites"})],
        playback_preferences: vec![json!({"prefer_original_audio": true})],
    };

    let archive = write_export_archive(&input).expect("archive creation succeeds");
    assert_eq!(archive, write_export_archive(&input).unwrap());
    let verified = read_and_verify_export_archive(&archive).expect("verification succeeds");
    assert!(!verified.manifest.includes_secrets);
    assert_eq!(verified.records_by_type["library_entries"].len(), 1);
    assert_eq!(
        verified.records_by_type["library_entries"][0]["status"],
        "paused"
    );

    // Corrupting archive bytes fails verification cleanly
    let mut corrupted = archive.clone();
    let mid = corrupted.len() / 2;
    corrupted[mid] ^= 0xff;
    assert!(read_and_verify_export_archive(&corrupted).is_err());
}
