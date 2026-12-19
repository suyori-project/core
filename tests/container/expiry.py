"""Expiration and rollback checks using authenticated real playback sessions."""

import uuid

from stack import rpc, wait_for


def session(stack, profile, access):
    request = {
        "profileId": profile,
        "canonicalMediaId": stack.media,
        "canonicalEpisodeId": stack.episodes[1],
        "client": {
            "platform": "web",
            "playerEngine": "html5",
            "directContainers": ["mp4"],
            "videoCodecs": ["h264"],
            "audioCodecs": ["aac"],
            "maxHeight": 1080,
            "hdrProfiles": ["HDR_PROFILE_SDR"],
            "subtitleFormats": ["webvtt"],
        },
    }
    resolved = rpc(stack.a, "PlaybackService/ResolvePlayback", request, access)
    return resolved["primaryStream"]["sessionId"]


def active(stack):
    result = rpc(
        stack.worker, "PlaybackTransformPluginService/GetTransformCapabilities", {}, namespace="plugin"
    )
    return result["capabilities"].get("activeSessions", 0)


def expiry(stack):
    user, profile, access = stack.actors[0]
    session_id = session(stack, profile, access)
    assert active(stack) == 1
    stack.sql(f"""
    BEGIN;
    UPDATE playback_sessions SET expires_at=NOW()-INTERVAL '1 minute' WHERE session_id='{session_id}';
    INSERT INTO user_sessions(session_id,user_id,identity_plugin_id,access_token_hash,expires_at,revoked_at)
        VALUES ('{uuid.uuid4()}','{user}','identity_oidc','expired',now()-interval '1 hour',NULL),
               ('{uuid.uuid4()}','{user}','identity_oidc','revoked',now()+interval '1 hour',now());
    INSERT INTO oidc_auth_states(state,plugin_id,nonce,redirect_uri,expires_at)
        VALUES ('old','identity_oidc','unused','unused',NOW()-interval '1 minute'),
               ('fresh','identity_oidc','unused','unused',NOW()+interval '1 hour');
    INSERT INTO tracker_oauth_states(state,profile_id,user_id,plugin_id,redirect_uri,expires_at)
        VALUES ('old','{profile}','{user}','library_anilist','unused',NOW()-interval '1 minute'),
               ('fresh','{profile}','{user}','library_anilist','unused',NOW()+interval '1 hour');
    INSERT INTO infra_presence(profile_id,payload_json,expires_at)
        VALUES ('{profile}','{{}}',NOW()-interval '1 minute');
    INSERT INTO idempotency_keys(idempotency_key,created_at)
        VALUES ('old',now()-interval '25 hours'),('fresh',now());
    INSERT INTO infra_cache(cache_key,payload,fresh_until,stale_until)
        VALUES ('old','unused',now()-interval '2 minutes',now()-interval '1 minute'),
               ('fresh','unused',now()-interval '2 minutes',now()+interval '1 hour');
    INSERT INTO infra_leases(lease_key,holder_id,expires_at)
        VALUES ('old','none',now()-interval '1 minute'),('fresh','viewer',now()+interval '1 hour');
    INSERT INTO infra_outbox(event_id,topic,payload_json,completed_at)
        VALUES ('{uuid.uuid4()}','past','{{}}',NOW()-INTERVAL '25 hours');
    COMMIT;
    """)
    wait_for(lambda: stack.sql("SELECT count(*) FROM playback_sessions") == "0")
    assert active(stack) == 0
    assert stack.sql("SELECT count(*) FROM user_sessions") == "3"
    assert stack.sql("SELECT count(*) FROM infra_presence") == "0"
    assert stack.sql("SELECT count(*) FROM infra_outbox") == "0"
    for table, column in [
        ("oidc_auth_states", "state"),
        ("tracker_oauth_states", "state"),
        ("infra_cache", "cache_key"),
        ("infra_leases", "lease_key"),
        ("idempotency_keys", "idempotency_key"),
    ]:
        assert stack.sql(f"SELECT {column} FROM {table} WHERE {column} IN ('old','fresh')") == "fresh"
    print(
        "Expiry reaped sessions, remote handles, OAuth, cache, presence, leases, keys and completed events",
        flush=True,
    )


def rollback(stack, provider):
    _, profile, access = stack.actors[0]
    session_id = session(stack, profile, access)
    progress = {
        "profileId": profile,
        "canonicalMediaId": stack.media,
        "canonicalEpisodeId": stack.episodes[1],
        "playbackSessionId": session_id,
        "positionSeconds": 3.8,
        "durationSeconds": 4,
        "idempotencyKey": str(uuid.uuid4()),
    }
    method = "PlaybackService/ReportPlaybackProgress"
    baseline = len(provider.saved)
    stack.sql(
        "ALTER TABLE infra_outbox ADD CONSTRAINT forced_failure CHECK (completed_at IS NOT NULL) NOT VALID"
    )
    rpc(stack.a, method, progress, access, "internal")
    assert stack.sql("SELECT count(*) FROM idempotency_keys WHERE idempotency_key LIKE 'playback:%'") == "0"
    assert stack.sql("SELECT count(*) FROM watched_episodes") == "0"
    assert stack.sql("SELECT progress_count FROM library_entries") == "1"
    stack.sql("ALTER TABLE infra_outbox DROP CONSTRAINT forced_failure")
    assert rpc(stack.b, method, progress, access)["autoMarkedWatched"]
    wait_for(lambda: len(provider.saved) == baseline + 1)
    assert provider.saved[-1]["progress"] == 2
    rpc(stack.a, method, {**progress, "positionSeconds": 1.1, "idempotencyKey": str(uuid.uuid4())}, access)
    rpc(
        stack.b,
        "PlaybackService/StopPlaybackSession",
        {"profileId": profile, "playbackSessionId": session_id},
        access,
    )
    assert active(stack) == 0
    assert not rpc(stack.a, method, progress, access).get("autoMarkedWatched")
    assert stack.sql("SELECT position_seconds FROM watched_episodes") == "1.1"
    assert len(provider.saved) == baseline + 1
    print(
        "Failed progress transaction rolled back the key, retry delivered, replay after stop preserved newer progress",
        flush=True,
    )
