"""Verify multiple linked services on one profile across Core replicas."""

import uuid
from concurrent.futures import ThreadPoolExecutor

from linking import Accounts, upstreams
from stack import ENGINE, get, rpc, run, wait_for

MAL = ("mal", "alice", "anime", 102)
LOCAL = "CONFLICT_POLICY_PREFER_LOCAL"
REMOTE = "CONFLICT_POLICY_PREFER_REMOTE"
MERGE = "CONFLICT_POLICY_NON_REGRESSIVE_MERGE"


def entry(stack, actor=0):
    return stack.library("GetLibraryEntry", actor=actor, canonicalMediaId=stack.media)["entry"]


def conflicts(stack, actor=0, **page):
    return stack.library("ListSyncConflicts", actor=actor, replica=stack.b, page=page)


def decision(stack, record, choice, **kwargs):
    return stack.library("ResolveSyncConflict", conflictId=record["conflictId"], resolution=choice, **kwargs)


def check_complete(stack, server):
    before = entry(stack)
    assert (before["progressCount"], before.get("scoreNormalized"), before.get("notes")) == (
        1,
        70,
        "original",
    )
    server.partial = True
    stack.sync("anilist", error="unavailable")
    assert entry(stack) == before and stack.sql("SELECT count(*) FROM tracker_sync_snapshots") == "3"
    server.partial = False
    # Omitted optional values convey no information, unlike confirmed clears.
    server.entry.pop("notes")
    server.entry.pop("score")
    stack.sync("anilist", pullRemote=True)
    after = entry(stack)
    assert after.get("notes") == "original" and after.get("scoreNormalized") == 70
    server.entry.update(notes="original", score=70)
    print("Incomplete collections and omitted fields preserved both library values and tracker baselines")


def check_inbox(stack, server):
    server.rest.edit(*MAL, progress=3, score=9, notes="Remote choice")
    stack.library(
        "UpdateLibraryEntry",
        canonicalMediaId=stack.media,
        progressCount=2,
        scoreNormalized=80,
        notes="Local choice",
    )
    stack.sync("mal")
    wait_for(lambda: len(conflicts(stack).get("conflicts", [])) == 3)
    rows = conflicts(stack)["conflicts"]
    fields = {r["fieldName"]: r for r in rows}
    assert set(fields) == {"progress_count", "notes", "score_normalized"}
    assert all(
        row["pluginId"] == "library_mal" and row["media"]["canonicalId"] == stack.media for row in rows
    )
    first = conflicts(stack, pageSize=1)
    second = conflicts(stack, pageToken=first["page"]["nextPageToken"])
    assert first["conflicts"] + second["conflicts"] == rows
    assert not conflicts(stack, 1).get("conflicts")
    assert server.rest.count("mal", "PATCH") == 0
    assert server.rest.item(*MAL)["score"] == 9 and entry(stack)["scoreNormalized"] == 80
    decision(stack, rows[0], REMOTE, error="not_found", actor=1)
    decision(stack, rows[0], "CONFLICT_POLICY_MANUAL_REVIEW", error="invalid_argument")
    _, profile, _ = stack.actors[0]
    method = "LibraryService/ResolveSyncConflict"
    body = {"conflictId": rows[0]["conflictId"], "profileId": profile, "resolution": LOCAL}
    rpc(stack.b, method, body, None, "unauthenticated")
    rpc(stack.b, method, body, stack.actors[1][2], "permission_denied")
    stack.sync("mal", replica=stack.b)
    assert conflicts(stack)["conflicts"] == rows
    assert server.rest.count("mal", "PATCH") == 0

    decision(stack, fields["notes"], LOCAL)
    decision(stack, fields["notes"], REMOTE, error="not_found")
    result = decision(stack, fields["progress_count"], MERGE, replica=stack.b)
    assert result["entry"]["progressCount"] == 3 and result["entry"]["notes"] == "Local choice"
    assert server.rest.count("mal", "PATCH") == 0
    run(ENGINE, "restart", "-t", "3", stack.containers["b"])
    wait_for(lambda: get(f"http://{stack.b}/readyz")[0] == 200)
    assert conflicts(stack)["conflicts"] == [fields["score_normalized"]]

    def finish(replica):
        try:
            return decision(stack, fields["score_normalized"], REMOTE, replica=replica)["entry"][
                "scoreNormalized"
            ]
        except AssertionError as failure:
            if "failed with not_found" not in str(failure):
                raise
            return 0

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(finish, [stack.a, stack.b])) == [0, 90]
    wait_for(stack.drained)
    assert not conflicts(stack).get("conflicts")
    assert entry(stack, 1)["scoreNormalized"] == 70 and entry(stack, 1)["progressCount"] == 2
    remote = server.rest.item(*MAL)
    assert (remote["notes"], remote["progress"], remote["score"]) == ("Local choice", 3, 9)
    assert (server.entry["notes"], server.entry["progress"], server.entry["score"]) == ("Local choice", 3, 90)
    assert server.rest.count("mal", "PATCH") == 1
    assert (
        stack.sql(f"""SELECT count(*) FROM tracker_sync_snapshots WHERE profile_id='{profile}' AND
        snapshot_json->>'score_normalized'='90' AND snapshot_json->>'progress_count'='3'""")
        == "2"
    )
    for key in ["anilist", "mal"]:
        stack.sync(key)
    assert not conflicts(stack).get("conflicts") and stack.drained()
    print(
        "Three field decisions, ownership, page order, repeated polls, restart, competing replicas and both upstreams passed"
    )


def check_clears(stack, server):
    stack.library(
        "UpdateLibraryEntry",
        canonicalMediaId=stack.media,
        scoreNormalized=87,
        customLists=["Late, Friday", "Second"],
    )
    wait_for(stack.drained)
    assert server.rest.item(*MAL)["score"] == 9 and server.entry["score"] == 87
    assert len(server.entry["customLists"]) == 2
    stack.sync("mal")
    assert entry(stack)["scoreNormalized"] == 87
    server.entry.update(notes="", score=0, customLists=[])
    stack.sync("anilist", pullRemote=True)
    assert not any(key in entry(stack) for key in ["scoreNormalized", "notes", "customLists"])
    stack.sync("mal")
    wait_for(stack.drained)
    assert server.rest.item(*MAL)["score"] == 0 and server.rest.item(*MAL)["notes"] == ""
    assert entry(stack, 1)["scoreNormalized"] == 70
    assert not conflicts(stack).get("conflicts")
    print(
        "Coarser tracker scores preserved precision and confirmed clears propagated without changing the other owner"
    )


def check_deletions(stack, server):
    # A concurrent delete and edit retains the complete remote record for
    # the owner. Database failures must roll back the decision and enqueue.
    server.rest.edit(*MAL, progress=4, score=6, notes="Restore this")
    assert stack.library("DeleteLibraryEntry", canonicalMediaId=stack.media)["deleted"]
    stack.sync("mal")
    wait_for(lambda: bool(conflicts(stack).get("conflicts")))
    (conflict,) = conflicts(stack)["conflicts"]
    assert (conflict["fieldName"], conflict["localValue"], conflict["remoteValue"]) == (
        "entry",
        "deleted",
        "modified",
    )
    stack.sql("""
    CREATE FUNCTION fail_resolution() RETURNS trigger LANGUAGE plpgsql AS $rollback$
        BEGIN RAISE EXCEPTION 'test rollback'; END; $rollback$;
    CREATE TRIGGER test_rollback BEFORE INSERT OR UPDATE ON infra_outbox
        FOR EACH ROW EXECUTE FUNCTION fail_resolution();
    """)
    decision(stack, conflict, REMOTE, error="internal")
    assert conflicts(stack)["conflicts"] == [conflict]
    assert stack.sql("SELECT count(*) FROM library_entries") == "1"
    stack.sql("DROP TRIGGER test_rollback ON infra_outbox; DROP FUNCTION fail_resolution()")
    restored = decision(stack, conflict, REMOTE)["entry"]
    assert restored["notes"] == "Restore this" and restored["progressCount"] == 4
    wait_for(stack.drained)
    assert server.entry["progress"] == 4
    assert stack.sql("SELECT count(*) FROM sync_conflicts WHERE remote_entry_json IS NOT NULL") == "0"
    assert server.rest.remove(*MAL)
    stack.library("UpdateLibraryEntry", canonicalMediaId=stack.media, notes="Pending edit")
    stack.sync("mal")
    wait_for(lambda: bool(conflicts(stack).get("conflicts")))
    (conflict,) = conflicts(stack)["conflicts"]
    assert conflict["remoteValue"] == "deleted"
    assert "entry" not in decision(stack, conflict, REMOTE)
    wait_for(stack.drained)
    assert server.entry is None and server.rest.item(*MAL) is None
    assert not conflicts(stack).get("conflicts")
    assert stack.sql("SELECT count(*) FROM tracker_sync_snapshots") == "1"
    assert entry(stack, 1)["progressCount"] == 2
    print("Both deletion races, transactional rollback, confirmed remote absence and snapshot cleanup passed")


def check_history(stack, server):
    show, film, episode = (str(uuid.uuid4()) for _ in range(3))
    stack.sql(f"""
        INSERT INTO canonical_media(canonical_id,domain,primary_title,total_episodes)
           VALUES ('{show}','show','Test Series',10),('{film}','movie','Test Film',1);
        INSERT INTO canonical_episodes(canonical_episode_id,canonical_media_id,kind,season_number,episode_number)
           VALUES ('{episode}','{show}','regular',3,7);
        INSERT INTO media_external_ids(canonical_id,provider,domain,external_value,source_plugin_id)
            SELECT m.canonical_id,p.name,m.domain,'211','mapping_ids'
            FROM canonical_media m CROSS JOIN(VALUES ('trakt'),('simkl')) p(name)
            WHERE m.canonical_id IN ('{show}','{film}');
    """)
    # A standalone rating must never create playback history or planned status.
    server.rest.edit("trakt", "alice", "movies", 211, score=8)
    stack.sync("trakt")
    assert stack.sql(f"SELECT count(*) FROM library_entries WHERE canonical_media_id='{film}'") == "0"
    server.rest.remove("trakt", "alice", "movies", 211)
    stack.library(
        "MarkEpisodeWatched",
        canonicalMediaId=show,
        canonicalEpisodeId=episode,
        watched=True,
        idempotencyKey=str(uuid.uuid4()),
    )
    wait_for(stack.drained)
    for key in ("trakt", "simkl"):
        item = server.rest.item(key, "alice", "show", 211)
        assert item and tuple(item["episodes"]) == ((3, 7),), key
        assert server.rest.item(key, "alice", "movie", 211) is None
    stack.library(
        "UpdateLibraryEntry",
        canonicalMediaId=film,
        status="WATCH_STATUS_COMPLETED",
        progressCount=1,
        scoreNormalized=80,
    )
    wait_for(stack.drained)
    for key in ("trakt", "simkl"):
        movie = server.rest.item(key, "alice", "movie", 211)
        assert movie["score"] == 8 and movie["status"] == "completed", key
        stack.sync(key)
        assert not conflicts(stack).get("conflicts")
    stack.library("UpdateLibraryEntry", canonicalMediaId=show, scoreNormalized=70)
    stack.library("UpdateLibraryEntry", canonicalMediaId=film, scoreNormalized=90)
    wait_for(stack.drained)
    assert server.rest.item("trakt", "alice", "show", 211)["episode_plays"] == {"3x7": 1}
    assert server.rest.item("trakt", "alice", "movie", 211)["plays"] == 1
    for key in ("trakt", "simkl"):
        assert server.rest.item(key, "alice", "show", 211)["score"] == 7
        assert server.rest.item(key, "alice", "movie", 211)["score"] == 9
        assert server.rest.count(key, "POST", "/sync/history", "alice") >= 2
    assert server.rest.internal_errors == 0
    assert not conflicts(stack).get("conflicts")
    print(
        "Both history providers kept identical Movie and Show IDs disjoint, sent S03E07 exactly and avoided duplicate Trakt plays"
    )


def main():
    with upstreams() as provider, Accounts(provider) as stack:
        stack.setup()
        check_complete(stack, provider)
        check_inbox(stack, provider)
        check_clears(stack, provider)
        check_deletions(stack, provider)
        check_history(stack, provider)


if __name__ == "__main__":
    main()
