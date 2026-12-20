"""Malformed archive, isolation, atomicity and reference reconciliation checks."""

import json
import select
import tarfile
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.client import HTTPConnection

from portable_wire import (
    FAIL,
    KEEP,
    PREFER,
    chunks,
    edit,
    encode,
    export,
    members,
    pack,
    receive,
    restore,
    send,
)
from stack import rpc, run

INVALID = "invalid_argument"
DENIED = "permission_denied"


def malformed(stack, archive, main):
    owner = stack.actors[0][2]
    options = {"options": {"mergePolicy": KEEP}}
    [data] = chunks(b"invalid")
    for messages in (
        [],
        [options],
        [data, options],
        [options, options, data],
        [options, {}],
        [options, {"archiveChunk": ""}],
        [{"options": {}}, data],
        [options, *chunks(archive), options],
    ):
        send(stack.a, "ImportUserData", messages, owner, INVALID)
    huge = {"archiveChunk": "QUFB" * 349526}
    send(stack.b, "ImportUserData", [options, huge], owner, "resource_exhausted")
    send(stack.b, "ImportUserData", [options, *([data] * 4097)], owner, "resource_exhausted")

    def reject(raw):
        restore(stack.b, owner, raw, PREFER, expected=INVALID)

    reject(archive[:-1])
    reject(archive + archive)
    reject(archive + b"\0")
    reject(run("zstd", "-q", "-c", stdin=bytes(34 * 1024 * 1024)))
    for path in ["manifest.json", "data/profiles.ndjson", "../attach", "/absolute", "data/extra.ndjson"]:
        reject(pack(members(archive), tarfile.TarInfo(path)))
    link = tarfile.TarInfo("alias")
    link.type = tarfile.SYMTYPE
    link.linkname = "manifest.json"
    reject(pack(members(archive), link))
    for variant in (
        "count",
        "digest",
        "scope",
        "includes_secrets",
        "path",
        "duplicate",
        "undeclared",
        "unknown",
        "version",
    ):
        files = members(archive)
        meta = json.loads(files["manifest.json"])
        stream = meta["streams"][0]
        if variant == "count":
            stream["record_count"] += 1
        elif variant == "digest":
            files[stream["path"]] += b"{}\n"
        elif variant == "scope":
            meta["scope"] = "instance"
        elif variant == "includes_secrets":
            meta["includes_secrets"] = True
        elif variant == "path":
            stream["path"] = "data/../profiles.ndjson"
        elif variant == "duplicate":
            meta["streams"][-1] = stream
        elif variant == "undeclared":
            meta["streams"].pop()
        elif variant == "unknown":
            meta["owner"] = main
        else:
            meta["apiVersion"] = "suyori.io/v2"
        files["manifest.json"] = json.dumps(meta).encode()
        reject(pack(files))
    for name, change in (
        ("profiles", lambda rows: rows[0].update(user_id=main)),
        ("profiles", lambda rows: rows.append(rows[0])),
        ("playback_preferences", lambda rows: rows[0].update(presence_plugin_id="untrusted")),
        ("library_entries", lambda rows: rows[0].update(profile_id=stack.actors[1][1])),
        ("library_entries", lambda rows: rows[0].update(notes="x" * (256 * 1024))),
        ("library_entries", lambda rows: rows[0].update(score_normalized=101)),
        ("canonical_media_refs", lambda rows: rows[0].update(domain="other")),
        ("watched_episodes", lambda rows: rows[0].update(canonical_episode_id=str(uuid.uuid4()))),
        ("playback_progress", lambda rows: rows[0].update(position_seconds=-1.0)),
        ("custom_lists", lambda rows: rows.pop()),
        ("custom_lists", lambda rows: rows[0].update(custom_lists=["a"] * 1025)),
    ):
        reject(edit(archive, name, change))
    assert export(stack.a, owner) == archive
    print(
        "Framing, size limits, tampering, traversal, mixed owners and inconsistent references rejected without writes"
    )


def isolation(stack, archive, one):
    _, main, owner = stack.actors[0]
    _, guest_profile, guest = stack.actors[1]
    export(stack.a, None, expected="unauthenticated")
    restore(stack.a, None, one, expected="unauthenticated")
    export(stack.a, guest, main, expected=DENIED)
    export(stack.a, owner, guest_profile, expected=DENIED)
    restore(stack.a, owner, archive, profile=main, expected=INVALID)
    restore(stack.a, owner, one, profile=guest_profile, expected=DENIED)
    for policy in (KEEP, FAIL, PREFER):
        for dry in (True, False):
            restore(stack.a, guest, archive, policy, dry=dry, expected=DENIED)
    # An explicit destination rebinds every reference to the recipient. The
    # profile's unrelated title, default flag, and local sharing choice stay.
    stack.sql(f"""UPDATE profiles SET name='Guest', playback_prefs_json='{{"presence_plugin_id":"local","preferred_audio_languages":["ja"]}}'
        WHERE profile_id='{guest_profile}'""")
    projected = restore(stack.b, guest, one, PREFER, profile=guest_profile, dry=True)
    assert projected == (6, 2, 1), projected
    assert restore(stack.a, guest, one, PREFER, profile=guest_profile) == projected
    assert (
        stack.sql(f"""SELECT is_default AND playback_prefs_json->>'presence_plugin_id'='local'
        FROM profiles WHERE profile_id='{guest_profile}'""")
        == "t"
    )
    assert stack.sql(f"SELECT count(*) FROM library_entries WHERE profile_id='{guest_profile}'") == "2"
    assert stack.sql(f"SELECT count(*) FROM watched_episodes WHERE profile_id='{guest_profile}'") == "2"
    assert export(stack.b, owner) == archive
    print("Viewer ownership, explicit single-profile destination and preservation of local consent passed")


def revoked_upload(stack, archive):
    # Race three identical uploads. Exactly one capacity error means two
    # authenticated calls hold permits. A separate export could claim a
    # permit ahead of either upload and disturb the condition it checks.
    user, profile, token = stack.actors[2]
    owner = stack.actors[0][2]
    head = encode([{"options": {"mergePolicy": PREFER, "profileId": profile}}])
    body = encode(chunks(archive))
    with ExitStack() as cleanup:
        pending = {}
        for _ in range(3):
            connection = HTTPConnection(stack.a, timeout=20)
            cleanup.callback(connection.close)
            connection.putrequest("POST", "/suyori.api.v1.DataPortabilityService/ImportUserData")
            connection.putheader("Content-Type", "application/connect+json")
            connection.putheader("Connect-Protocol-Version", "1")
            connection.putheader("Authorization", "Bearer " + token)
            connection.putheader("Content-Length", str(len(head) + len(body)))
            connection.endheaders(head)
            pending[connection.sock] = connection

        ready, _, _ = select.select(list(pending), [], [], 12)
        assert len(ready) == 1, "expected one rejection while two uploads were incomplete"
        rejected = pending.pop(ready[0])
        receive(rejected.getresponse(), "ImportUserData", "resource_exhausted")
        stack.sql(f"UPDATE user_sessions SET revoked_at=now() WHERE user_id='{user}'")
        for connection in pending.values():
            connection.send(body)
            receive(connection.getresponse(), "ImportUserData", "unauthenticated")
    assert stack.sql(f"SELECT count(*) FROM library_entries WHERE profile_id='{profile}'") == "0"
    assert export(stack.a, owner)
    print("Revocation during two concurrent uploads prevented writes and released both transfer slots")


def policies(stack, archive, total):
    main = stack.primary
    other = stack.other
    replacement = str(uuid.uuid4())
    stack.sql(f"""
        UPDATE library_entries SET notes='A different choice',custom_lists=ARRAY['Edited'] WHERE profile_id='{main}';
        DELETE FROM library_entries WHERE profile_id='{other}' AND canonical_media_id='{stack.show}';
        UPDATE playback_progress SET position_seconds=3 WHERE profile_id='{other}';
        UPDATE profiles SET name='Renamed' WHERE profile_id='{other}';
        INSERT INTO canonical_media(canonical_id,domain,primary_title) VALUES ('{replacement}','movie','Unrelated');
        INSERT INTO library_entries(profile_id,canonical_media_id,status) VALUES ('{main}','{replacement}','paused');
    """)
    access = stack.actors[0][2]
    modified = export(stack.a, access)
    for dry in (True, False):
        restore(stack.b, access, archive, FAIL, dry=dry, expected="already_exists")
        assert export(stack.a, access) == modified
    keep = (2, 0, total - 2)
    assert restore(stack.b, access, archive, KEEP, dry=True) == keep
    assert export(stack.a, access) == modified
    assert restore(stack.a, access, archive, KEEP) == keep
    original = export(stack.b, access)
    assert stack.sql(f"SELECT name FROM profiles WHERE profile_id='{other}'") == "Renamed"
    prefer = (0, 4, total - 4)
    assert restore(stack.a, access, archive, PREFER, dry=True) == prefer
    assert export(stack.b, access) == original
    stack.sql("""
        CREATE FUNCTION refuse_import() RETURNS trigger LANGUAGE plpgsql AS $body$
        BEGIN RAISE EXCEPTION 'fixture refused'; END; $body$;
        CREATE TRIGGER refuse_import BEFORE UPDATE ON playback_progress
          FOR EACH ROW EXECUTE FUNCTION refuse_import();
    """)
    restore(stack.a, access, archive, PREFER, expected="internal")
    assert export(stack.b, access) == original
    stack.sql("DROP TRIGGER refuse_import ON playback_progress; DROP FUNCTION refuse_import()")
    with ThreadPoolExecutor(2) as pool:
        outcomes = list(
            pool.map(lambda address: restore(address, access, archive, PREFER), [stack.a, stack.b])
        )
    assert sorted(outcomes) == [(0, 0, total), prefer]
    assert stack.sql(f"SELECT count(*) FROM library_entries WHERE canonical_media_id='{replacement}'") == "1"
    stack.sql(f"DELETE FROM canonical_media WHERE canonical_id='{replacement}'")
    assert export(stack.a, access) == archive
    assert stack.sql("SELECT count(*) FROM infra_outbox") == "0"
    print(
        "Dry runs matched all merge policies, concurrent imports converged and a failed final write rolled back"
    )


def mapping(stack, archive):
    # Only this harness's disposable PostgreSQL instance is reachable here.
    # Retain the newly authenticated account. Reset all portable state.
    access = stack.actors[0][2]
    first, second, movie, ep = [str(uuid.uuid4()) for _ in range(4)]
    stack.sql(f"""
        TRUNCATE profiles,canonical_media CASCADE;
        INSERT INTO canonical_media(canonical_id,domain,primary_title) VALUES
            ('{first}','anime','Local title'),('{second}','anime','Conflict'),('{movie}','movie','Local film');
        INSERT INTO media_external_ids(canonical_id,domain,provider,external_value,source_plugin_id) VALUES
            ('{first}','anime','mal','102','fixture'),('{second}','anime','anilist','101','fixture'),
            ('{movie}','movie','tmdb','41','fixture');
        INSERT INTO canonical_episodes(canonical_episode_id,canonical_media_id,kind,season_number,episode_number)
            VALUES ('{ep}','{first}','regular',1,1);
    """)
    restore(stack.a, access, archive, PREFER, expected="already_exists")
    assert stack.sql("SELECT count(*) FROM profiles") == "0"
    stack.sql(f"DELETE FROM canonical_media WHERE canonical_id='{second}'")
    counts = restore(stack.a, access, archive, KEEP, dry=True)
    assert restore(stack.b, access, archive, KEEP) == counts
    assert restore(stack.a, access, archive, FAIL) == (0, 0, sum(counts))
    assert stack.sql("SELECT count(*) FROM canonical_media") == "3"
    assert (
        stack.sql(f"SELECT primary_title FROM canonical_media WHERE canonical_id='{first}'") == "Local title"
    )
    assert (
        stack.sql(f"""SELECT count(*) FROM watched_episodes WHERE canonical_media_id='{first}'
        AND canonical_episode_id='{ep}' AND completed""")
        == "1"
    )
    assert (
        stack.sql(f"SELECT position_seconds FROM playback_progress WHERE canonical_media_id='{movie}'")
        == "42.125"
    )
    assert (
        stack.sql("SELECT count(*) FROM media_external_ids WHERE provider='tmdb' AND external_value='41'")
        == "2"
    )
    assert stack.sql("SELECT count(*) FROM profile_tracker_links") == "0"
    assert len(rpc(stack.a, "ProfileService/ListProfiles", {}, access)["profiles"]) == 2
    print(
        "Reset cluster rejected ambiguous aliases and remapped media and episode IDs without crossing domains"
    )
