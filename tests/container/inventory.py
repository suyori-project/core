"""Verify opt-in library projections and direct files using real PostgreSQL and storage."""

import os
import re
import shutil
import threading
import uuid
from datetime import datetime
from http.server import ThreadingHTTPServer

from run import Providers
from stack import ENGINE, Stack, get, rpc, run, wait_for

LIBRARY = "LibraryService/ListLibraryEntries"
DETAIL = "MediaService/GetMedia"
CLIENT = {
    "directContainers": ["webm", "matroska"],
    "videoCodecs": ["av01"],
    "audioCodecs": ["opus"],
    "maxHeight": 360,
}
FILES = [
    "frieren_154587_e01_360p_av1_opus.webm",
    "frieren_154587_e02_360p_av1_opus.mkv",
    "frieren_154587_e03_360p_av1_opus_1.0_dual_audio_sdr.mkv",
    "frieren_154587_e03_240p_av1_opus_2.0_sdr.webm",
]
MOVIE = "sample_film_240p_av1_opus.webm"


class InventoryStack(Stack):
    def config(self, public, ops):
        base = super().config(public, ops).split("ranking_profiles:")[0]
        return (
            base
            + f"""
identity:
  rbac:
    roles:
      viewer: {{ranking_profile: local}}
      restricted: {{ranking_profile: remote}}
ranking_profiles:
  local: {{allowed_protocols: [storage_path]}}
  tiny: {{allowed_protocols: [storage_path], max_size_bytes: 100}}
  remote: {{allowed_protocols: [http_direct]}}
profile_policy_overrides:
  "{self.actors[1][1]}": {{ranking_profile: tiny}}
client_variants:
  - id: small
    match: {{platform: MOBILE, player_engine: HTML5, user_agent_contains: PYTHON-URLLIB}}
    ranking_profile: tiny
  - id: disjoint
    match: {{platform: guest}}
    ranking_profile: remote
"""
        )


def make_files(stack):
    root = stack.root / "runner" / "media"
    # Ensure every playable item requires following a storage page token.
    for n in range(251):
        (root / f"000-{n:03}.txt").touch()
    for index, name in enumerate(FILES):
        path = root / name
        size = "320x240" if index == 3 else "640x360"
        run(
            "ffmpeg",
            "-nostdin",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            f"testsrc2=size={size}:rate=12",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440",
            "-t",
            "1",
            "-threads",
            "2",
            "-c:v",
            "libaom-av1",
            "-cpu-used",
            "8",
            "-crf",
            str(40 + index),
            "-c:a",
            "libopus",
            str(path),
        )
        path.chmod(0o644)
        stamp = 1_700_000_000 + index
        os.utime(path, (stamp, stamp))
    shutil.copy(root / FILES[-1], root / MOVIE)
    # Missing codecs, unknown episode, ambiguous, unnumbered and empty files.
    for name in [
        "frieren_154587_e01.webm",
        "frieren_154587_e04_av1_opus.webm",
        "frieren_154587_e02_e03_av1_opus.webm",
        "frieren_154587_av1_opus.webm",
        "frieren_154587_e01_av1_opus.unknown",
    ]:
        shutil.copy(root / FILES[0], root / name)
    (root / "frieren_154587_e01_av1_opus.mkv").touch()
    return root


def seed(stack):
    stack.seed()
    _, owner, _ = stack.actors[0]
    _, other, _ = stack.actors[1]
    _, restricted, _ = stack.actors[2]
    movie = str(uuid.uuid4())
    stack.sql(f"""
        UPDATE users SET roles=ARRAY['viewer'];
        UPDATE users SET roles=ARRAY['restricted'] WHERE user_id='{stack.actors[2][0]}';
        UPDATE media_external_ids SET external_value='154587' WHERE provider='anilist';
        INSERT INTO canonical_media(canonical_id,domain,primary_title)
            VALUES ('{movie}','movie','Sample Film');
        INSERT INTO library_entries(profile_id,canonical_media_id,status,notes,started_at)
            VALUES ('{owner}','{stack.media}','watching','primary','2025-04-08'),
                   ('{owner}','{movie}','completed','feature',NULL),
                   ('{other}','{stack.media}','paused','private',NULL),
                   ('{restricted}','{stack.media}','paused','separate',NULL);
        WITH titles AS (
            INSERT INTO canonical_media(canonical_id,domain,primary_title)
            SELECT gen_random_uuid(),'show','Episode Test ' || n FROM generate_series(1,203) n
            RETURNING canonical_id
        )
        INSERT INTO library_entries(profile_id,canonical_media_id,status,notes)
            SELECT '{owner}',canonical_id,'paused','owner' FROM titles;
        UPDATE library_entries SET updated_at='2025-04-09';
    """)
    return movie


def check_pages(stack):
    _, profile, access = stack.actors[0]
    _, other, foreign = stack.actors[1]
    query = {"profileId": profile, "includeMedia": True}
    rpc(stack.a, LIBRARY, query, error="unauthenticated")
    rpc(stack.a, LIBRARY, query, foreign, "permission_denied")
    rpc(stack.a, LIBRARY, {**query, "page": {"pageToken": "4294967295"}}, access, "invalid_argument")
    ordinary = rpc(stack.a, LIBRARY, {"profileId": profile}, access)
    assert "media" not in ordinary and len(ordinary["entries"]) == 50
    first = rpc(stack.a, LIBRARY, {**query, "page": {"pageSize": 999}}, access)
    assert first["entries"][:50] == ordinary["entries"]
    assert first["page"] == {"totalSize": "205", "nextPageToken": "200"}
    page = {"pageSize": 200, "pageToken": first["page"]["nextPageToken"]}
    second = rpc(stack.b, LIBRARY, {**query, "page": page}, access)
    assert len(second["entries"]) == 5 and second["page"] == {"totalSize": "205"}
    seen = []
    for result in [first, second]:
        for entry, title in zip(result["entries"], result["media"], strict=True):
            assert title["profileEntry"] == entry and entry["profileId"] == profile
            assert entry["notes"] in {"primary", "feature", "owner"}
            assert title["ref"]["canonicalId"] == entry["media"]["canonicalId"]
            assert title["metadata"]["domain"] == entry["media"]["domain"]
            assert title["metadata"]["titles"][0]["value"]
            if entry["notes"] == "primary":
                assert entry["startedAt"] == "2025-04-08T00:00:00Z" and "startedAt" not in title["metadata"]
                assert {x["value"] for x in title["ref"]["externalIds"]} == {"154587", "102"}
            seen.append(title["ref"]["canonicalId"])
    assert seen == sorted(set(seen)) and len(seen) == 205
    query.update(domain="MEDIA_DOMAIN_SHOW", statuses=["WATCH_STATUS_PAUSED"])
    assert int(rpc(stack.a, LIBRARY, query, access)["page"]["totalSize"]) == 203
    query["page"] = {"pageToken": "203"}
    assert rpc(stack.b, LIBRARY, query, access) == {"page": {"totalSize": "203"}}
    own = rpc(stack.b, LIBRARY, {"profileId": other, "includeMedia": True}, foreign)
    assert len(own["media"]) == 1 and own["media"][0]["profileEntry"]["notes"] == "private"
    print("205 stable, filtered, owner-scoped entries with ordered optional media passed")


def check_seasons(stack, root):
    _, profile, access = stack.actors[0]
    # Repeated numbers require a season. A stale episode count must never
    # authorize the same unnumbered file for multiple canonical episodes.
    show = stack.sql("SELECT canonical_id FROM canonical_media WHERE primary_title='Episode Test 1'")
    first, second = str(uuid.uuid4()), str(uuid.uuid4())
    stack.sql(f"""
        UPDATE canonical_media SET total_episodes=1, primary_title='Season Story' WHERE canonical_id='{show}';
        INSERT INTO canonical_episodes(canonical_episode_id,canonical_media_id,kind,season_number,episode_number)
            VALUES ('{first}','{show}','regular',1,1), ('{second}','{show}','regular',2,1);
    """)
    for marker in ["S01E01", "S02E01", "E01", "01", ""]:
        shutil.copy(root / FILES[0], root / f"Season.Story.{marker}.360p.AV1.Opus.webm")
    body = {"profileId": profile, "canonicalMediaId": show, "fileClient": CLIENT}
    items = rpc(stack.a, DETAIL, body, access)["fileInventory"]["files"]
    assert len(items) == 2 and {f["canonicalEpisodeId"] for f in items} == {first, second}
    assert len({f["optionId"] for f in items}) == 2
    print("Ambiguous and unnumbered files excluded across repeated season numbers")


def check_inventory(stack, root, movie):
    _, profile, access = stack.actors[0]
    _, other, foreign = stack.actors[1]
    body = {"profileId": profile, "canonicalMediaId": stack.media}
    request = {**body, "fileClient": CLIENT}

    def files(address=stack.a, query=request, token=access):
        return rpc(address, DETAIL, query, token)["fileInventory"].get("files", [])

    rpc(stack.a, DETAIL, request, error="unauthenticated")
    rpc(stack.b, DETAIL, request, foreign, "permission_denied")
    missing = {**request, "profileId": other, "canonicalMediaId": movie}
    rpc(stack.b, DETAIL, missing, foreign, "not_found")
    # A profile size limit and a separately restricted role mask all storage.
    for _, pid, token in stack.actors[1:]:
        assert files(query={**request, "profileId": pid}, token=token) == []
    for hints in [
        {"platform": "mobile", "playerEngine": "html5"},
        {"directContainers": ["mp4"]},
        {"videoCodecs": ["h264"]},
        {"audioCodecs": ["aac"]},
        {"hdrProfiles": ["HDR_PROFILE_HDR10"]},
    ]:
        assert files(query={**body, "fileClient": {**CLIENT, **hints}}) == []
    denied = {**body, "fileClient": {**CLIENT, "platform": "guest"}}
    rpc(stack.b, DETAIL, denied, access, "permission_denied")
    observed = files()
    assert observed == files(stack.b)
    assert len(observed) == len({f["optionId"] for f in observed}) == len(FILES)
    paths = {}
    for file in observed:
        assert set(file) == {"optionId", "container", "sizeBytes", "modifiedAt", "canonicalEpisodeId"}
        assert re.fullmatch(r"[0-9a-f]{64}", file["optionId"])
        stamp = datetime.fromisoformat(file["modifiedAt"]).timestamp()
        index = int(stamp - 1_700_000_000)
        path = root / FILES[index]
        assert file["container"] == path.suffix[1:]
        assert file["canonicalEpisodeId"] == stack.episodes[min(index, 2)]
        assert stamp == path.stat().st_mtime and int(file["sizeBytes"]) == path.stat().st_size
        paths[file["optionId"]] = path
    assert {path.name for path in paths.values()} == set(FILES)
    low = files(query={**body, "fileClient": {**CLIENT, "maxHeight": 240}})
    assert len(low) == 1 and paths[low[0]["optionId"]].name == FILES[-1]
    feature = files(query={**request, "canonicalMediaId": movie})
    assert len(feature) == 1 and "canonicalEpisodeId" not in feature[0]
    assert int(feature[0]["sizeBytes"]) == (root / MOVIE).stat().st_size
    assert Providers.calls == 0
    for table in ["playback_sessions", "playback_traces", "watched_episodes", "infra_presence"]:
        assert stack.sql(f"SELECT count(*) FROM {table}") == "0"
    assert stack.sql("SELECT sum(progress_count) FROM library_entries") == "0"
    print("Direct-only inventory, actual bytes and timestamps, role, variant and read-only checks passed")

    # Healthy empty listings differ from an inaccessible endpoint. Ordinary
    # media details remain available and omit the inventory entirely.
    run(ENGINE, "stop", "-t", "1", stack.containers["runner"])
    try:
        rpc(stack.a, DETAIL, request, access, "unavailable")
        assert "fileInventory" not in rpc(stack.b, DETAIL, body, access)
    finally:
        run(ENGINE, "start", stack.containers["runner"])
        wait_for(lambda: get(f"http://{stack.runner}/healthz")[0] == 200)
    run(ENGINE, "restart", stack.containers["a"])
    wait_for(lambda: get(f"http://{stack.a}/readyz")[0] == 200)
    assert files() == observed

    selected = low[0]
    opening = {
        **body,
        "canonicalEpisodeId": selected["canonicalEpisodeId"],
        "preferredOptionId": selected["optionId"],
        "client": CLIENT,
    }
    method = "PlaybackService/ResolvePlayback"
    rpc(stack.b, method, opening, foreign, "permission_denied")
    rpc(stack.b, method, {**opening, "canonicalEpisodeId": stack.episodes[0]}, access, "not_found")
    playback = rpc(stack.a, method, opening, access)
    assert playback["selectedOptionId"] == selected["optionId"]
    episodes = [f["optionId"] for f in observed if f["canonicalEpisodeId"] == stack.episodes[2]]
    assert episodes == [item["optionId"] for item in playback["alternativeOptions"]]
    stream = playback["primaryStream"]
    assert stream["deliveryMode"] == "DELIVERY_MODE_DIRECT_STREAM"
    assert get(stream["streamUrl"], Range="bytes=10-70") == (206, (root / FILES[-1]).read_bytes()[10:71])
    stopping = {"profileId": profile, "playbackSessionId": stream["sessionId"]}
    assert rpc(stack.b, "PlaybackService/StopPlaybackSession", stopping, access)["released"]
    print(
        "Stable choice after restart, same ranked options, signed Range bytes and cross-replica release passed"
    )


def main():
    providers = ThreadingHTTPServer(("127.0.0.1", 0), Providers)
    threading.Thread(target=providers.serve_forever, daemon=True).start()
    try:
        with InventoryStack() as stack:
            stack.postgres()
            root = make_files(stack)
            stack.launch(f"http://127.0.0.1:{providers.server_port}")
            movie = seed(stack)
            check_pages(stack)
            check_seasons(stack, root)
            check_inventory(stack, root, movie)
    finally:
        providers.shutdown()
        providers.server_close()


if __name__ == "__main__":
    main()
