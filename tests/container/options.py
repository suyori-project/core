"""Discovery across two Core replicas, real plugin RPCs and PostgreSQL."""
import json
import os
import subprocess
import threading
import time
import uuid
from http.server import ThreadingHTTPServer

from assets import ffmpeg
from features import CLIENT, SERVICE, Origin, catalog
from stack import ENGINE, Stack, get, port, rpc, run, wait_for

LIST = SERVICE + "ListPlaybackOptions"
RESOLVE = SERVICE + "ResolvePlayback"
VALKEY = "docker.io/valkey/valkey@sha256:5867261b1e1422bb42bbb264e01e3808ef1da82597447cba336aeb6670c0b895"


class Discovery(Stack):
    def config(self, public, ops):
        base = super().config(public, ops).split("ranking_profiles:")[0]
        for name, address in self.peers.items():
            kind = {"source": "source", "analyst": "release_intelligence"}.get(name, "indexer")
            base += f"""
  - id: {name}
    endpoint: http://{address}
    categories: [{kind}]
    timeout_ms: 5000
    circuit_breaker: {{failure_threshold: 25, cooldown_seconds: 5}}
"""
        return base + f"""
ranking_profiles:
  default:
    allowed_protocols: [bittorrent]
    indexer_budgets: {{slow: {{timeout_ms: 650}}}}
  short:
    discovery_cache_ttl_seconds: 1
    indexer_budgets: {{slow: {{timeout_ms: 650}}}}
  uncached:
    discovery_cache_ttl_seconds: 0
    max_size_bytes: 50000000000
    max_episode_size_bytes: 2500000000
    exclude_tags: [ts, hardsub, cam]
    preferred_audio_languages: [ja, en]
    preferred_subtitle_languages: [en, fr]
    preferred_groups: [Orbit, Pine]
    blocked_groups: [Reject]
    indexer_budgets: {{slow: {{timeout_ms: 650}}}}
  bounded:
    min_episode_size_bytes: 1500000000
    max_episode_size_bytes: 3000000000
    min_bitrate_kbps: 7000
    max_bitrate_kbps: 9000
  compatible:
    cached_only: false
    min_episode_size_bytes: 1500000000
    max_episode_size_bytes: 3000000000
    min_bitrate_kbps: 7000
    max_bitrate_kbps: 9000
    exclude_tags: [dv_only, truehd, dts_hd]
client_variants:
  - id: theater
    match: {{platform: cinema}}
    ranking_profile: bounded
  - id: living_room
    match: {{platform: television}}
    ranking_profile: compatible
profile_policy_overrides:
  "{self.actors[1][1]}": {{ranking_profile: short}}
  "{self.actors[2][1]}": {{ranking_profile: uncached}}
"""

    def request(self, actor=0, episode=0, **overrides):
        return {
            "profileId": self.actors[actor][1],
            "canonicalMediaId": self.media,
            "canonicalEpisodeId": self.episodes[episode],
            "client": CLIENT,
            **overrides,
        }

    def events(self):
        return (self.catalog / "events").read_text().splitlines()

    def restart(self, name):
        run(ENGINE, "restart", "-t", "3", self.containers[name])
        wait_for(lambda: get(f"http://{getattr(self, name)}/readyz")[0] == 200)


def check_preferences(stack):
    _, profile, access = stack.actors[0]
    auto = "STREAM_SELECTION_MODE_AUTO_BEST"
    manual = "STREAM_SELECTION_MODE_ALWAYS_CHOOSE"

    def read():
        result = rpc(stack.a, "ProfileService/ListProfiles", {}, access)
        return result["profiles"][0]["playbackPreferences"]["streamSelectionMode"]

    def update(general, mode):
        method = "UpdateProfile" if general else "UpdatePlaybackPreferences"
        key = "playbackPreferences" if general else "preferences"
        preferences = {"preferredAudioLanguages": ["en"]}
        if mode:
            preferences["streamSelectionMode"] = mode
        row = rpc(stack.b, "ProfileService/" + method, {"profileId": profile, key: preferences}, access)
        return row["profile"]["playbackPreferences"]["streamSelectionMode"]

    assert read() == auto
    assert update(False, manual) == manual
    assert update(True, None) == manual
    assert update(False, "STREAM_SELECTION_MODE_UNSPECIFIED") == manual
    stack.restart("a")
    assert read() == manual
    assert update(True, auto) == read() == auto
    assert update(True, manual) == update(False, None) == manual
    print("Both profile RPCs preserved, reset and persisted stream selection across restart", flush=True)


def check_discovery(stack):
    _, profile, access = stack.actors[0]
    body = stack.request()
    rpc(stack.a, LIST, body, error="unauthenticated")
    rpc(stack.a, LIST, body, stack.actors[1][2], "permission_denied")
    rpc(stack.a, LIST, stack.request(canonicalEpisodeId=str(uuid.uuid4())), access, "invalid_argument")
    rpc(stack.a, LIST, {k: v for k, v in body.items() if k != "client"}, access, "invalid_argument")
    assert stack.events() == []
    start = time.monotonic()
    listed = rpc(stack.a, LIST, body, access)
    elapsed = time.monotonic() - start
    events = stack.events()
    # Serial execution would take at least 2 * 480 + 650 + 2 * 180 ms.
    assert elapsed < 1.55, elapsed
    assert sorted(events[:3]) == ["search alpha", "search bravo", "search slow"]
    assert sorted(events[3:5]) == ["returned alpha", "returned bravo"]
    assert sorted(events[5:7]) == ["analyze", "availability"]
    assert sorted(events[7:]) == ["analyzed", "available"]
    assert any(step.get("candidateId") == "slow" and step["outcome"] == "rejected"
               for step in listed["trace"]["decisions"])
    assert len(listed["options"]) == 1
    choice = listed["options"][0]
    assert choice["mergedIndexerIds"] == ["alpha", "bravo"]
    assert choice["audioLanguages"] == ["en", "ja"]
    assert choice["contentIdentity"] == "bittorrent:" + "ab" * 20
    assert "Verified" in choice["badges"] and int(choice["sizeBytes"]) == 200000
    assert choice["cacheProgress"] == {"state": "CACHE_STATE_READY", "progressPercent": 100}
    assert choice["predictedMode"] == "DELIVERY_MODE_DIRECT_STREAM"
    assert all(value not in json.dumps(listed) for value in ["sessionId", "http:", "reference", "untrusted"])
    for table in ["playback_sessions", "playback_progress", "playback_presence", "playback_traces",
                  "watched_episodes", "library_entries"]:
        assert stack.sql(f"SELECT count(*) FROM {table}") == "0"
    worker = rpc(stack.worker, "PlaybackTransformPluginService/GetTransformCapabilities", {}, namespace="plugin")
    assert worker["capabilities"].get("activeSessions", 0) == 0
    assert stack.sql("""SELECT count(*) FROM infra_cache WHERE cache_key LIKE 'playback:discovery:%'
                        AND fresh_until > NOW()+interval '150 seconds'
                        AND position('alpha-reference'::bytea in payload)=0""") == "1"
    print(f"Parallel discovery took {elapsed:.2f}s, one check, one analysis, no playback side effects", flush=True)

    stack.restart("b")
    cached = rpc(stack.b, LIST, body, access)["options"][0]
    assert "cacheProgress" not in cached
    assert cached["optionId"] == choice["optionId"]
    selected = {**body, "preferredOptionId": cached["optionId"]}
    result = rpc(stack.b, RESOLVE, selected, access)
    assert result["selectedOptionId"] == cached["optionId"]
    assert stack.events() == events + ["resolve false"]
    stream = result["primaryStream"]
    received = stack.root / "received.mp4"
    status, content = get(stream["streamUrl"])
    assert status == 200 and content == (stack.root / "primary.mp4").read_bytes()
    received.write_bytes(content)
    frames = ffmpeg("-ss", "1", "-i", received, "-frames:v", "2", "-threads:v", "1",
                    "-f", "rawvideo", "-pix_fmt", "rgb24", "-")
    n = 320 * 240 * 3
    assert len(frames) == n * 2 and frames[:n] != frames[n:] and any(frames)
    stop = {"profileId": profile, "playbackSessionId": stream["sessionId"]}
    assert rpc(stack.a, SERVICE + "StopPlaybackSession", stop, access)["released"]
    assert stack.events()[-1] == "released playback"
    print("Restarted replica reused encrypted discovery, resolved and decoded the same option", flush=True)

    def searches():
        return stack.events().count("search alpha")

    result = rpc(stack.a, RESOLVE, {**selected, "bypassDiscoveryCache": True}, access)
    assert searches() == 2
    stop["playbackSessionId"] = result["primaryStream"]["sessionId"]
    assert rpc(stack.b, SERVICE + "StopPlaybackSession", stop, access)["released"]
    rpc(stack.a, LIST, stack.request(bypassDiscoveryCache=True), access)
    assert searches() == 3
    incompatible = stack.request(client={**CLIENT, "videoCodecs": ["vp9"]})
    other = rpc(stack.a, LIST, incompatible, access)["options"][0]
    assert other["predictedMode"] != choice["predictedMode"] and searches() == 3
    rpc(stack.b, LIST, stack.request(episode=1), access)
    assert searches() == 4
    for actor in [1, 2]:
        rpc(stack.b, LIST, stack.request(actor), stack.actors[actor][2])
        rpc(stack.a, LIST, stack.request(actor), stack.actors[actor][2])
        assert searches() == (5 if actor == 1 else 7)
    wait_for(lambda: stack.sql("""SELECT count(*) FROM infra_cache
        WHERE cache_key LIKE 'playback:discovery:%' AND fresh_until > NOW()
          AND fresh_until < NOW()+interval '2 seconds'""") == "0")
    rpc(stack.a, LIST, stack.request(1), stack.actors[1][2])
    assert searches() == 8
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    print("Bypass, shared client, episode, profile, one-second expiry and disabled cache passed", flush=True)


def check_batches(stack):
    for mode, expected in [("bulk", 148), ("partial", 100)]:
        (stack.catalog / "mode").write_text(mode)
        start = len(stack.events())
        result = rpc(stack.a, LIST, stack.request(2), stack.actors[2][2])
        events = stack.events()[start:]
        for category in ["source_batch", "intel_batch"]:
            assert sorted(e for e in events if e.startswith(category)) == sorted(
                [f"{category} 100", f"{category} 48"]
            )
        options = result["options"]
        assert len(options) == len({o["optionId"] for o in options}) == expected
        assert all("Batch" in option["badges"] for option in options)
        assert "http:" not in json.dumps(result)
        if mode == "bulk":
            assert sum(o["mergedIndexerIds"] == ["alpha", "bravo", "slow"] for o in options) == 1
        else:
            assert any(step.get("candidateId") == "source" and step["outcome"] == "rejected"
                       for step in result["trace"]["decisions"])
    print("150 hits merged to 148 releases in batches of 100 and 48, first batch survived a later failure",
          flush=True)


def check_ranking(stack):
    (stack.catalog / "mode").write_text("ranking")
    stack.sql(f"UPDATE canonical_media SET total_episodes=20, runtime_seconds=2000 WHERE canonical_id='{stack.media}'")
    access = stack.actors[2][2]
    client = {**CLIENT, "platform": "cinema", "hdrProfiles": ["HDR_PROFILE_HDR10", "HDR_PROFILE_SDR"]}
    listing = rpc(stack.a, LIST, stack.request(2, client=client), access)
    options = listing["options"]
    assert len(options) == 7
    cour = next(o for o in options if "Cour" in o["releaseTitle"])
    assert cour["isSeasonPack"] and int(cour["sizeBytes"]) == 24_000_000_000
    assert int(cour["perEpisodeSizeBytes"]) == 2_000_000_000
    pack, single = options[:2]
    assert [pack["releaseGroup"], single["releaseGroup"]] == ["Orbit", "Pine"]
    assert pack["totalScore"] > single["totalScore"]
    assert pack["audioLanguages"] == ["ja"] and pack["subtitleLanguages"] == ["en"]
    assert pack["revisionTag"] == "v2" and pack["sourceTier"] == "web-dl"
    assert pack["isSeasonPack"] and int(pack["sizeBytes"]) == 40_000_000_000
    assert int(pack["perEpisodeSizeBytes"]) == 2_000_000_000 and pack["bitrateKbps"] == 8000
    assert pack["predictedMode"] == "DELIVERY_MODE_DIRECT_STREAM"
    assert pack["dolbyVisionProfile"] == "DOLBY_VISION_PROFILE_DV_HDR10"
    assert {"season_pack", "dv_hdr10"} <= set(pack["tags"])
    assert {"Pack", "10-bit", "DV + HDR10", "Batch"} <= set(pack["badges"])
    reported = next(o for o in options if o.get("releaseGroup") == "Reported")
    assert reported["dolbyVisionProfile"] == "DOLBY_VISION_PROFILE_DV_ONLY"
    assert reported["audioLanguages"] == ["fr"] and reported["subtitleLanguages"] == ["es"]
    assert {"multi", "dv_only"} <= set(reported["tags"])
    assert "http:" not in json.dumps(listing)
    assert "typed analysis" in stack.events()

    body = stack.request(2, client={**client, "platform": "television"})
    narrowed = rpc(stack.b, LIST, body, access)
    assert [o["optionId"] for o in narrowed["options"]] == [pack["optionId"], single["optionId"], cour["optionId"]]
    reasons = [d["reason"] for d in narrowed["trace"]["decisions"] if d["outcome"] == "rejected"]
    for field in ["min_episode_size_bytes", "max_episode_size_bytes", "min_bitrate_kbps", "max_bitrate_kbps",
                  "max_size_bytes", "blocked_groups", "cam", "ts", "hardsub", "dv_only", "truehd", "dts_hd"]:
        assert any(field in reason for reason in reasons), (field, reasons)
    assert sum("rejects cam" in reason for reason in reasons) == 2
    assert sum("above max_episode_size_bytes" in reason for reason in reasons) == 4
    rpc(stack.a, RESOLVE, {**body, "preferredOptionId": reported["optionId"]}, access, "not_found")
    assert stack.sql("SELECT count(*) FROM playback_traces WHERE decisions_json::text LIKE '%dv_only%'") == "1"
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    print("Typed signals, 40 GB season sizing, language order, TV restrictions and persisted rejections passed",
          flush=True)


def check_valkey(stack):
    address = port()
    stack.start("valkey", VALKEY, "valkey-server", "--bind", "127.0.0.1", "--port", str(address))
    wait_for(lambda: run(ENGINE, "exec", stack.containers["valkey"], "valkey-cli",
                         "-p", str(address), "PING").strip() == b"PONG")
    subprocess.run(
        ["cargo", "test", "--locked", "-p", "suyori-server", "--lib", "discovery::cache::tests::valkey",
         "--", "--ignored"],
        env={**os.environ, "SUYORI_DISCOVERY_VALKEY": f"127.0.0.1:{address}"}, check=True, timeout=1200
    )


def main():
    with Discovery() as stack, ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        server.root = stack.root
        origin = f"http://127.0.0.1:{server.server_port}"
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            with catalog(stack, origin, parallel=True) as peers:
                stack.peers = peers
                stack.postgres()
                ffmpeg("-f", "lavfi", "-i", "testsrc2=size=320x240:rate=12", "-t", "4",
                       "-c:v", "libx264", "-threads", "2", "-g", "12", stack.root / "primary.mp4")
                stack.launch(origin)
                stack.seed()
                check_preferences(stack)
                check_discovery(stack)
                check_batches(stack)
                check_ranking(stack)
            check_valkey(stack)
        finally:
            server.shutdown()


if __name__ == "__main__":
    main()
