"""Exercise selected release bytes through the published indexer and rules mounts."""

import threading
import uuid
from collections import Counter
from http.server import ThreadingHTTPServer

from assets import ffmpeg
from features import CLIENT, SERVICE, Origin, catalog
from stack import ENGINE, Stack, get, rpc, run, wait_for
from upstreams.index_fixture import PROVIDERS, IndexFixture, create_keys
from upstreams.index_rows import MAGNET, NZB, TORRENT

# Independent per-pack totals for the WEB-DL and BluRay releases.
SCORES = {"anime": (36, 46), "show": (42, 52), "movie": (31, 68)}
TITLES = {"anime": "Example Animation", "show": "Example Series", "movie": "Example Feature"}


class Gateway(Origin):
    def media(self):
        if self.path != "/primary.mp4":
            return self.send_error(404)
        source = (self.server.root / "primary.mp4").read_bytes()
        first, last = 0, len(source) - 1
        partial = self.headers.get("Range")
        if partial:
            unit, _, span = partial.partition("=")
            start, _, end = span.partition("-")
            if unit != "bytes" or not start.isdecimal() or (end and not end.isdecimal()):
                return self.send_error(416)
            first = int(start)
            last = min(last, int(end)) if end else last
            if first > last:
                return self.send_error(416)
        self.send_response(206 if partial else 200)
        if partial:
            self.send_header("Content-Range", f"bytes {first}-{last}/{len(source)}")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Type", "video/mp4")
        self.send_header("Content-Length", str(last - first + 1))
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(source[first : last + 1])

    def do_GET(self):
        if not self.server.indexes.handle(self):
            super().do_GET()


class Selection(Stack):
    def config(self, public, ops):
        base = super().config(public, ops).split("ranking_profiles:")[0]
        return (
            base
            + f"""
ranking_profiles:
  chosen:
    cached_only: true
    allowed_protocols: [bittorrent,usenet_nzb]
    rule_packs: [anime-quality,shows-trash,movies-trash]
  control:
    cached_only: true
    allowed_protocols: [bittorrent,usenet_nzb]
    rule_packs: [other]
delivery_policies:
  direct: {{allow_lossless_remux: false, allow_audio_transcode: false, allow_video_transcode: false}}
profile_policy_overrides:
  "{self.actors[0][1]}": {{ranking_profile: chosen,delivery_policy: direct}}
  "{self.actors[1][1]}": {{ranking_profile: control,delivery_policy: direct}}
prewarm_threshold_percent: 90
"""
        )

    def setup(self, origin, peer):
        self.runner_plugins = f"""
  - kind: indexer_prowlarr
    config: {{base_url: "{origin}/gateway", indexer_ids: [1,2]}}
    secret_files: {{api_key: "file:///fixture/prowlarr_key"}}
  - kind: indexer_torznab
    config: {{endpoint: "{origin}/gateway/1/api"}}
    secret_files: {{api_key: "file:///fixture/torznab_key"}}
  - kind: indexer_newznab
    config: {{endpoint: "{origin}/gateway/2/api"}}
    secret_files: {{api_key: "file:///fixture/newznab_key"}}
  - kind: intel_rules
    config: {{bundled_packs: [anime-quality,shows-trash,movies-trash,tv-safe-compat]}}
"""
        self.core_plugins = f"""
  - id: test_catalog
    endpoint: http://{peer}
    categories: [source]
  - id: intel_rules
    endpoint: http://{self.runner}/plugins/intel_rules
    categories: [release_intelligence]
"""
        for key in PROVIDERS:
            self.core_plugins += f"""
  - id: indexer_{key}
    endpoint: http://{self.runner}/plugins/indexer_{key}
    categories: [indexer]
    timeout_ms: 6000
    circuit_breaker: {{failure_threshold: 3, cooldown_seconds: 5}}
"""
        (self.catalog / "mode").write_text("releases")
        self.postgres()
        ffmpeg(
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=320x240:rate=12",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=401",
            "-t",
            "4",
            "-c:a",
            "aac",
            "-c:v",
            "libx264",
            "-threads",
            "2",
            "-g",
            "12",
            self.root / "primary.mp4",
        )
        self.launch(origin)
        self.seed()
        show, movie, episode = (str(uuid.uuid4()) for _ in range(3))
        self.refs = {"anime": (self.media, self.episodes[1]), "show": (show, episode), "movie": (movie, None)}
        self.sql(f"""
          UPDATE canonical_media SET primary_title='Example Animation' WHERE canonical_id='{self.media}';
          UPDATE media_external_ids SET external_value=CASE provider WHEN 'mal' THEN '52991' ELSE '154587' END;
          INSERT INTO canonical_media(canonical_id,domain,primary_title) VALUES
             ('{show}','show','Example Series'),('{movie}','movie','Example Feature');
          INSERT INTO media_external_ids(canonical_id,provider,domain,external_value,source_plugin_id)
             VALUES ('{show}','tvdb','show','1234','metadata_tvdb'),('{movie}','tmdb','movie','11','metadata_tmdb');
          INSERT INTO canonical_episodes(canonical_episode_id,canonical_media_id,kind,season_number,episode_number)
             VALUES ('{episode}','{show}','regular',1,5);
        """)

    def select(self, domain, actor=0, preferred=None, *, refresh=False):
        _, profile, access = self.actors[actor]
        media, episode = self.refs[domain]
        body = {
            "profileId": profile,
            "canonicalMediaId": media,
            "bypassDiscoveryCache": refresh,
            "client": {
                **CLIENT,
                "maxHeight": 2160,
                "directContainers": ["mp4", "mkv"],
                "audioCodecs": ["aac", "truehd", "eac3"],
                "hdrProfiles": ["HDR_PROFILE_SDR", "HDR_PROFILE_HDR10"],
            },
        }
        if episode:
            body["canonicalEpisodeId"] = episode
        if preferred:
            body["preferredOptionId"] = preferred
        result = rpc(self.a, SERVICE + "ResolvePlayback", body, access)
        assert all(
            row["releaseTitle"].startswith(TITLES[domain].replace(" ", "."))
            for row in result["alternativeOptions"]
        )
        if preferred:
            assert result["selectedOptionId"] == preferred
        self.indexes.assert_clean(result)
        return result

    def received(self):
        candidate = (self.catalog / "received").read_text()
        data = (self.catalog / "payload").read_bytes()
        self.indexes.assert_payload(candidate, data)
        self.indexes.assert_clean(data)
        return candidate, self.indexes.expected_payload(candidate)[0]

    def stop(self, result, actor=0):
        _, profile, access = self.actors[actor]
        body = {"profileId": profile, "playbackSessionId": result["primaryStream"]["sessionId"]}
        assert rpc(self.b, SERVICE + "StopPlaybackSession", body, access)["released"]


def check_ranking(stack):
    for domain, scores in SCORES.items():
        control = stack.select(domain, 1)
        neutral = {item["optionId"]: item for item in control["alternativeOptions"]}
        stack.stop(control, 1)
        selected = stack.select(domain)
        choices = selected["alternativeOptions"]
        assert selected["selectedOptionId"] == choices[0]["optionId"]
        assert len(choices) == len(neutral) >= 8, (domain, len(choices))
        assert {row["optionId"] for row in choices} == set(neutral)
        for row in choices:
            delta = row["totalScore"] - neutral[row["optionId"]]["totalScore"]
            expected = scores[int("REMUX" in row["releaseTitle"])]
            assert delta == expected, (domain, delta, expected)
        assert [r["totalScore"] for r in choices] == sorted([r["totalScore"] for r in choices], reverse=True)
        stack.received()
        if domain == "movie":
            stream = selected["primaryStream"]["streamUrl"]
            assert get(stream)[1] == (stack.root / "primary.mp4").read_bytes()
            rgb = ffmpeg(
                "-ss",
                "1",
                "-i",
                stream,
                "-frames:v",
                "2",
                "-threads:v",
                "1",
                "-f",
                "rawvideo",
                "-pix_fmt",
                "rgb24",
                "-",
            )
            n = 320 * 240 * 3
            assert len(rgb) == n * 2 and rgb[:n] != rgb[n:] and any(rgb)
        stack.stop(selected)
        print(f"{domain} {len(choices)} choices with exact pack shifts {scores} and distinct option IDs")
    return choices


def check_routing(stack, choices):
    observed = Counter()
    seen = set()
    for choice in choices:
        result = stack.select("movie", preferred=choice["optionId"])
        candidate, mime = stack.received()
        assert candidate not in seen
        seen.add(candidate)
        observed[mime] += 1
        stack.stop(result)
    assert observed == {NZB: 4, TORRENT: 2, MAGNET: 2}, observed
    fixture = stack.indexes
    for name in PROVIDERS:
        assert fixture.count(name, "title") and fixture.count(name, "id") and fixture.count(name, "rogue")
        assert fixture.count(name, "static") and fixture.count(name, "static") == fixture.count(
            name, "anonymous"
        )
    assert fixture.count("newznab", "get")
    fixture.assert_clean(stack.sql("SELECT decisions_json FROM playback_traces"))
    print(
        "Eight manual routes preserved exact torrent, NZB and magnet content with authenticated fetch and anonymous redirects"
    )


def check_hint(stack):
    events = stack.catalog / "events"
    stack.indexes.register("anime", "Example Animation", {"mal": 52991, "anilist": 154587}, 1, 3)
    result = stack.select("anime")
    session = result["primaryStream"]["sessionId"]
    _, profile, access = stack.actors[0]
    progress = {
        "profileId": profile,
        "canonicalMediaId": stack.media,
        "canonicalEpisodeId": stack.episodes[1],
        "positionSeconds": 93,
        "durationSeconds": 100,
        "playbackSessionId": session,
        "idempotencyKey": str(uuid.uuid4()),
    }
    (stack.catalog / "received").unlink()
    rpc(stack.b, SERVICE + "ReportPlaybackProgress", progress, access)
    wait_for(lambda: "reserved" in events.read_text())
    candidate, _ = stack.received()
    assert stack.indexes.rows[candidate].title.startswith(
        ("Example.Animation.S01E03.", "Example.Animation.S01.")
    )
    stack.stop(result)
    wait_for(lambda: "released reservation" in events.read_text())
    assert events.read_text().count("hint 3 false") == 1
    print("Next-episode hint on the other replica delivered verified bytes and released the reservation")


def check_recovery(stack):
    fixture = stack.indexes
    fixture.offline("prowlarr")
    reduced = stack.select("movie", refresh=True)
    assert len(reduced["alternativeOptions"]) == 4
    stack.stop(reduced)
    fixture.offline("prowlarr", False)
    run(ENGINE, "restart", "-t", "3", stack.containers["runner"])
    wait_for(lambda: get(f"http://{stack.runner}/healthz")[0] == 200)
    restored = stack.select("movie", refresh=True)
    assert len(restored["alternativeOptions"]) == 8
    stack.stop(restored)
    fixture.assert_clean()
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    print("A failed indexer left independent results intact and all choices returned after runner restart")


def main():
    with Selection() as stack, ThreadingHTTPServer(("127.0.0.1", 0), Gateway) as server:
        server.root = stack.root
        origin = f"http://127.0.0.1:{server.server_port}"
        directory = stack.root / "runner"
        create_keys(directory)
        for name in PROVIDERS:
            (directory / (name + "_key")).chmod(0o644)
        server.indexes = stack.indexes = IndexFixture(directory, origin + "/gateway")
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            with catalog(stack, origin) as peer:
                stack.setup(origin, peer)
                choices = check_ranking(stack)
                check_routing(stack, choices)
                check_hint(stack)
                check_recovery(stack)
        finally:
            server.shutdown()


if __name__ == "__main__":
    main()
