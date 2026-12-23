"""Real two-replica policy, failover and signed asset tests. Run from the repository root."""

import os
import subprocess
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import ThreadingHTTPServer

from assets import fixtures, inspect_assets, inspect_hdr, revoked
from run import Providers
from stack import Stack, get, rpc, wait_for, write

CLIENT = {
    "platform": "web",
    "playerEngine": "html5",
    "directContainers": ["mp4"],
    "videoCodecs": ["h264", "hevc"],
    "audioCodecs": ["aac"],
    "subtitleFormats": ["ass", "webvtt"],
    "supportsChapters": True,
    "supportsEmbeddedFonts": True,
    "hdrProfiles": ["HDR_PROFILE_SDR"],
    "maxHeight": 1080,
}
SERVICE = "PlaybackService/"


class Origin(Providers):
    def media(self):
        if self.path not in ["/primary.mp4", "/backup.mp4", "/hdr.mp4", "/incompatible.mkv"]:
            return self.send_error(404)
        content = (self.server.root / self.path[1:]).read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "video/mp4" if self.path.endswith("mp4") else "video/x-matroska")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Accept-Ranges", "bytes")
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(content)

    def do_HEAD(self):
        self.media()

    def do_GET(self):
        if self.path.startswith("/v2/"):
            return super().do_GET()
        self.media()


@contextmanager
def catalog(stack, origin, *, parallel=False):
    # Only the test process sees the control directory. No secrets enter process arguments.
    d = stack.root / "catalog"
    d.mkdir()
    (d / "origin").write_text(origin)
    if parallel:
        (d / "parallel").touch()
    (d / "mode").write_text("parallel" if parallel else "ok")
    (d / "events").touch()
    stack.catalog = d
    process = subprocess.Popen(
        ["cargo", "test", "--locked", "-p", "suyori-server", "--test", "playback_plugins", "--", "--ignored"],
        env={**os.environ, "SUYORI_TEST_PLAYBACK_DIR": str(d)},
    )
    try:
        expected = ["alpha", "bravo", "slow", "source", "analyst"] if parallel else ["address"]
        wait_for(lambda: process.poll() is not None or all((d / name).exists() for name in expected), timeout=1200)
        assert process.poll() is None, "test plugin startup failed"
        yield {name: (d / name).read_text() for name in expected} if parallel else (d / "address").read_text()
    finally:
        (d / "hold").unlink(missing_ok=True)
        (d / "stop").touch()
        try:
            assert process.wait(timeout=15) == 0
        except subprocess.TimeoutExpired:
            process.terminate()
            process.wait(timeout=15)
            raise


class PolicyStack(Stack):
    def config(self, public, ops):
        base = super().config(public, ops).split("ranking_profiles:")[0]
        return (
            base
            + f"""
identity:
  rbac:
    roles:
      member: {{ranking_profile: local, delivery_policy: preserve}}
      other: {{ranking_profile: flexible, delivery_policy: strict}}
ranking_profiles:
  local: {{cached_only: true, allowed_protocols: [storage_path]}}
  remote: {{cached_only: true, allowed_protocols: [http_direct], max_size_bytes: 2000000, signal_weights: {{preferred: 1000}}}}
  flexible: {{cached_only: false, allowed_protocols: [http_direct], signal_weights: {{preferred: 1000}}}}
  wide: {{cached_only: false, allowed_protocols: [storage_path,http_direct], signal_weights: {{preferred: 1000}}}}
delivery_policies:
  preserve: {{allow_video_transcode: true, preferred_hw_accel: [none]}}
  strict: {{allow_lossless_remux: false, allow_audio_transcode: false, allow_video_transcode: false}}
profile_policy_overrides:
  "{self.actors[1][1]}": {{ranking_profile: remote, delivery_policy: strict}}
client_variants:
  - id: television
    match: {{platform: TV, player_engine: HTML5, user_agent_contains: PYTHON-URLLIB}}
    ranking_profile: wide
    delivery_policy: preserve
  - id: restricted
    match: {{platform: tv}}
    delivery_policy: strict
prewarm_threshold_percent: 90
"""
        )

    def seed(self):
        super().seed()
        # Two profiles under the same account exercise a profile override independently of roles.
        owner, _, access = self.actors[0]
        profile = self.actors[1][1]
        self.sql(f"""UPDATE users SET roles=ARRAY['member'] WHERE user_id='{owner}';
                     UPDATE users SET roles=ARRAY['other'] WHERE user_id='{self.actors[2][0]}';
                     UPDATE profiles SET user_id='{owner}', is_default=false WHERE profile_id='{profile}';""")
        self.actors[1] = (owner, profile, access)

    def mode(self, name):
        (self.catalog / "mode").write_text(name)
        (self.catalog / "events").write_text("")

    def events(self):
        return (self.catalog / "events").read_text().splitlines()

    def resolve(self, actor, client=CLIENT, error=None, **extra):
        _, profile, access = self.actors[actor]
        body = {
            "profileId": profile,
            "canonicalMediaId": self.media,
            "canonicalEpisodeId": self.episodes[0],
            "client": client,
            **extra,
        }
        return rpc(self.a, SERVICE + "ResolvePlayback", body, access, error)

    def stop(self, actor, session):
        _, profile, access = self.actors[actor]
        body = {"profileId": profile, "playbackSessionId": session}
        assert rpc(self.b, SERVICE + "StopPlaybackSession", body, access)["released"]

    def progress(self, actor, session, position, replica=None):
        _, profile, access = self.actors[actor]
        body = {
            "profileId": profile,
            "canonicalMediaId": self.media,
            "canonicalEpisodeId": self.episodes[0],
            "positionSeconds": position,
            "durationSeconds": 100,
            "playbackSessionId": session,
            "idempotencyKey": str(uuid.uuid4()),
        }
        rpc(replica or self.a, SERVICE + "ReportPlaybackProgress", body, access)


def check_policy(stack, font):
    stack.mode("ok")
    local = stack.resolve(0)
    assert len(local["alternativeOptions"]) == 1 and "search 1" not in stack.events()
    stream = local["primaryStream"]
    urls = inspect_assets(stack, font, local)
    stack.progress(0, stream["sessionId"], 92)
    wait_for(
        lambda: (
            stack.sql("SELECT count(*) FROM playback_sessions WHERE prewarm_started_at IS NOT NULL") == "1"
        )
    )
    stack.stop(0, stream["sessionId"])
    revoked(urls)
    assert "search 2" not in stack.events()
    stack.resolve(0, {**CLIENT, "platform": "Tv", "playerEngine": "native"}, error="failed_precondition")
    print(
        "Profile role, client limit, rendered ASS, font bytes, chapters, JPEG tile, WebVTT and revocation passed",
        flush=True,
    )

    tv = {**CLIENT, "platform": "tv"}
    stack.mode("incompatible")
    result = stack.resolve(1, tv)
    assert len(result["alternativeOptions"]) == 2
    primary, backup = result["alternativeOptions"]
    assert primary["height"] == 1080 and primary["audioChannels"] == 6 and primary["dualAudio"]
    assert primary["videoCodec"] == "h264" and primary["audioCodec"] == "aac"
    assert primary["hdrProfile"] == "HDR_PROFILE_SDR" and "Catalog choice" in primary["badges"]
    assert result["fallbackOptions"] == [primary] and result["selectedOptionId"] == backup["optionId"]
    stream = result["primaryStream"]
    assert stream["streamUrl"].startswith(f"http://{stack.media_relay}/media/streams/v1.")
    assert "backup.mp4" not in stream["streamUrl"] and not stream.get("requiredHeaders")
    assert get(stream["streamUrl"])[1] == (stack.root / "backup.mp4").read_bytes()
    assert "resolve false" in stack.events() and "released playback" in stack.events()
    steps = result["trace"]["decisions"]
    assert "client_variant=television" in steps[0]["reason"] and "cached_only=true" in steps[0]["reason"]
    names = [s["step"] for s in steps]
    assert names.index("release_session") < names.index("failover")
    assert result["trace"]["selectedSourcePluginId"] == "source_http"
    stack.stop(1, stream["sessionId"])

    stack.mode("unavailable")
    result = stack.resolve(1, tv)
    assert result["selectedOptionId"] == backup["optionId"]
    assert any(
        s["step"] == "resolve_stream" and s["outcome"] == "rejected" for s in result["trace"]["decisions"]
    )
    stack.stop(1, result["primaryStream"]["sessionId"])
    stack.mode("ok")
    manual = stack.resolve(1, preferredOptionId=backup["optionId"])
    assert manual["selectedOptionId"] == backup["optionId"] and "resolve false" not in stack.events()
    stack.stop(1, manual["primaryStream"]["sessionId"])
    stack.resolve(1, preferredOptionId=local["selectedOptionId"], error="not_found")
    trace = stack.sql("SELECT decisions_json FROM playback_traces")
    assert "failover" in trace and "release_session" in trace
    assert all(
        secret not in trace
        for secret in ["http://", "https://", "opaque-upstream", "redaction-canary", "opened-source"]
    )
    print(
        "Profile binding, first matching variant, ranking hints, cross-source failover, manual selection and redacted traces passed",
        flush=True,
    )

    stack.mode("hdr")
    hdr = stack.resolve(1, {**CLIENT, "hdrProfiles": ["HDR_PROFILE_SDR", "HDR_PROFILE_HDR10"]})
    assert hdr["primaryStream"]["hdrProfile"] == "HDR_PROFILE_HDR10"
    inspect_hdr(stack, hdr["primaryStream"]["streamUrl"])
    stack.stop(1, hdr["primaryStream"]["sessionId"])
    sdr = stack.resolve(1)
    assert sdr["primaryStream"]["streamUrl"].startswith(f"http://{stack.media_relay}/media/streams/v1.")
    assert get(sdr["primaryStream"]["streamUrl"])[1] == (stack.root / "backup.mp4").read_bytes()
    stack.stop(1, sdr["primaryStream"]["sessionId"])
    print("Real HEVC HDR10 matched on capable client and fell back to SDR on incompatible client", flush=True)


def check_prewarm(stack):
    stack.mode("ok")
    session = stack.resolve(1)["primaryStream"]["sessionId"]
    stack.progress(1, session, 89)
    stack.progress(2, session, 95)
    assert stack.sql("SELECT count(*) FROM playback_sessions WHERE prewarm_started_at IS NOT NULL") == "0"
    hold = stack.catalog / "hold"
    hold.touch()
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda addr: stack.progress(1, session, 90, addr), [stack.a, stack.b]))
    wait_for(lambda: "hint 2 false" in stack.events())
    assert "reserved" not in stack.events()
    hold.unlink()
    wait_for(lambda: "reserved" in stack.events())
    stack.progress(1, session, 98)
    stack.stop(1, session)
    wait_for(lambda: "released reservation" in stack.events())
    assert stack.events().count("hint 2 false") == 1 and stack.events().count("search 2") == 1

    for mode, actor in [("unsupported", 1), ("uncached", 1), ("uncached", 2)]:
        stack.mode(mode)
        session = stack.resolve(actor)["primaryStream"]["sessionId"]
        stack.progress(actor, session, 93)
        wait_for(
            lambda mode=mode: (
                ("capabilities" if mode == "unsupported" else "availability 2") in stack.events()
            )
        )
        if actor == 2:
            wait_for(lambda: "hint 2 true" in stack.events())
        else:
            assert not any(e.startswith("hint") for e in stack.events())
        stack.stop(actor, session)
        if actor == 2:
            wait_for(lambda: "released reservation" in stack.events())
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    print(
        "Threshold, ownership, two-replica hint claim, asynchronous reservation, protocol, caching and capability guards passed",
        flush=True,
    )


@contextmanager
def policy_stack(stack_type=PolicyStack):
    with stack_type(
        runner_plugins="""
  - kind: source_http
    config: {allowed_hosts: ["127.0.0.1"], allow_private_hosts: true}
  - kind: intel_rules
    config: {rule_pack_paths: ["/fixture/rules.yaml"]}""",
    ) as stack:
        write(
            stack.root / "runner" / "rules.yaml",
            """pack_id: local
name: Local choices
domain: anime
rules:
  - signal_key: preferred
    match_all_regex: [Primary]
    badges: ["Catalog choice"]
""",
        )
        providers = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        providers.root = stack.root
        threading.Thread(target=providers.serve_forever, daemon=True).start()
        origin = f"http://127.0.0.1:{providers.server_port}"
        try:
            with catalog(stack, origin) as peer:
                stack.core_plugins = f"""
  - id: test_catalog
    endpoint: http://{peer}
    categories: [indexer,source]
  - id: source_http
    endpoint: http://{stack.runner}/plugins/source_http
    categories: [source]
  - id: intel_rules
    endpoint: http://{stack.runner}/plugins/intel_rules
    categories: [release_intelligence]"""
                stack.postgres()
                font = fixtures(stack)
                stack.launch(origin)
                stack.seed()
                yield stack, font
        finally:
            providers.shutdown()
            providers.server_close()


def main():
    with policy_stack() as (stack, font):
        check_policy(stack, font)
        check_prewarm(stack)


if __name__ == "__main__":
    main()
