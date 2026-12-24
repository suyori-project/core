"""Selected-file inspection, direct preview lifetime and measured delivery over Connect."""

import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer

from assets import revoked
from expiry import active
from inspection_faults import cancelled_transform, faults, relay
from inspection_media import decode, inspect, make_files, sheet_urls
from run import Providers
from stack import ENGINE, Stack, get, rpc, run, wait_for

CLIENT = {
    "platform": "tv",
    "playerEngine": "mpv",
    "directContainers": ["mkv", "webm", "mp4"],
    "videoCodecs": ["av1", "h264", "hevc"],
    "audioCodecs": ["opus", "aac"],
    "subtitleFormats": ["ass", "webvtt"],
    "maxAudioChannels": 8,
    "maxHeight": 2160,
    "maxBitDepth": 10,
    "supportsChapters": True,
    "supportsEmbeddedFonts": True,
    "hdrProfiles": ["HDR_PROFILE_SDR"],
}
CACHE = "cache_key LIKE 'playback:probe:v1:%'"
DIRECT = "DELIVERY_MODE_DIRECT_STREAM"
TRANSCODE = "DELIVERY_MODE_VIDEO_TRANSCODE"


class InspectionStack(Stack):
    def config(self, public, ops):
        return (
            super()
            .config(public, ops)
            .replace("  remux:", "  default:")
            .replace(
                "  cached:",
                """  fresh: {discovery_cache_ttl_seconds: 0, allowed_protocols: [storage_path]}
  filtered: {exclude_tags: [opus], allowed_protocols: [storage_path]}
  default:""",
            )
            .replace(
                f"endpoint: http://{self.worker}", f"endpoint: http://{getattr(self, 'relay', self.worker)}"
            )
            + """
  direct:
    allow_lossless_remux: false
    allow_audio_transcode: false
    allow_video_transcode: false
client_variants:
  - id: original
    match: {platform: original}
    delivery_policy: direct
  - id: fresh
    match: {platform: fresh}
    ranking_profile: fresh
  - id: filtered
    match: {platform: filtered}
    ranking_profile: filtered
"""
        )

    def request(self, actor=0, episode=0, **capabilities):
        return {
            "profileId": self.actors[actor][1],
            "canonicalMediaId": self.media,
            "canonicalEpisodeId": self.episodes[episode],
            "client": {**CLIENT, **capabilities},
        }

    def call(self, body, method="ResolvePlayback", actor=0, server=None, error=None):
        return rpc(server or self.b, "PlaybackService/" + method, body, self.actors[actor][2], error)

    def pick(self, actor=0):
        options = self.call(self.request(actor), "ListPlaybackOptions", actor)["options"]
        return next(o for o in options if o["videoCodec"] == "av1")

    def session(self, result, actor=0):
        return {"profileId": self.actors[actor][1], "playbackSessionId": result["primaryStream"]["sessionId"]}

    def stop(self, result, actor=0):
        assert self.call(self.session(result, actor), "StopPlaybackSession", actor, self.a)["released"]

    def counts(self):
        body = get(f"http://{self.worker}/metrics")[1].decode().splitlines()
        totals = dict(line.split() for line in body if line.startswith("suyori_worker_operations_total{"))
        return tuple(
            int(totals[f'suyori_worker_operations_total{{operation="{op}",outcome="success"}}'])
            for op in ("probe", "preview", "start")
        )


def selected(result):
    return next(o for o in result["alternativeOptions"] if o["optionId"] == result["selectedOptionId"])


def enriched(option):
    assert option["videoCodec"] == "av1" and option["audioCodec"] == "opus"
    assert sorted(option["audioLanguages"]) == ["eng", "jpn"] and option["subtitleLanguages"] == ["eng"]
    assert option["audioChannels"] == 1 and option["dualAudio"]
    assert "untrusted-track-name" not in json.dumps(option)


def direct(stack):
    initial = stack.pick()
    assert initial["audioCodec"] == "aac" and not initial.get("audioLanguages")
    body = {**stack.request(), "preferredOptionId": initial["optionId"]}
    stack.call(body, actor=1, error="permission_denied")
    assert stack.counts() == (0, 0, 0) and active(stack) == 0
    with ThreadPoolExecutor(2) as pool:
        first, second = pool.map(lambda addr: stack.call(body, server=addr), [stack.a, stack.b])
    assert stack.counts() == (1, 2, 0) and active(stack) == 2
    for result in (first, second):
        assert result["selectedOptionId"] == initial["optionId"]
        stream = result["primaryStream"]
        assert stream["deliveryMode"] == DIRECT and stream["audioCodec"] == "opus"
        enriched(selected(result))
        # The actual 240p file no longer earns the advertised 1080p bonus.
        assert result["alternativeOptions"][0]["videoCodec"] == "h264"
        assert result["alternativeOptions"][0]["totalScore"] > selected(result)["totalScore"]
    assert decode(stack, first["primaryStream"], captions=True)["codec_name"] == "av1"
    urls, peers = sheet_urls(stack, first), sheet_urls(stack, second)
    assert stack.session(first) != stack.session(second) and set(urls).isdisjoint(peers)
    assert (
        stack.sql(f"""SELECT count(*)=1 AND bool_and(
        cache_key ~ '^playback:probe:v1:[0-9a-f]{{64}}$' AND
        fresh_until > now() AND fresh_until <= now() + interval '180 seconds' AND
        position(convert_to('untrusted-track-name','UTF8') in payload)=0 AND
        position(convert_to('http','UTF8') in payload)=0)
        FROM infra_cache WHERE {CACHE}""")
        == "t"
    )
    for key in ("a", "b"):
        run(ENGINE, "restart", "-t", "3", stack.containers[key])
        wait_for(lambda key=key: get(f"http://{getattr(stack, key)}/readyz")[0] == 200)
    wait_for(lambda: get(f"http://{stack.media_relay}/readyz")[0] == 200)
    enriched(stack.pick())
    assert not stack.pick(actor=1).get("audioLanguages")
    assert stack.counts() == (1, 2, 0)
    stack.call(stack.session(first), "StopPlaybackSession", actor=1, error="permission_denied")
    stack.stop(first)
    # Wait for media-relay to finish reconnecting WatchRevocations after the Core restarts
    # above, then assert every URL is strictly rejected with 403/404/410.
    def _all_revoked():
        try:
            revoked(urls)
        except AssertionError:
            return False
        return True

    wait_for(_all_revoked, timeout=15)
    revoked(urls)
    assert sheet_urls(stack, second) == peers and active(stack) == 1
    print("Two replicas shared one probe. Independent direct sheets, captions, restart and ownership passed")

    progress = {
        **stack.request(),
        **stack.session(second),
        "positionSeconds": 1.5,
        "durationSeconds": 6,
        "idempotencyKey": str(uuid.uuid4()),
    }
    progress.pop("client")
    stack.call(progress, "ReportPlaybackProgress")
    failed = {**stack.session(second), "reason": "PLAYBACK_FAILURE_REASON_DECODE"}
    replacement = stack.call(failed, "ReportPlaybackFailure")["playback"]
    assert replacement["selectedOptionId"] != initial["optionId"]
    assert selected(replacement)["audioCodec"] == "aac" and not selected(replacement).get("audioLanguages")
    assert decode(stack, replacement["primaryStream"])["codec_name"] == "h264"
    assert replacement["primaryStream"]["deliveryMode"] == DIRECT
    assert inspect(stack.root / "received")[1]["channels"] == 6
    revoked(peers)
    remaining = sheet_urls(stack, replacement)
    assert stack.counts() == (2, 3, 0)
    sid = replacement["primaryStream"]["sessionId"]
    stack.sql(f"UPDATE playback_sessions SET expires_at=now()-interval '1 minute' WHERE session_id='{sid}'")
    wait_for(lambda: active(stack) == 0 and stack.sql("SELECT count(*) FROM playback_sessions") == "0")
    revoked(remaining)
    stereo = stack.call(
        {**stack.request(maxAudioChannels=2), "preferredOptionId": replacement["selectedOptionId"]}
    )
    assert selected(stereo)["audioChannels"] == 6
    assert stereo["primaryStream"]["deliveryMode"] == "DELIVERY_MODE_AUDIO_TRANSCODE"
    assert decode(stack, stereo["primaryStream"])["codec_name"] == "h264"
    assert inspect(stack.root / "received")[1]["channels"] == 2
    assert stack.counts() == (2, 3, 1)
    stack.stop(stereo)
    print("Measured 5.1 AAC played directly and was downmixed for a stereo client")
    print(
        "Progress, decoder failure, fresh replacement tracks, abandoned-session expiry and revocation passed"
    )


def depths(stack):
    for episode, constrained, profile in [
        (1, {"maxBitDepth": 8}, "Main 10"),
        (2, {"platform": "web", "playerEngine": "html5-video"}, "High 10"),
    ]:
        original = stack.call(stack.request(episode=episode))
        stream = original["primaryStream"]
        assert selected(original)["bitDepth"] == 10 and stream["deliveryMode"] == DIRECT
        assert decode(stack, stream)["profile"] == profile
        stack.stop(original)
        before = stack.counts()
        limited = stack.request(episode=episode, **constrained)
        option = stack.call(limited, "ListPlaybackOptions")["options"][0]
        assert option["bitDepth"] == 10 and option["predictedMode"] == TRANSCODE
        result = stack.call(limited)
        assert result["primaryStream"]["deliveryMode"] == TRANSCODE
        assert selected(result)["bitDepth"] == 10
        video = decode(stack, result["primaryStream"])
        assert video["codec_name"] == "h264" and video["pix_fmt"] == "yuv420p"
        assert stack.counts() == (*before[:2], before[2] + 1)
        stack.stop(result)
        disabled = stack.request(episode=episode, platform="original", maxBitDepth=8)
        stack.call(disabled, error="failed_precondition")
        assert active(stack) == 0
    print("Main 10, High 10, 8-bit limits, web H.264, measured predictions and video policy passed")


def exclusions(stack):
    initial = stack.pick(actor=2)
    assert initial["audioCodec"] == "aac"
    filtered = stack.request(actor=2, platform="filtered")
    result = stack.call({**filtered, "preferredOptionId": initial["optionId"]}, actor=2)
    assert result["selectedOptionId"] != initial["optionId"]
    assert selected(result)["videoCodec"] == "h264"
    assert len(result["alternativeOptions"]) == 1 and not result.get("fallbackOptions")
    assert len(stack.call(filtered, "ListPlaybackOptions", 2)["options"]) == 1
    stack.stop(result, actor=2)
    enriched(stack.pick(actor=2))
    # Discovery TTL zero prevents both reading and writing probe results.
    fresh = stack.request(actor=2, platform="fresh")
    start = stack.counts()[0]
    for _ in range(2):
        listed = stack.call(fresh, "ListPlaybackOptions", 2)["options"]
        cold = next(o for o in listed if o["videoCodec"] == "av1")
        assert cold["audioCodec"] == "aac"
        opened = stack.call({**fresh, "preferredOptionId": cold["optionId"]}, actor=2)
        enriched(selected(opened))
        stack.stop(opened, actor=2)
    assert stack.counts()[0] == start + 2 and active(stack) == 0
    print("Measured exclusions, variant isolation, automatic fallback and disabled reuse passed")


def availability(stack, target):
    # An edition change invalidates the old observation immediately.
    target.touch()
    assert stack.pick()["audioCodec"] == "aac"
    body = {**stack.request(), "preferredOptionId": stack.pick()["optionId"]}
    run(ENGINE, "stop", "-t", "2", stack.containers["worker"])
    original = stack.call(body)
    assert "trickplay" not in original and original["primaryStream"]["deliveryMode"] == DIRECT
    assert decode(stack, original["primaryStream"])["codec_name"] == "av1"
    stack.stop(original)
    run(ENGINE, "start", stack.containers["worker"])
    wait_for(lambda: get(f"http://{stack.worker}/healthz")[0] == 200)
    result = stack.call(body, server=stack.a)
    enriched(selected(result))
    urls = sheet_urls(stack, result)
    stack.stop(result)
    revoked(urls)
    stack.sql(f"UPDATE infra_cache SET fresh_until=now()-interval '1 minute' WHERE {CACHE}")
    assert stack.pick()["audioCodec"] == "aac"
    assert stack.counts() == (1, 1, 0)
    assert active(stack) == 0 and stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    print("File change, outage without playback loss, recovery, stale cache rejection and cleanup passed")


def main():
    providers = ThreadingHTTPServer(("127.0.0.1", 0), Providers)
    threading.Thread(target=providers.serve_forever, daemon=True).start()
    try:
        with InspectionStack() as stack, relay(stack) as server:
            stack.postgres()
            target = make_files(stack)
            stack.launch(f"http://127.0.0.1:{providers.server_port}")
            stack.seed()
            direct(stack)
            depths(stack)
            exclusions(stack)
            availability(stack, target)
            faults(stack, server)
            cancelled_transform(stack, server)
    finally:
        providers.shutdown()
        providers.server_close()


if __name__ == "__main__":
    main()
