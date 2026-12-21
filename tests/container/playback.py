"""Exercise actual signed storage URLs, the worker and the session lifecycle."""

import base64
import json
from urllib.error import HTTPError

from stack import ENGINE, get, rpc, run, wait_for


def media(stack):
    root = stack.root / "runner" / "media"
    for n, (video, audio) in enumerate([("h264", "aac"), ("h264", "opus"), ("vp9", "opus")], 1):
        path = root / f"test_pattern_101_e{n:02}_240p_{video}_{audio}.mkv"
        run(
            "ffmpeg",
            "-nostdin",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=320x240:rate=12",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440",
            "-t",
            "4",
            "-threads",
            "2",
            "-c:v",
            "libx264" if video == "h264" else "libvpx-vp9",
            "-g",
            "12",
            "-c:a",
            "aac" if audio == "aac" else "libopus",
            str(path),
        )
        path.chmod(0o644)
        sub = path.with_suffix(".en.vtt")
        sub.write_text("WEBVTT\n\n00:00:00.100 --> 00:00:03.800\nVerified caption\n")
        sub.chmod(0o644)


def check_decode(stack, url, caption, *, fragmented=False):
    status, prefix = get(url, Range="bytes=0-11999")
    assert status == 206 and len(prefix) == 12_000
    assert prefix[4:8] == b"ftyp"
    if fragmented:
        assert prefix.index(b"moof") < prefix.index(b"mdat")
    else:
        # A player can seek across the whole clip with just the first range.
        index = run(
            "ffprobe",
            "-v",
            "quiet",
            "-f",
            "mov",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=duration,nb_frames",
            "-of",
            "json",
            "pipe:0",
            stdin=prefix,
        )
        video = json.loads(index)["streams"][0]
        assert int(video["nb_frames"]) == 4 * 12
        assert abs(float(video["duration"]) - 4) < 0.1
    status, data = get(url)
    assert status == 200 and data.startswith(prefix) and len(data) > len(prefix)
    status, chunk = get(url, Range="bytes=500-999")
    assert status == 206 and chunk == data[500:1000]
    target = stack.root / "video.mp4"
    target.write_bytes(data)
    (stack.root / "track.vtt").write_bytes(caption)
    probe = json.loads(run("ffprobe", "-v", "error", "-show_streams", "-of", "json", str(target)))
    assert [s["codec_name"] for s in probe["streams"][:2]] == ["h264", "aac"]

    def frames(*filters):
        raw = run(
            "ffmpeg",
            "-nostdin",
            "-loglevel",
            "error",
            "-ss",
            "1",
            "-i",
            str(target),
            "-an",
            *filters,
            "-frames:v",
            "3",
            "-pix_fmt",
            "rgb24",
            "-f",
            "rawvideo",
            "-",
        )
        size = 320 * 240 * 3
        assert len(raw) == 3 * size and raw[:size] != raw[size : 2 * size] and max(raw) > 120
        return raw

    assert frames() != frames("-vf", f"subtitles={stack.root / 'track.vtt'}")


def worker_health(stack, state, *, previous=None):
    """Read both replicas without routing a playback request to either."""
    observations = {}
    for address in (stack.ops_a, stack.ops_b):
        entries = rpc(address, "OpsService/ListPluginStatuses", {}, namespace="ops")["plugins"]
        storage = next(p for p in entries if p["endpoint"].endswith("/storage_local"))
        assert storage["health"] == "HEALTH_STATE_HEALTHY"
        worker = next(p for p in entries if p["endpoint"] == f"http://{stack.worker}")
        if worker["health"] != f"HEALTH_STATE_{state}":
            return None
        observations[address] = storage["totalRequests"], worker["lastCheckedAt"]
        if previous:
            count, checked_at = previous[address]
            assert count == storage["totalRequests"], "idle worker checks polled storage"
            assert checked_at != worker["lastCheckedAt"], "failed probe left the old timestamp in Ops"
    return observations


def playback(stack):
    _, profile, access = stack.actors[0]
    _, other, other_access = stack.actors[1]
    client = {
        "platform": "web",
        "playerEngine": "html5",
        "directContainers": ["mp4"],
        "videoCodecs": ["h264"],
        "audioCodecs": ["aac"],
        "subtitleFormats": ["webvtt"],
        "maxHeight": 1080,
        "hdrProfiles": ["HDR_PROFILE_SDR"],
    }

    def request(n):
        return {
            "profileId": profile,
            "canonicalMediaId": stack.media,
            "canonicalEpisodeId": stack.episodes[n],
            "client": client,
        }

    def resolve(n, error=None):
        return rpc(stack.a, "PlaybackService/ResolvePlayback", request(n), access, error)

    def stop(address, session):
        body = {"profileId": profile, "playbackSessionId": session}
        return rpc(address, "PlaybackService/StopPlaybackSession", body, access).get("released", False)

    def overview():
        return rpc(stack.ops_b, "OpsService/GetSystemOverview", {}, namespace="ops")

    def active():
        response = rpc(
            stack.worker, "PlaybackTransformPluginService/GetTransformCapabilities", {}, namespace="plugin"
        )
        return response["capabilities"].get("activeSessions", 0)

    for n, expected in enumerate(["LOSSLESS_REMUX", "AUDIO_TRANSCODE", "VIDEO_TRANSCODE"]):
        result = resolve(n)
        trace = result["trace"]
        mode = "DELIVERY_MODE_" + expected
        stream = result["primaryStream"]
        session, url = stream["sessionId"], stream["streamUrl"]
        assert stream["deliveryMode"] == mode == trace["selectedMode"]
        assert stream["container"] == "mp4" and stream["height"] == 240
        assert trace["transformWorkerPluginId"] == "worker_ffmpeg"
        assert result["segments"][0]["kind"] == "MEDIA_SEGMENT_KIND_INTRO"
        assert result["segments"][0]["endSeconds"] == 1.2
        assert active() == 1 and int(overview()["activePlaybackSessions"]) == 1
        if n == 0:
            resolve(n, "failed_precondition")  # policy capacity, worker still has free slots
            assert active() == 1
            run(ENGINE, "restart", stack.containers["a"])
            wait_for(lambda: get(f"http://{stack.a}/readyz")[0] == 200)
        track = result["subtitles"][0]
        body = {"trackId": track["trackId"], "sourcePluginId": track["sourcePluginId"], "profileId": profile}
        subtitle = rpc(stack.b, "PlaybackService/FetchSubtitle", body, access)
        caption = base64.b64decode(subtitle["payload"])
        assert b"Verified caption" in caption
        rpc(stack.b, "PlaybackService/FetchSubtitle", {**body, "profileId": other}, other_access, "not_found")
        check_decode(stack, url, caption)
        progress = {
            **request(n),
            "playbackSessionId": session,
            "positionSeconds": 3.8,
            "durationSeconds": 4,
            "paused": True,
            "idempotencyKey": f"progress-{n}",
        }
        del progress["client"]
        assert rpc(stack.b, "PlaybackService/ReportPlaybackProgress", progress, access)["autoMarkedWatched"]
        assert not rpc(stack.a, "PlaybackService/ReportPlaybackProgress", progress, access).get(
            "autoMarkedWatched"
        )
        assert (
            stack.sql(
                f"SELECT completed FROM watched_episodes WHERE canonical_episode_id='{stack.episodes[n]}'"
            )
            == "t"
        )
        assert (
            stack.sql(f"SELECT selected_mode FROM playback_traces WHERE trace_id='{trace['traceId']}'")
            == expected.lower()
        )
        decisions = stack.sql("SELECT decisions_json FROM playback_traces")
        assert "http" not in decisions and "sig=" not in decisions and "sessions/" not in decisions
        rpc(
            stack.b,
            "PlaybackService/StopPlaybackSession",
            {"profileId": profile, "playbackSessionId": session},
            other_access,
            "permission_denied",
        )
        assert stop(stack.b, session)
        assert not stop(stack.a, session)
        assert active() == 0 and stack.sql("SELECT COUNT(*) FROM playback_sessions") == "0"
        rpc(stack.a, "PlaybackService/FetchSubtitle", body, access, "not_found")
        try:
            get(url)
        except HTTPError as exc:
            assert exc.code in [403, 404, 410]
        else:
            raise AssertionError("stopped transform still served media")
        print(
            f"{expected}: indexed MP4, seek, captions, skip, trace, progress, revocation passed", flush=True
        )

        # Ask for fragments explicitly over the same public RPC and keep the
        # same codec limits. The resulting layout must still be playable.
        fragmented = rpc(
            stack.a,
            "PlaybackService/ResolvePlayback",
            {**request(n), "client": {**client, "directContainers": ["fmp4"]}},
            access,
        )["primaryStream"]
        try:
            assert fragmented["deliveryMode"] == mode
            assert fragmented["container"] == "mp4"
            check_decode(stack, fragmented["streamUrl"], caption, fragmented=True)
        finally:
            assert stop(stack.b, fragmented["sessionId"])
        assert active() == 0 and stack.sql("SELECT COUNT(*) FROM playback_sessions") == "0"
        print(f"{expected}: explicit fMP4 playback and release passed", flush=True)

    before = worker_health(stack, "HEALTHY")
    assert before
    run(ENGINE, "stop", "--time", "2", stack.containers["worker"])
    wait_for(lambda: worker_health(stack, "UNHEALTHY", previous=before), timeout=20)
    print("Both idle replicas detected worker loss without extra storage probes", flush=True)
    for _ in range(2):
        resolve(0, "failed_precondition")
    statuses = rpc(stack.ops_a, "OpsService/ListPluginStatuses", {}, namespace="ops")
    worker = next(p for p in statuses["plugins"] if p["endpoint"] == f"http://{stack.worker}")
    assert worker["circuitBreaker"] == "CIRCUIT_BREAKER_STATE_OPEN"
    direct = rpc(
        stack.a,
        "PlaybackService/ResolvePlayback",
        {
            **request(0),
            "client": {**client, "directContainers": ["mkv"]},
        },
        access,
    )["primaryStream"]
    assert direct["deliveryMode"] == "DELIVERY_MODE_DIRECT_STREAM"
    assert get(direct["streamUrl"], Range="bytes=0-3") == (206, bytes.fromhex("1a45dfa3"))
    assert stop(stack.b, direct["sessionId"])
    run(ENGINE, "start", stack.containers["worker"])
    wait_for(lambda: get(f"http://{stack.worker}/healthz")[0] == 200)
    wait_for(lambda: worker_health(stack, "HEALTHY"), timeout=20)
    print("Both idle replicas observed worker recovery before playback", flush=True)
    session = resolve(0)["primaryStream"]["sessionId"]
    assert stop(stack.b, session) and active() == 0
    statuses = rpc(stack.ops_a, "OpsService/ListPluginStatuses", {}, namespace="ops")
    assert "CIRCUIT_BREAKER_STATE_OPEN" not in json.dumps(statuses)
    worker = next(p for p in statuses["plugins"] if stack.worker in p["endpoint"])
    assert worker["health"] == "HEALTH_STATE_HEALTHY"
    print("Worker outage, circuit breaker, direct fallback, recovery and final cleanup passed", flush=True)
