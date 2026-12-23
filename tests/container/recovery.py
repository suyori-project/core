"""Playback retries, prewarm and asynchronous source ownership across processes."""

import http.client
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

from assets import ffmpeg, inspect_assets, revoked
from features import CLIENT, SERVICE, PolicyStack, policy_stack
from stack import ENGINE, get, rpc, run, wait_for


class Recovery(PolicyStack):
    def config(self, public, ops):
        base = super().config(public, ops)
        return base.replace("cached_only:", "discovery_cache_ttl_seconds: 0, cached_only:").replace(
            "categories: [indexer,source]",
            "categories: [indexer,source]\n    circuit_breaker: {failure_threshold: 20, cooldown_seconds: 5}",
        )

    def restart(self, name):
        run(ENGINE, "restart", "-t", "3", self.containers[name])
        wait_for(lambda: get(f"http://{getattr(self, name)}/readyz")[0] == 200)

    def body(self, actor=2, **extra):
        return {
            "profileId": self.actors[actor][1],
            "canonicalMediaId": self.media,
            "canonicalEpisodeId": self.episodes[0],
            "client": CLIENT,
            **extra,
        }

    def call(self, body, actor=2, method="ResolvePlayback", server=None, error=None):
        return rpc(server or self.b, SERVICE + method, body, self.actors[actor][2], error)

    def failure(self, actor, sid, **extra):
        return {
            "profileId": self.actors[actor][1],
            "playbackSessionId": sid,
            "reason": "PLAYBACK_FAILURE_REASON_DECODE",
            **extra,
        }

    def empty(self):
        return self.sql("SELECT count(*) FROM playback_sessions") == "0"

    @contextmanager
    def flag(self, name):
        path = self.catalog / name
        path.touch()
        try:
            yield
        finally:
            path.unlink()

    def together(self, body, actor=2, method="ResolvePlayback"):
        with ThreadPoolExecutor(2) as pool:
            return list(pool.map(lambda addr: self.call(body, actor, method, addr), [self.a, self.b]))

    def decode(self, result, filename):
        stream = result["primaryStream"]
        assert stream["streamUrl"].startswith(f"http://{self.media_relay}/media/streams/v1.")
        assert filename not in stream["streamUrl"] and not stream.get("requiredHeaders")
        received = self.root / "received.mp4"
        status, content = get(stream["streamUrl"])
        assert status == 200 and content == (self.root / filename).read_bytes()
        received.write_bytes(content)
        frames = ffmpeg("-ss", "1", "-i", received, "-frames:v", "2", "-threads:v", "1",
                        "-f", "rawvideo", "-pix_fmt", "rgb24", "-")
        n = 320 * 240 * 3
        assert len(frames) == n * 2 and frames[:n] != frames[n:] and any(frames)
        return stream["sessionId"]


def failover(stack, font):
    report = "ReportPlaybackFailure"
    stack.mode("ok")
    first = stack.resolve(1)
    original = first["selectedOptionId"]
    sid = first["primaryStream"]["sessionId"]
    body = stack.failure(1, sid)
    stack.call(body, 2, report, error="permission_denied")
    stack.call(stack.failure(0, sid), 0, report, error="not_found")
    stack.call({**body, "reason": 0}, 1, report, error="invalid_argument")
    assert "released playback" not in stack.events()
    stack.restart("b")
    second = stack.call(body, 1, report)["playback"]
    stack.call(body, 1, report, error="not_found")
    replacement = stack.decode(second, "backup.mp4")
    assert replacement != sid and second["selectedOptionId"] != original
    assert stack.events().count("released playback") == 1
    assert original not in [o["optionId"] for o in second["alternativeOptions"]]
    assert any(step["step"] == "client_failure" and step["candidateId"] == original
               for step in second["trace"]["decisions"])
    assert "client_failure" in stack.sql("SELECT decisions_json FROM playback_traces")
    stack.progress(1, replacement, 30)
    stack.call(stack.failure(1, replacement), 1, report, error="failed_precondition")
    assert stack.empty() and stack.events().count("resolve false") == 1
    excluded = {"excludeOptionIds": [original], "bypassDiscoveryCache": True}
    stack.resolve(1, preferredOptionId=original, error="invalid_argument", **excluded)
    fallback = stack.resolve(1, **excluded)
    assert fallback["selectedOptionId"] == second["selectedOptionId"]
    stack.stop(1, fallback["primaryStream"]["sessionId"])
    local = stack.resolve(0)
    urls = inspect_assets(stack, font, local)
    stack.call(stack.failure(0, local["primaryStream"]["sessionId"]), 0, report, error="failed_precondition")
    revoked(urls)
    assert stack.empty()
    print("Client failure released source and worker, traced rejection, decoded backup and exhausted alternatives", flush=True)


def prewarm(stack):
    for codecs, expected in [(["h264"], "compatible"), (["hevc", "h264"], "primary")]:
        stack.mode("device")
        first = stack.resolve(1, {**CLIENT, "videoCodecs": codecs})
        sid = first["primaryStream"]["sessionId"]
        stack.progress(1, sid, 95, stack.b)
        wait_for(lambda: "reserved" in stack.events())
        assert f"hint {expected}" in stack.events()
        stack.stop(1, sid)
        wait_for(lambda: "released reservation" in stack.events())
    assert stack.empty()
    print("The same two releases prewarmed differently for H.264 and HEVC devices", flush=True)


def request(stack):
    stack.mode("acquire")
    options = stack.call(stack.body(), method="ListPlaybackOptions")["options"]
    option = next(o for o in options if o["availability"].endswith("UNCACHED_DOWNLOAD_REQUIRED"))
    assert option["acquisitionAllowed"]
    return stack.body(preferredOptionId=option["optionId"], acquireUncached=True)


def policy(stack):
    body = request(stack)
    denied = {**body, "profileId": stack.actors[1][1]}
    stack.call(denied, 1, error="permission_denied")
    listing = stack.call(stack.body(1), 1, "ListPlaybackOptions")
    assert all(o["optionId"] != body["preferredOptionId"] for o in listing["options"])
    stack.call(stack.body(acquireUncached=True), error="invalid_argument")
    for flag in ("deny-uncached", "deny-async", "deny-protocol"):
        with stack.flag(flag):
            options = stack.call(stack.body(), method="ListPlaybackOptions")["options"]
            assert not any(o.get("acquisitionAllowed") for o in options)
            stack.call(body, error="failed_precondition")
    stack.mode("acquire")
    owner = stack.actors[2][0]
    with ThreadPoolExecutor(1) as pool:
        with stack.flag("hold-search"):
            starting = pool.submit(stack.call, body, error="permission_denied")
            wait_for(lambda: "search 1" in stack.events())
            stack.sql(f"UPDATE users SET roles=ARRAY['member'] WHERE user_id='{owner}'")
        starting.result()
    stack.sql(f"UPDATE users SET roles=ARRAY['other'] WHERE user_id='{owner}'")
    assert stack.empty() and "created" not in stack.events()
    print("Cached-only, role changes during discovery and either missing capability blocked starts", flush=True)


def assert_pending(result, state):
    assert "primaryStream" not in result and result["acquisitionExpiresAt"]
    assert uuid.UUID(result["acquisitionSessionId"])
    assert result["cacheProgress"]["state"] == "CACHE_STATE_" + state
    assert result["cacheProgress"]["retryAfterSeconds"] == 1
    assert "private-" not in json.dumps(result)


def acquisition(stack):
    body = request(stack)
    queued, replay = stack.together(body)
    assert queued == replay and stack.events().count("start") == 1
    assert_pending(queued, "QUEUED")
    handle = queued["acquisitionSessionId"]
    poll = {**body, "acquireUncached": False, "acquisitionSessionId": handle}
    assert stack.call(poll) == queued and "poll" not in stack.events()
    assert stack.sql("""SELECT count(*) FROM playback_sessions WHERE acquiring
                     AND position('private-source-slot'::bytea in resources_aead)=0""") == "1"
    stack.call(stack.failure(2, handle), method="ReportPlaybackFailure", error="not_found")
    stack.call(poll, 1, error="permission_denied")
    for override in [
        {"client": {**CLIENT, "maxHeight": 720}},
        {"canonicalEpisodeId": stack.episodes[1]},
        {"preferredOptionId": "unknown"},
        {"acquisitionSessionId": str(uuid.uuid4())},
    ]:
        stack.call({**poll, **override}, error="not_found")
    owner = stack.actors[2][0]
    stack.sql(f"UPDATE users SET roles=ARRAY['member'] WHERE user_id='{owner}'")
    stack.call(poll, error="permission_denied")
    stack.call(body, error="permission_denied")
    # Retain the permissive ranking rules but change the authenticated role set.
    stack.sql(f"UPDATE users SET roles=ARRAY['other','guest'] WHERE user_id='{owner}'")
    stack.call(poll, error="permission_denied")
    stack.sql(f"UPDATE users SET roles=ARRAY['other'] WHERE user_id='{owner}'")
    for flag in ("deny-uncached", "deny-async", "deny-protocol"):
        with stack.flag(flag):
            stack.call(poll, error="failed_precondition")
    assert "poll" not in stack.events()
    stack.restart("a")
    stack.restart("b")
    assert stack.call(body) == queued
    # Container restarts can finish before the source's minimum poll delay.
    # An early poll would correctly replay QUEUED without contacting the source.
    time.sleep(queued["cacheProgress"]["retryAfterSeconds"])
    with stack.flag("outage"):
        stack.call(poll, error="unavailable")
    caching, replay = stack.together(poll)
    assert replay == caching and caching["cacheProgress"]["progressPercent"] == 47
    assert_pending(caching, "CACHING")
    time.sleep(caching["cacheProgress"]["retryAfterSeconds"])
    ready, replay = stack.together(poll)
    assert ready == replay == stack.call(body)
    assert "acquisitionSessionId" not in ready and "acquisitionExpiresAt" not in ready
    assert ready["cacheProgress"]["state"] == "CACHE_STATE_READY"
    assert ready["selectedOptionId"] == body["preferredOptionId"] and "private-" not in json.dumps(ready)
    assert ready["alternativeOptions"][0]["availability"].endswith("INSTANT_CACHED")
    sid = stack.decode(ready, "primary.mp4")
    stack.progress(2, sid, 30)
    assert stack.events().count("created") == 1 and stack.events().count("poll") == 3
    stack.stop(2, sid)
    stack.call(poll, error="not_found")
    assert stack.empty() and stack.events().count("released stream") == 1
    assert "released pending" not in stack.events()
    print("One reservation survived concurrent starts, revocation, restart and outage, then 47%, READY, decode and stop", flush=True)


def revoke_during_ready(stack):
    body = request(stack)
    queued = stack.call(body)
    poll = {**body, "acquisitionSessionId": queued["acquisitionSessionId"]}
    time.sleep(queued["cacheProgress"]["retryAfterSeconds"])
    caching = stack.call(poll)
    time.sleep(caching["cacheProgress"]["retryAfterSeconds"])
    owner = stack.actors[2][0]
    with ThreadPoolExecutor(1) as pool:
        with stack.flag("hold"):
            ready = pool.submit(stack.call, poll, error="permission_denied")
            wait_for(lambda: stack.events().count("poll") == 2)
            stack.sql(f"UPDATE users SET roles=ARRAY['member'] WHERE user_id='{owner}'")
        ready.result()
    assert stack.events().count("released stream") == 1 and stack.empty()
    assert "released pending" not in stack.events()
    stack.sql(f"UPDATE users SET roles=ARRAY['other'] WHERE user_id='{owner}'")
    stack.call(poll, error="not_found")
    print("Revocation during the final poll blocked delivery and released the newly opened stream", flush=True)


def disconnect(stack):
    body = request(stack)
    connection = http.client.HTTPConnection(stack.a, timeout=10)
    with stack.flag("hold"):
        try:
            connection.request("POST", "/suyori.api.v1.PlaybackService/ResolvePlayback", json.dumps(body), {
                "Content-Type": "application/json",
                "Connect-Protocol-Version": "1",
                "Authorization": "Bearer " + stack.actors[2][2],
            })
            wait_for(lambda: "start" in stack.events())
        finally:
            connection.close()
    wait_for(lambda: stack.sql("""SELECT count(*) FROM playback_sessions WHERE acquiring
                                AND expires_at < NOW() + INTERVAL '2 minutes'""") == "1")
    queued = stack.call(body)
    assert_pending(queued, "QUEUED")
    assert stack.events().count("start") == 1
    poll = {**body, "acquisitionSessionId": queued["acquisitionSessionId"]}
    time.sleep(queued["cacheProgress"]["retryAfterSeconds"])
    with stack.flag("gone"):
        stack.call(poll, error="not_found")
    stack.call(poll, error="not_found")
    assert stack.empty() and stack.events().count("created") == 1
    assert "expired upstream" in stack.events() and "already released" in stack.events()
    print("Disconnect preserved the original reply and a missing provider slot was never recreated", flush=True)


def cleanup(stack):
    body = request(stack)
    with stack.flag("lose"):
        stack.call(body, error="unavailable")
    stack.restart("b")
    pending = stack.call(body)
    assert stack.events().count("start") == 2 and stack.events().count("created") == 1
    handle = pending["acquisitionSessionId"]
    stop = {"profileId": body["profileId"], "playbackSessionId": handle}
    with stack.flag("release-failure"):
        stack.call(stop, method="StopPlaybackSession", error="unavailable")
        assert not stack.empty()
        stack.call({**body, "acquisitionSessionId": handle}, error="not_found")
    stack.call(stop, method="StopPlaybackSession", server=stack.a)
    wait_for(stack.empty)
    assert stack.events().count("released pending") == 1
    body = request(stack)
    with stack.flag("malformed"):
        stack.call(body, error="unavailable")
        wait_for(lambda: "released pending" in stack.events())
    assert stack.empty()
    body = request(stack)
    queued = stack.call(body)
    time.sleep(queued["cacheProgress"]["retryAfterSeconds"])
    with stack.flag("failed"):
        failed = stack.call({**body, "acquisitionSessionId": queued["acquisitionSessionId"]})
    assert failed["cacheProgress"]["state"] == "CACHE_STATE_FAILED" and "primaryStream" not in failed
    assert stack.empty()
    body = request(stack)
    with stack.flag("short"):
        queued = stack.call(body)
    wait_for(stack.empty, timeout=75)
    stack.call({**body, "acquisitionSessionId": queued["acquisitionSessionId"]}, error="not_found")
    assert stack.events().count("released pending") == 1 and stack.events().count("created") == 1
    print("A lost reply reused the same key, stop retried, malformed and failed reservations closed, expiry reaped", flush=True)


if __name__ == "__main__":
    with policy_stack(Recovery) as (stack, font):
        failover(stack, font)
        prewarm(stack)
        policy(stack)
        acquisition(stack)
        revoke_during_ready(stack)
        disconnect(stack)
        cleanup(stack)
