"""Real Core, indexer, TLS NNTP, signed bytes and desktop presence."""

import uuid
from datetime import UTC, datetime, timedelta
from urllib.error import HTTPError

from stack import ENGINE, Stack, get, rpc, run, wait_for
from upstreams.session_peers import peers

PLUGIN = "presence_discord"
PUBLIC = "ProfileService/"
PLAYBACK = "PlaybackService/"
CLIENT = {"directContainers": ["mp4"], "videoCodecs": ["h264"], "audioCodecs": ["aac"]}


class ActivityStack(Stack):
    def config(self, public, ops):
        return (
            super().config(public, ops).split("ranking_profiles:")[0]
            + """
ranking_profiles:
  news: {cached_only: false, allowed_protocols: [usenet_nzb]}
delivery_policies:
  direct: {allow_lossless_remux: false, allow_audio_transcode: false, allow_video_transcode: false}
"""
        )

    def profile(self, actor=0, address=None):
        _, pid, access = self.actors[actor]
        profiles = rpc(address or self.a, PUBLIC + "ListProfiles", {}, access)["profiles"]
        return next(row for row in profiles if row["profileId"] == pid)

    def set_presence(self, choice, actor=0, error=None, general=False):
        _, profile, access = self.actors[actor]
        preferences = {"preferredAudioLanguages": ["ja"]}
        if choice is not None:
            preferences["presencePluginId"] = choice
        if general:
            body = {"profileId": profile, "playbackPreferences": preferences}
            method = "UpdateProfile"
        else:
            body = {"profileId": profile, "preferences": preferences}
            method = "UpdatePlaybackPreferences"
        return rpc(self.b, PUBLIC + method, body, access, error)

    def open(self):
        _, profile, access = self.actors[0]
        response = rpc(
            self.a,
            PLAYBACK + "ResolvePlayback",
            {
                "profileId": profile,
                "client": CLIENT,
                "canonicalMediaId": self.media,
                "canonicalEpisodeId": self.episodes[0],
            },
            access,
        )
        assert response["trace"]["selectedSourcePluginId"] == "source_nntp"
        assert response["primaryStream"]["deliveryMode"] == "DELIVERY_MODE_DIRECT_STREAM"
        return response["primaryStream"]

    def progress(self, stream, actor=0, error=None, **overrides):
        _, profile, access = self.actors[actor]
        body = {
            "profileId": profile,
            "playbackSessionId": stream["sessionId"],
            "canonicalMediaId": self.media,
            "canonicalEpisodeId": self.episodes[0],
            "positionSeconds": 0.5,
            "durationSeconds": 3,
            "paused": False,
            "idempotencyKey": str(uuid.uuid4()),
            **overrides,
        }
        return rpc(self.b, PLAYBACK + "ReportPlaybackProgress", body, access, error)

    def stop(self, stream):
        _, profile, access = self.actors[0]
        body = {"profileId": profile, "playbackSessionId": stream["sessionId"]}
        assert rpc(self.a, PLAYBACK + "StopPlaybackSession", body, access)["released"]


def verify_news(stack, stream, feed, news, content):
    assert feed.count("newznab", "download") == feed.count("newznab", "static") == 1
    assert not feed.violations
    assert int(stream["sizeBytes"]) == len(content)
    url = stream["streamUrl"]
    split = len(content) // 3
    status, section = get(url, Range=f"bytes={split - 43}-{split + 81}")
    assert status == 206 and section == content[split - 43 : split + 82]
    status, data = get(url)
    assert status == 200 and data == content and set(news.bodies) == set(news.articles)
    clip = stack.root / "received.mp4"
    clip.write_bytes(data)
    frames = run(
        "ffmpeg",
        "-nostdin",
        "-loglevel",
        "error",
        "-ss",
        "1",
        "-i",
        str(clip),
        "-an",
        "-frames:v",
        "3",
        "-pix_fmt",
        "rgb24",
        "-f",
        "rawvideo",
        "-",
    )
    size = 640 * 360 * 3
    assert len(frames) == size * 3 and frames[:size] != frames[size : 2 * size] and max(frames) > 120
    trace = stack.sql("SELECT decisions_json FROM playback_traces")
    assert all(marker not in trace for marker in ["@example.invalid", "apikey", "sig=", "http:"])
    print(
        "One authenticated NZB download, TLS news, two checked articles, signed Range seek and decoded frames passed"
    )


def check(stack, desktop, feed, news, content):
    profile = stack.actors[0][1]
    assert stack.profile()["availablePresencePluginIds"] == [PLUGIN]
    assert not stack.profile(1).get("availablePresencePluginIds")
    assert not stack.profile()["playbackPreferences"].get("presencePluginId")
    stack.set_presence(PLUGIN, actor=1, error="invalid_argument")
    stack.set_presence("missing", error="invalid_argument")
    rpc(
        stack.b,
        PUBLIC + "UpdatePlaybackPreferences",
        {"profileId": profile, "preferences": {"presencePluginId": PLUGIN}},
        stack.actors[1][2],
        "permission_denied",
    )
    assert feed.count("newznab", "download") == 0
    first = stack.open()
    verify_news(stack, first, feed, news, content)
    stack.progress(first)
    assert stack.sql("SELECT count(*) FROM playback_presence") == "0"
    # Clients replace their displayed profile with each write response.
    # Both update RPCs must return the same choices as ListProfiles.
    enabled = stack.set_presence(PLUGIN)["profile"]
    preserved = stack.set_presence(None, general=True)["profile"]
    for row in (enabled, preserved, stack.profile()):
        assert row["profileId"] == profile
        assert row["playbackPreferences"]["presencePluginId"] == PLUGIN
        assert row["availablePresencePluginIds"] == [PLUGIN]
    foreign = stack.set_presence(None, actor=1)["profile"]
    assert foreign["profileId"] == stack.actors[1][1]
    assert not foreign.get("availablePresencePluginIds")
    print("Both preference writes returned the current owner's live destinations")
    for offset in [-120, 120]:
        stamp = (datetime.now(UTC) + timedelta(seconds=offset)).isoformat()
        stack.progress(first, recordedAt=stamp)
    stack.progress(first, actor=1)
    stack.progress(first, canonicalEpisodeId=stack.episodes[1])
    stack.progress(first, playbackSessionId=str(uuid.uuid4()))
    assert stack.sql("SELECT count(*) FROM playback_presence") == "0"
    assert desktop.events == []
    print("Owner-only opt-in, address binding, preference compatibility and excluded offline progress passed")

    def observe(expected):
        wait_for(lambda: len(desktop.events) >= len(expected))
        assert not desktop.errors and desktop.events == expected
        wait_for(
            lambda: stack.sql("SELECT count(*) FROM playback_presence WHERE delivered_at IS NULL") == "0"
        )

    stack.sql("""
        CREATE FUNCTION refuse_progress() RETURNS trigger LANGUAGE plpgsql AS $abort$
          BEGIN RAISE EXCEPTION 'fixture transaction rejected'; END;
        $abort$;
        CREATE TRIGGER refuse_progress BEFORE UPDATE ON library_entries
          FOR EACH ROW EXECUTE FUNCTION refuse_progress();
    """)
    stack.progress(first, idempotencyKey="first", error="internal")
    assert stack.sql("SELECT count(*) FROM playback_presence") == "0"
    stack.sql("DROP TRIGGER refuse_progress ON library_entries; DROP FUNCTION refuse_progress()")
    stack.progress(first, idempotencyKey="first")
    observe(["watching"])
    stack.progress(first, idempotencyKey="first", paused=True)
    second = stack.open()
    assert desktop.events == ["watching"]
    stack.progress(second, paused=True)
    observe(["watching", "paused"])
    stack.stop(first)
    stack.progress(first)
    assert stack.sql("SELECT session_id FROM playback_presence") == second["sessionId"]
    try:
        get(first["streamUrl"])
    except HTTPError as exc:
        assert exc.code in (403, 404, 410)
    else:
        raise AssertionError("a released news URL remained accessible")
    stack.progress(second)
    observe(["watching", "paused", "watching"])
    cleared = stack.set_presence("", general=True)["profile"]
    assert not cleared["playbackPreferences"].get("presencePluginId")
    assert cleared["availablePresencePluginIds"] == [PLUGIN]
    observe(["watching", "paused", "watching", "clear"])
    assert not stack.profile()["playbackPreferences"].get("presencePluginId")
    print("Playing, paused, resumed, duplicate report, late progress, independent stop and revocation passed")

    stack.set_presence(PLUGIN, general=True)
    stack.progress(second)
    observe(["watching", "paused", "watching", "clear", "watching"])
    stack.stop(second)
    observe(["watching", "paused", "watching", "clear", "watching", "clear"])
    assert stack.sql("SELECT count(*) FROM playback_presence") == "0"
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    print("Cross-replica stop cleared the desktop and released both upstream sessions")


def check_race(stack, desktop):
    desktop.events.clear()
    stream = stack.open()
    desktop.delay = True
    try:
        stack.progress(stream)
        assert desktop.delayed.wait(10)
        # The first replica can revoke consent without waiting for a pending
        # activity response. Its clear must survive that response.
        stack.set_presence("")
        assert stack.sql("SELECT session_id IS NULL AND delivered_at IS NULL FROM playback_presence") == "t"
    finally:
        desktop.delay = False
        desktop.release.set()
    wait_for(lambda: desktop.events == ["watching", "clear"])
    wait_for(lambda: stack.sql("SELECT count(*) FROM playback_presence") == "0")
    stack.set_presence(PLUGIN)
    stack.progress(stream)
    wait_for(lambda: desktop.events == ["watching", "clear", "watching"])
    wait_for(lambda: stack.sql("SELECT delivered_at IS NOT NULL FROM playback_presence") == "t")
    stack.sql("UPDATE playback_presence SET recorded_at=NOW()-interval '91 seconds'")
    wait_for(lambda: desktop.events == ["watching", "clear", "watching", "clear"])
    wait_for(lambda: stack.sql("SELECT count(*) FROM playback_presence") == "0")
    stack.stop(stream)
    print(
        "Revocation beat a delayed reply and missing heartbeats cleared activity without waiting for session expiry"
    )


def check_cleanup(stack, desktop):
    _, profile, access = stack.actors[0]
    desktop.events.clear()
    fresh = stack.open()
    stack.progress(fresh)
    wait_for(lambda: desktop.events == ["watching"])
    stack.sql("UPDATE playback_sessions SET expires_at=NOW()-interval '1 second'")
    stack.progress(fresh, paused=True)
    wait_for(lambda: desktop.events == ["watching", "clear"])
    wait_for(lambda: stack.sql("SELECT count(*) FROM playback_sessions") == "0")
    wait_for(lambda: stack.sql("SELECT count(*) FROM playback_presence") == "0")

    run(ENGINE, "stop", "-t", "1", stack.containers["runner"])
    try:
        offline = stack.profile()
        assert not offline.get("availablePresencePluginIds")
        assert offline["playbackPreferences"]["presencePluginId"] == PLUGIN
        for row in (
            stack.set_presence(PLUGIN)["profile"],
            stack.set_presence(None, general=True)["profile"],
            stack.profile(),
        ):
            assert not row.get("availablePresencePluginIds")
            assert row["playbackPreferences"]["presencePluginId"] == PLUGIN
        stack.set_presence("")
        stack.set_presence(PLUGIN, error="invalid_argument")
    finally:
        run(ENGINE, "start", stack.containers["runner"])
        wait_for(lambda: get(f"http://{stack.runner}/healthz")[0] == 200)
    # Replicas maintain independent circuit breakers after the outage.
    for address in (stack.a, stack.b):
        wait_for(
            lambda address=address: (
                stack.profile(address=address).get("availablePresencePluginIds") == [PLUGIN]
            )
        )
    stack.set_presence(PLUGIN)
    print(
        "Expired progress kept history only, offline settings preserved consent and rejected new selections"
    )

    # No consent may be inherited by a new profile. Removing a non-default
    # owner of a running session must release its source and clear the desktop.
    other = rpc(stack.a, PUBLIC + "CreateProfile", {"name": "New viewer"}, access)["profile"]
    assert not other["playbackPreferences"].get("presencePluginId")
    assert not other.get("availablePresencePluginIds")
    changed = rpc(
        stack.b, PUBLIC + "UpdateProfile", {"profileId": other["profileId"], "makeDefault": True}, access
    )["profile"]
    assert not changed.get("availablePresencePluginIds")
    desktop.events.clear()
    final = stack.open()
    stack.progress(final)
    wait_for(lambda: desktop.events == ["watching"])
    rpc(stack.b, PUBLIC + "DeleteProfile", {"profileId": profile}, access)
    wait_for(lambda: desktop.events == ["watching", "clear"])
    wait_for(lambda: stack.sql("SELECT count(*) FROM playback_presence") == "0")
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0" and not desktop.errors
    print(
        "Creating profiles never copied consent and deleting the sharing profile stopped and cleared activity"
    )


def main():
    with ActivityStack() as stack:
        stack.postgres()
        with peers(stack) as args:
            check(stack, *args)
            check_race(stack, args[0])
            check_cleanup(stack, args[0])


if __name__ == "__main__":
    main()
