"""Real subtitle lookups through the independent runner, with a loopback provider API."""

import base64
import secrets

from assets import ffmpeg
from episode_ids import check_ownership
from features import catalog
from metadata import episode_one
from metadata_stack import MetadataStack, providers
from stack import get, rpc, wait_for, write
from subtitle_api import CAPTION, OTHER, RELEASE, SELECTED, STAT, SubtitleAPI, moviehash

PLUGIN = "subtitles_opensubtitles"
CLIENT = {
    "platform": "web",
    "playerEngine": "html5",
    "directContainers": ["webm"],
    "videoCodecs": ["vp9"],
    "audioCodecs": ["opus"],
    "subtitleFormats": ["srt"],
    "hdrProfiles": ["HDR_PROFILE_SDR"],
}
FETCH = "PlaybackService/FetchSubtitle"
RESOLVE = "PlaybackService/ResolvePlayback"
STOP = "PlaybackService/StopPlaybackSession"


class SubtitleStack(MetadataStack):
    def __init__(self, provider):
        super().__init__(provider)
        provider.RequestHandlerClass = SubtitleAPI
        provider.lookups = []
        provider.unavailable = False
        self.runner_plugins += f"""
  - kind: {PLUGIN}
    config: {{api_base_url: "{provider.base}/api/v1", user_agent: "Suyori-Subtitles-Test"}}
    secret_files: {{api_key: "file:///fixture/sub-key"}}
"""
        self.core_plugins += f"""
  - id: {PLUGIN}
    endpoint: http://{self.runner}/plugins/{PLUGIN}
    categories: [subtitles]
    timeout_ms: 5000
    circuit_breaker: {{failure_threshold: 1, cooldown_seconds: 5}}
"""

    def config(self, public, ops):
        return (
            super()
            .config(public, ops)
            .replace("allowed_protocols: [storage_path]", "allowed_protocols: [storage_path, http_direct]")
        )

    def prepare(self, peer):
        self.core_plugins += f"""
  - id: test_catalog
    endpoint: http://{peer}
    categories: [storage, source, indexer]
    timeout_ms: 5000
"""
        write(self.root / "runner/sub-key", secrets.token_hex(24))
        directory = self.root / "runner/media/1399/Path-Marker"
        directory.mkdir(parents=True)
        directory.parent.chmod(0o755)
        directory.chmod(0o755)
        path = directory / SELECTED
        ffmpeg(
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
            "-c:v",
            "libvpx-vp9",
            "-b:v",
            "700k",
            "-threads",
            "2",
            "-g",
            "12",
            "-c:a",
            "libopus",
            path,
        )
        path.chmod(0o644)
        (self.catalog / "mode").write_text("subtitles")
        (self.catalog / "selected.webm").hardlink_to(path)
        self.provider.video = path.read_bytes()
        self.provider.moviehash = moviehash(self.provider.video)
        (self.catalog / "moviehash").write_text(self.provider.moviehash.upper())
        for name in [OTHER, "SIGNAL.S01E02.Second.webm"]:
            (directory / name).hardlink_to(path)
        self.setup()
        [show] = self.search("show", "Harbor Signal")
        first = episode_one(self, show)["episodeRef"]
        assert {(e["provider"], e["value"]) for e in first["externalIds"]} == {
            ("tmdb", "63056"),
            ("tvdb", "3254641"),
        }
        self.restart()
        assert first == episode_one(self, show)["episodeRef"]
        assert (
            self.sql(f"""
            SELECT count(*) FROM episode_id_owners WHERE canonical_episode_id='{first["canonicalEpisodeId"]}'
              AND domain='show' AND scope='provider'
        """)
            == "2"
        )
        return show, first["canonicalEpisodeId"], path


def check_frames(stack, video, caption):
    path = stack.root / "received.webm"
    path.write_bytes(video)
    track = stack.root / "track.srt"
    track.write_bytes(caption)

    def frames(*filters):
        raw = ffmpeg(
            "-ss",
            "1",
            "-i",
            path,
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

    assert frames() != frames("-vf", f"subtitles={track}")


def check_selected(stack, show, episode, video):
    _, profile, access = stack.actors[0]
    _, other, foreign = stack.actors[1]
    request = {"profileId": profile, "canonicalMediaId": show, "canonicalEpisodeId": episode}
    rpc(
        stack.b,
        "ProfileService/UpdatePlaybackPreferences",
        {"profileId": profile, "preferences": {"preferredSubtitleLanguages": ["en"]}},
        access,
    )
    options = rpc(stack.a, "PlaybackService/ListPlaybackOptions", {**request, "client": CLIENT}, access)[
        "options"
    ]
    assert {o["releaseTitle"] for o in options} == {SELECTED, OTHER, STAT, RELEASE}
    assert (stack.catalog / "events").read_text().splitlines() == ["matched video"]
    choice = next(o["optionId"] for o in options if o["releaseTitle"] == SELECTED)
    resolve = {**request, "preferredOptionId": choice, "client": CLIENT}
    rpc(stack.a, RESOLVE, resolve, foreign, "permission_denied")
    assert not stack.provider.lookups
    result = rpc(stack.b, RESOLVE, resolve, access)
    assert result["selectedOptionId"] == choice
    assert stack.provider.lookups == ["episode", "parent", "selected"], stack.provider.lookups
    [track] = result["subtitles"]
    assert track["sourcePluginId"] == PLUGIN and track["format"] == "srt" and "url" not in track
    body = {"trackId": track["trackId"], "sourcePluginId": PLUGIN, "profileId": profile}
    stack.restart()
    rpc(stack.b, FETCH, {**body, "profileId": other}, foreign, "not_found")
    payload = base64.b64decode(rpc(stack.a, FETCH, body, access)["payload"])
    assert payload == CAPTION
    stream = result["primaryStream"]
    status, received = get(stream["streamUrl"])
    assert status == 200 and received == video.read_bytes()
    check_frames(stack, received, payload)
    session = {"profileId": profile, "playbackSessionId": stream["sessionId"]}
    progress = {
        **session,
        **request,
        "positionSeconds": 3.8,
        "durationSeconds": 4,
        "paused": True,
        "idempotencyKey": "chosen-video",
    }
    assert rpc(stack.a, "PlaybackService/ReportPlaybackProgress", progress, access)["autoMarkedWatched"]
    assert rpc(stack.b, STOP, session, access)["released"]
    rpc(stack.a, FETCH, body, access, "not_found")
    print(
        "Episode, parent and selected basename matched after restart. Caption rendering, seeking and cleanup passed"
    )

    check_fallbacks(stack, resolve, options)
    check_outage(stack, resolve, video)


def check_outage(stack, resolve, video):
    _, profile, access = stack.actors[0]
    write(video.with_suffix(".en.vtt"), "WEBVTT\n\n00:00:00.100 --> 00:00:03.800\nLocal caption\n")

    def circuit():
        statuses = rpc(stack.ops_a, "OpsService/ListPluginStatuses", {}, namespace="ops")
        plugin = next(p for p in statuses["plugins"] if p["endpoint"].endswith("/" + PLUGIN))
        return plugin["circuitBreaker"]

    def play(expected):
        result = rpc(stack.a, RESOLVE, resolve, access)
        assert result["selectedOptionId"] == resolve["preferredOptionId"]
        assert {t["sourcePluginId"] for t in result["subtitles"]} == expected
        sidecar = next(t for t in result["subtitles"] if t["sourcePluginId"] == "storage_local")
        body = {"profileId": profile, "trackId": sidecar["trackId"], "sourcePluginId": "storage_local"}
        assert b"Local caption" in base64.b64decode(rpc(stack.b, FETCH, body, access)["payload"])
        stream = result["primaryStream"]
        assert get(stream["streamUrl"], Range="bytes=10-70") == (206, stack.provider.video[10:71])
        session = {"profileId": profile, "playbackSessionId": stream["sessionId"]}
        assert rpc(stack.b, STOP, session, access)["released"]

    stack.provider.unavailable = True
    stack.provider.lookups.clear()
    play({"storage_local"})
    assert circuit() == "CIRCUIT_BREAKER_STATE_OPEN"
    play({"storage_local"})
    assert stack.provider.lookups == ["episode"]
    stack.provider.unavailable = False
    stack.provider.lookups.clear()
    wait_for(lambda: circuit() != "CIRCUIT_BREAKER_STATE_OPEN")
    play({"storage_local", PLUGIN})
    assert circuit() == "CIRCUIT_BREAKER_STATE_CLOSED"
    assert stack.provider.lookups == ["episode", "parent", "selected"]
    assert stack.sql("SELECT COUNT(*) FROM playback_sessions") == "0"
    print("Subtitle outage preserved local captions and playback. The breaker closed on recovery")


def check_fallbacks(stack, resolve, options):
    _, profile, access = stack.actors[0]

    def play(title, kinds):
        stack.provider.lookups.clear()
        choice = next(o["optionId"] for o in options if o["releaseTitle"] == title)
        result = rpc(stack.a, RESOLVE, {**resolve, "preferredOptionId": choice}, access)
        assert result["selectedOptionId"] == choice
        assert stack.provider.lookups == kinds, stack.provider.lookups
        [track] = result["subtitles"]
        assert track["sourcePluginId"] == PLUGIN
        stream = result["primaryStream"]
        assert get(stream["streamUrl"]) == (200, stack.provider.video)
        session = {"profileId": profile, "playbackSessionId": stream["sessionId"]}
        assert rpc(stack.b, STOP, session, access)["released"]

    play(RELEASE, ["episode", "parent", "remote"])
    events = (stack.catalog / "events").read_text().splitlines()
    assert (
        events.count("matched video") == 1 and "released playback" in events and "stat selected" not in events
    )
    play(STAT, ["hash"])
    (stack.catalog / "changed").touch()
    play(STAT, ["episode", "parent", "stat"])
    assert (stack.catalog / "events").read_text().count("stat selected") == 2
    play(OTHER, ["episode", "parent", "other", "title"])
    print("Cached source basename, typed moviehash, changed-file rejection and title fallback passed")


def main():
    check_ownership()
    with providers() as provider, SubtitleStack(provider) as stack, catalog(stack, provider.base) as peer:
        check_selected(stack, *stack.prepare(peer))


if __name__ == "__main__":
    main()
