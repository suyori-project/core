"""Run from the repository root after building the release Dockerfile."""

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from playback import media, playback
from sessions import check_sessions
from stack import ORIGIN, Stack, rpc, wait_for
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect


class Providers(BaseHTTPRequestHandler):
    """Only external providers are fixtures. Plugin implementations run in the runner."""

    calls = 0
    offline = True

    def log_message(self, *_):
        pass

    def reply(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if not self.path.startswith("/v2/skip-times/102/"):
            return self.send_error(404)
        self.reply(
            {
                "found": True,
                "statusCode": 200,
                "results": [{"skipType": "op", "interval": {"startTime": 0.4, "endTime": 1.2}}],
            }
        )

    def do_POST(self):
        query = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["query"]
        if "HealthPing" in query:
            return self.reply({"data": {"__typename": "Query"}})
        Providers.calls += 1
        if Providers.offline:
            return self.send_error(503)
        self.reply(
            {
                "data": {
                    "Media": {
                        "id": 101,
                        "episodes": 3,
                        "streamingEpisodes": [{"title": f"Episode {n} - Detail {n}"} for n in range(1, 4)],
                    }
                }
            }
        )


def check_titles(stack):
    _, profile, access = stack.actors[0]
    request = {"profileId": profile, "canonicalMediaId": stack.media}
    stale = rpc(stack.a, "MediaService/GetMedia", request, access)
    assert not stale["episodes"][0].get("titles")
    assert stale["episodes"][1]["titles"][0]["value"] == "Existing title"
    Providers.offline = False
    for replica in [stack.a, stack.b]:
        result = rpc(replica, "MediaService/GetMedia", request, access)
        assert [ep["episodeRef"]["canonicalEpisodeId"] for ep in result["episodes"]] == stack.episodes
        assert [ep["titles"][0]["value"] for ep in result["episodes"]] == [
            "Episode 1 - Detail 1",
            "Existing title",
            "Episode 3 - Detail 3",
        ]
    assert Providers.calls == 2
    assert stack.sql("SELECT COUNT(*) FROM canonical_episodes WHERE titles_json <> '[]'") == "3"
    print("Lazy provider titles persisted once without replacing existing titles or IDs", flush=True)


def expect(socket, suffix, revision):
    envelope = json.loads(socket.recv(timeout=3))
    event = envelope["event"]
    assert event["kind"] == "WATCH_TOGETHER_EVENT_KIND_" + suffix
    if revision is not None:
        assert int(event["room"]["revision"]) == revision
        return event["room"]


def check_rooms(stack):
    _, host, access = stack.actors[0]
    _, guest, guest_access = stack.actors[1]
    _, stranger, stranger_access = stack.actors[2]
    service = "WatchTogetherService/"
    rpc(stack.a, service + "GetServerTime", {}, error="unauthenticated")
    clock = rpc(stack.b, service + "GetServerTime", {}, access)
    assert abs(time.time() - datetime.fromisoformat(clock["serverTime"]).timestamp()) < 3

    room = rpc(
        stack.a,
        service + "CreateWatchTogetherRoom",
        {
            "profileId": host,
            "canonicalMediaId": stack.media,
            "canonicalEpisodeId": stack.episodes[0],
        },
        access,
    )["room"]
    room_id = room["roomId"]
    host_body = {"profileId": host, "roomId": room_id}
    guest_body = {"profileId": guest, "roomId": room_id}

    def ws(address, pid, token, origin=ORIGIN):
        return connect(
            f"ws://{address}/ws/watch-together/{room_id}?profile_id={pid}",
            origin=origin,
            additional_headers={"Cookie": f"suyori_session={token}"},
            close_timeout=1,
            open_timeout=3,
        )

    for pid, token, origin, code in [
        (guest, guest_access, ORIGIN, 403),
        (host, guest_access, ORIGIN, 403),
        (host, access, "https://other.example.org", 403),
        (host, "", ORIGIN, 401),
    ]:
        try:
            ws(stack.b, pid, token, origin)
        except InvalidStatus as exc:
            assert exc.response.status_code == code
        else:
            raise AssertionError("disallowed room upgrade accepted")

    with ws(stack.a, host, access) as first:
        expect(first, "SNAPSHOT", 1)
        rpc(stack.b, service + "JoinWatchTogetherRoom", guest_body, guest_access)
        expect(first, "PARTICIPANTS_CHANGED", 2)
        with ws(stack.b, guest, guest_access) as second:
            expect(second, "SNAPSHOT", 2)
            assert stack.sql("SELECT count(*) FROM infra_presence WHERE expires_at>NOW()") == "2"
            sync = {
                **host_body,
                "playing": True,
                "positionSeconds": 1,
                "playbackRate": 1,
                "expectedRevision": "2",
            }
            rpc(
                stack.b,
                service + "SyncWatchTogetherState",
                {**sync, **guest_body},
                guest_access,
                "permission_denied",
            )
            rpc(
                stack.b,
                service + "SyncWatchTogetherState",
                {**sync, "profileId": stranger},
                stranger_access,
                "permission_denied",
            )
            for revision, kind, playing, position in [
                (3, "PLAY", True, 1),
                (4, "SEEK", True, 7),
                (5, "PAUSE", False, 7.5),
            ]:
                sync.update(playing=playing, positionSeconds=position, expectedRevision=str(revision - 1))
                first.send(json.dumps({"sync": sync}))
                state = expect(second, kind, revision)
                assert state == expect(first, kind, revision)
                assert state.get("playing", False) is playing
                assert state["positionSeconds"] == position
            first.send(json.dumps({"sync": sync}))
            expect(first, "SNAPSHOT", 5)
            sync.update(expectedRevision="5", playbackRate=1.25)

            def race(address):
                try:
                    rpc(address, service + "SyncWatchTogetherState", sync, access)
                except AssertionError as exc:
                    assert "failed_precondition" in str(exc)
                    return False
                return True

            with ThreadPoolExecutor(2) as pool:
                assert sum(pool.map(race, [stack.a, stack.b])) == 1
            for socket in [first, second]:
                expect(socket, "RATE_CHANGE", 6)
            rpc(stack.b, service + "LeaveWatchTogetherRoom", guest_body, guest_access)
            expect(second, "ROOM_CLOSED", None)
            expect(first, "PARTICIPANTS_CHANGED", 7)
        rpc(stack.a, service + "LeaveWatchTogetherRoom", host_body, access)
        expect(first, "ROOM_CLOSED", None)
    wait_for(lambda: stack.sql("SELECT count(*) FROM infra_presence") == "0")
    assert stack.sql("SELECT count(*) FROM watch_together_rooms") == "0"
    print(
        "Cross-replica snapshots, play/seek/pause/rate, stale revision, race, isolation and presence cleanup passed",
        flush=True,
    )


def main():
    providers = ThreadingHTTPServer(("127.0.0.1", 0), Providers)
    threading.Thread(target=providers.serve_forever, daemon=True).start()
    try:
        with Stack() as stack:
            stack.postgres()
            media(stack)
            stack.launch(f"http://127.0.0.1:{providers.server_port}")
            stack.rust_integration()
            stack.seed()
            check_titles(stack)
            check_rooms(stack)
            playback(stack)
            check_sessions(stack)
    finally:
        providers.shutdown()
        providers.server_close()


if __name__ == "__main__":
    main()
