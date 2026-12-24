"""End-to-end server-mediated /media/ relay, renewal, active revocation, and worker isolation test."""

import http.client
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.parse import urlsplit

from assets import fixtures, inspect_assets, revoked
from run import Providers
from stack import Stack, get, rpc, wait_for


class UpstreamGate(BaseHTTPRequestHandler):
    """Transparent gate in front of storage_local files to exercise renewal and in-flight revocation."""

    def log_message(self, *_):
        pass

    def _proxy(self):
        gate = self.server
        gate.requests.append(self.path)
        if gate.reject_once_path is None and gate.reject_first:
            gate.reject_once_path = self.path
        if gate.reject_first and self.path == gate.reject_once_path and gate.rejected_403 == 0:
            gate.rejected_403 += 1
            # Ensure storage_local signs a distinct timestamp on the renewal call.
            time.sleep(1.1)
            self.send_response(403)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if gate.transient_503 and gate.sent_503 == 0:
            gate.sent_503 += 1
            self.send_response(503)
            self.send_header("Retry-After", "1")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return

        conn = http.client.HTTPConnection(gate.runner_addr, timeout=15)
        try:
            headers = {}
            if rng := self.headers.get("Range"):
                headers["Range"] = rng
            conn.request(self.command, "/plugins/storage_local" + self.path, headers=headers)
            resp = conn.getresponse()
            body = resp.read()
        finally:
            conn.close()

        self.send_response(resp.status)
        for name in ("Content-Type", "Content-Length", "Content-Range", "Accept-Ranges"):
            if val := resp.getheader(name):
                self.send_header(name, val)
        self.end_headers()
        if self.command == "HEAD":
            return
        if gate.trickle:
            gate.trickle_started.set()
            chunk = max(1, len(body) // 40)
            for offset in range(0, len(body), chunk):
                try:
                    self.wfile.write(body[offset : offset + chunk])
                    self.wfile.flush()
                except OSError:
                    gate.trickle_aborted.set()
                    return
                time.sleep(0.15)
        else:
            gate.served_ok += 1
            self.wfile.write(body)

    def do_HEAD(self):
        self._proxy()

    def do_GET(self):
        self._proxy()


class RelayStack(Stack):
    def __init__(self, gate_addr):
        super().__init__()
        self.gate_addr = gate_addr

    def launch(self, providers):
        # Point storage_local's signed file base URL through our loopback gate so we can
        # prove zero gate/runner URLs leak to clients, trigger HTTP 403 -> RenewRelayGrant,
        # and observe active in-flight stream termination on revocation.
        orig_write = self.root / "runner" / "runner.yaml"
        super().launch(providers)
        assert orig_write.exists()

    def start(self, key, *args):
        if key == "runner":
            cfg = self.root / "runner" / "runner.yaml"
            text = cfg.read_text().replace(
                f"url_base: http://{self.runner}/plugins/storage_local/files",
                f"url_base: http://{self.gate_addr}/files",
            )
            cfg.write_text(text)
            cfg.chmod(0o644)
        super().start(key, *args)


def resolve_grant_timeout_ms(stack, url, expected_kind):
    segment = "streams" if expected_kind == "RELAY_GRANT_KIND_STREAM" else "assets"
    prefix = f"http://{stack.media_relay}/media/{segment}/"
    assert url.startswith(prefix), f"expected {prefix} prefix on {url}"
    ticket = url[len(prefix) :]
    auth_token = (stack.root / "core" / "relay-auth").read_text().strip()
    grant = rpc(
        stack.control_a,
        "RelayControlService/ResolveRelayGrant",
        {
            "ticket": ticket,
            "expectedKind": expected_kind,
            "relayInstanceId": "relay-test-check",
        },
        auth_token,
        namespace="relay",
    )["grant"]
    return int(grant["destinationPolicy"]["upstreamTimeoutMs"])


def main():
    providers = ThreadingHTTPServer(("127.0.0.1", 0), Providers)
    threading.Thread(target=providers.serve_forever, daemon=True).start()
    gate = ThreadingHTTPServer(("127.0.0.1", 0), UpstreamGate)
    gate.requests = []
    gate.reject_first = False
    gate.reject_once_path = None
    gate.rejected_403 = 0
    gate.transient_503 = False
    gate.sent_503 = 0
    gate.served_ok = 0
    gate.trickle = False
    gate.trickle_started = threading.Event()
    gate.trickle_aborted = threading.Event()
    threading.Thread(target=gate.serve_forever, daemon=True).start()
    gate_addr = f"127.0.0.1:{gate.server_port}"
    try:
        with RelayStack(gate_addr) as stack:
            gate.runner_addr = stack.runner
            stack.postgres()
            font = fixtures(stack)
            # Add a direct-playable MP4 + sidecar VTT on episode 2 to exercise direct play + renewal.
            media_dir = stack.root / "runner" / "media"
            mp4_path = media_dir / "test_pattern_101_e02_240p_h264_aac.mp4"
            mp4_bytes = (stack.root / "primary.mp4").read_bytes()
            mp4_path.write_bytes(mp4_bytes)
            mp4_path.chmod(0o644)
            vtt_path = mp4_path.with_suffix(".en.vtt")
            vtt_path.write_text("WEBVTT\n\n00:00:00.100 --> 00:00:03.800\nRelayed sidecar caption\n")
            vtt_path.chmod(0o644)

            stack.launch(f"http://127.0.0.1:{providers.server_port}")
            stack.seed()

            _, profile, access = stack.actors[0]
            relay_prefix = f"http://{stack.media_relay}/media/"

            # 1. Direct play via /media/ relay + transparent 403 upstream renewal + sidecar asset relay.
            direct_client = {
                "platform": "web",
                "playerEngine": "webgpu",
                "directContainers": ["mp4"],
                "videoCodecs": ["h264"],
                "audioCodecs": ["aac"],
                "subtitleFormats": ["webvtt"],
                "maxHeight": 1080,
                "hdrProfiles": ["HDR_PROFILE_SDR"],
                "supportsWebgpu": True,
                "supportsToneMapping": True,
            }
            resolved = rpc(
                stack.a,
                "PlaybackService/ResolvePlayback",
                {
                    "profileId": profile,
                    "canonicalMediaId": stack.media,
                    "canonicalEpisodeId": stack.episodes[1],
                    "client": direct_client,
                },
                access,
            )
            raw_json = json.dumps(resolved)
            assert stack.runner not in raw_json and gate_addr not in raw_json and stack.worker not in raw_json
            stream = resolved["primaryStream"]
            assert stream["deliveryMode"] == "DELIVERY_MODE_DIRECT_STREAM"
            assert stream["streamUrl"].startswith(relay_prefix + "streams/v1.")
            assert not stream.get("requiredHeaders")
            sidecar = next(t for t in resolved["subtitles"] if t["format"] == "vtt")
            assert sidecar["url"].startswith(relay_prefix + "assets/v1.")
            assert (
                resolve_grant_timeout_ms(stack, stream["streamUrl"], "RELAY_GRANT_KIND_STREAM")
                == 15000
            )
            assert (
                resolve_grant_timeout_ms(stack, sidecar["url"], "RELAY_GRANT_KIND_ASSET") == 15000
            )
            status, caption = get(sidecar["url"])
            assert status == 200 and b"Relayed sidecar caption" in caption

            # Force HTTP 403 on the first upstream fetch -> media-relay transparently invokes
            # RenewRelayGrant on Core -> revision bumps to 2 -> client receives 206 bytes seamlessly.
            gate.reject_first = True
            status, chunk = get(stream["streamUrl"], Range="bytes=0-1023")
            assert status == 206 and chunk == mp4_bytes[:1024]
            assert gate.rejected_403 == 1 and gate.served_ok >= 1
            sid = stream["sessionId"]
            assert (
                stack.sql(
                    f"SELECT MAX(revision) FROM relay_grants WHERE session_id='{sid}' AND kind='stream'"
                )
                == "2"
            )
            gate.reject_first = False

            # Transient upstream 503 + Retry-After: 1 must recover cleanly on retry without
            # bumping relay_grants.revision. Pinned media-relay images prior to 503 passthrough
            # surface 502 on the initial attempt; accept 502 or 503 here until the pin advances.
            gate.transient_503 = True
            try:
                get(stream["streamUrl"], Range="bytes=0-1023")
            except HTTPError as exc:
                assert exc.code in (502, 503), f"expected 502/503 on transient 503, got {exc.code}"
                if exc.code == 503:
                    assert exc.headers.get("Retry-After") == "1"
                    assert exc.headers.get("Cache-Control") == "no-store"
                    assert exc.read() == b""
            else:
                raise AssertionError("expected transient 503/502 response before retry")
            assert gate.sent_503 == 1
            gate.transient_503 = False
            status, retry_chunk = get(stream["streamUrl"], Range="bytes=0-1023")
            assert status == 206 and retry_chunk == mp4_bytes[:1024]
            assert (
                stack.sql(
                    f"SELECT MAX(revision) FROM relay_grants WHERE session_id='{sid}' AND kind='stream'"
                )
                == "2"
            ), "transient 503 must not trigger a spurious RenewRelayGrant revision bump"

            # Verify ReportPlaybackProgress actually extends playback_sessions.expires_at on PostgreSQL.
            stack.sql(
                f"UPDATE playback_sessions SET expires_at = NOW() + INTERVAL '5 minutes' WHERE session_id='{sid}'"
            )
            rpc(
                stack.a,
                "PlaybackService/ReportPlaybackProgress",
                {
                    "profileId": profile,
                    "canonicalMediaId": stack.media,
                    "canonicalEpisodeId": stack.episodes[1],
                    "playbackSessionId": sid,
                    "positionSeconds": 1.0,
                    "durationSeconds": 4.0,
                    "idempotencyKey": f"lease-extend-{sid}",
                },
                access,
            )
            assert (
                stack.sql(
                    f"SELECT expires_at > NOW() + INTERVAL '3 hours' FROM playback_sessions WHERE session_id='{sid}'"
                )
                == "t"
            ), "ReportPlaybackProgress failed to extend playback_sessions.expires_at on PostgreSQL"

            # 2. Active in-flight revocation across replicas: start streaming via media-relay
            # (watching Core a), then stop session on Core b -> stream cuts off immediately & 410 Gone.
            gate.trickle = True
            gate.trickle_started.clear()
            gate.trickle_aborted.clear()
            parsed = urlsplit(stream["streamUrl"])
            received_chunks = []

            def read_in_flight():
                conn = http.client.HTTPConnection(parsed.netloc, timeout=15)
                try:
                    conn.request("GET", parsed.path)
                    resp = conn.getresponse()
                    assert resp.status == 200
                    while True:
                        part = resp.read(2048)
                        if not part:
                            break
                        received_chunks.append(part)
                except OSError:
                    pass
                finally:
                    conn.close()

            reader = threading.Thread(target=read_in_flight, daemon=True)
            reader.start()
            assert gate.trickle_started.wait(10), "in-flight stream did not start"
            time.sleep(0.25)
            # Stop on replica B while media-relay watches replica A!
            assert rpc(
                stack.b,
                "PlaybackService/StopPlaybackSession",
                {"profileId": profile, "playbackSessionId": sid},
                access,
            )["released"]
            reader.join(timeout=10)
            assert not reader.is_alive(), "in-flight stream failed to terminate after revocation"
            assert sum(len(c) for c in received_chunks) < len(mp4_bytes)
            gate.trickle = False

            # Subsequent requests on both stream and sidecar asset must fail closed with 410 Gone.
            for revoked_url in (stream["streamUrl"], sidecar["url"]):
                try:
                    get(revoked_url)
                except HTTPError as exc:
                    assert exc.code == 410, f"expected 410 Gone after revocation, got {exc.code}"
                else:
                    raise AssertionError("revoked relay ticket still served content")
            print(
                "Direct /media/ relay, 403 RenewRelayGrant, sidecar relay, and cross-replica in-flight revocation passed",
                flush=True,
            )

            # 3. Transform worker fetches exclusively via media-relay & outputs relayed via /media/.
            transform_client = {
                "platform": "web",
                "playerEngine": "html5",
                "directContainers": ["mp4"],
                "videoCodecs": ["h264"],
                "audioCodecs": ["aac"],
                "subtitleFormats": ["ass", "webvtt"],
                "supportsChapters": True,
                "supportsEmbeddedFonts": True,
                "maxHeight": 1080,
                "hdrProfiles": ["HDR_PROFILE_SDR"],
            }
            remuxed = rpc(
                stack.a,
                "PlaybackService/ResolvePlayback",
                {
                    "profileId": profile,
                    "canonicalMediaId": stack.media,
                    "canonicalEpisodeId": stack.episodes[0],
                    "client": transform_client,
                },
                access,
            )
            remux_json = json.dumps(remuxed)
            assert stack.runner not in remux_json and gate_addr not in remux_json and stack.worker not in remux_json
            urls = inspect_assets(stack, font, remuxed)
            assert all(u.startswith(relay_prefix) for u in urls)
            remux_stream_url = remuxed["primaryStream"]["streamUrl"]
            assert (
                resolve_grant_timeout_ms(stack, remux_stream_url, "RELAY_GRANT_KIND_STREAM")
                == 30000
            )
            for asset_url in urls:
                if asset_url == remux_stream_url:
                    continue
                assert resolve_grant_timeout_ms(stack, asset_url, "RELAY_GRANT_KIND_ASSET") == 30000
            remux_sid = remuxed["primaryStream"]["sessionId"]
            assert rpc(
                stack.b,
                "PlaybackService/StopPlaybackSession",
                {"profileId": profile, "playbackSessionId": remux_sid},
                access,
            )["released"]
            revoked(urls)
            assert int(stack.sql("SELECT count(*) FROM relay_revocations")) >= 2
            assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
            print(
                "Worker-ffmpeg internal relay input, relayed stream/subtitle/font/trickplay assets, and revocation passed",
                flush=True,
            )
    finally:
        gate.shutdown()
        gate.server_close()
        providers.shutdown()
        providers.server_close()


if __name__ == "__main__":
    main()
