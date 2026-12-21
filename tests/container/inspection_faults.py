"""Faults after the real worker has inspected a file or granted a preview lease."""

import http.client
import json
import re
import socket
import threading
import time
from contextlib import contextmanager, suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from assets import revoked
from expiry import active
from stack import ENGINE, get, run, wait_for


class Relay(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        # Never persist or log the source, worker response or request headers.
        upstream = http.client.HTTPConnection(self.server.worker, timeout=30)
        try:
            headers = {
                key: value
                for key, value in self.headers.items()
                if key.lower() in ("content-type", "connect-protocol-version")
            }
            request = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            upstream.request("POST", self.path, request, headers)
            reply = upstream.getresponse()
            data = reply.read()
            if reply.status == 200:
                data = self.fault(self.path.split("/")[-1], data)
            with suppress(BrokenPipeError, ConnectionResetError):
                self.send_response(reply.status)
                self.send_header("Content-Type", reply.getheader("Content-Type"))
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
        except OSError:
            self.send_error(503)
        finally:
            upstream.close()

    def fault(self, method, data):
        mode = self.server.mode
        if mode == "disabled" and method == "GetTransformCapabilities":
            # Mask TransformCapabilities fields 9 and 10 in the unary proto.
            for flag in (b"\x48\x01", b"\x50\x01"):
                assert data.count(flag) == 1
                data = data.replace(flag, flag[:1] + b"\x00")
            self.server.changed.set()
        if mode == "invalid" and method == "GenerateTrickplay":
            assert b"http://" in data
            self.server.changed.set()
            return data.replace(b"http://", b"file://", 1)
        if method == mode:
            if method == "StartTransformSession":
                prefix = f"http://{self.server.worker}/sessions/".encode()
                match = re.search(re.escape(prefix) + rb"[A-Za-z0-9_/-]+/stream\.(mp4|mkv|webm)", data)
                if match:
                    self.server.media = match.group().decode()
            self.server.changed.set()
            self.server.release.wait(12)
        return data


@contextmanager
def relay(stack):
    with ThreadingHTTPServer(("127.0.0.1", 0), Relay) as server:
        stack.relay = f"127.0.0.1:{server.server_port}"
        server.worker = stack.worker
        server.mode = ""
        server.release = threading.Event()
        server.changed = threading.Event()
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield server
        finally:
            server.release.set()
            server.shutdown()


def faults(stack, server):
    actor = 1
    body = {**stack.request(actor), "preferredOptionId": stack.pick(actor)["optionId"]}
    for mode in ("disabled", "ProbeMedia", "invalid", "GenerateTrickplay"):
        server.mode = mode
        server.release.clear()
        server.changed.clear()
        before = stack.counts()
        started = time.monotonic()
        try:
            original = stack.call(body, actor=actor)
            assert time.monotonic() - started < 8
            assert server.changed.is_set()
            assert original["primaryStream"]["deliveryMode"] == "DELIVERY_MODE_DIRECT_STREAM"
            if mode == "disabled":
                assert before == stack.counts() and "trickplay" not in original
            if mode == "ProbeMedia":
                assert original["primaryStream"]["audioCodec"] == "aac"
            if mode in ("invalid", "GenerateTrickplay"):
                assert "trickplay" not in original
                assert stack.counts()[1] == before[1] + 1
            stack.stop(original, actor)
        finally:
            server.release.set()
        wait_for(lambda: active(stack) == 0)
    server.mode = ""
    # Force registration to fail after obtaining a valid standalone sheet.
    stack.sql("ALTER TABLE playback_sessions ADD CONSTRAINT reject_playback CHECK(false) NOT VALID")
    before = stack.counts()
    try:
        stack.call(body, actor=actor, error="internal")
    finally:
        stack.sql("ALTER TABLE playback_sessions DROP CONSTRAINT reject_playback")
    assert stack.counts()[1] == before[1] + 1
    wait_for(lambda: active(stack) == 0)
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    print("Disabled flags, slow probe, invalid and late sheets and failed playback registration passed")


def cancelled_transform(stack, server):
    """Lose the client after the worker commits but before Core receives the lease."""
    request = stack.request(episode=1, maxBitDepth=8)
    assert not active(stack)
    server.mode = "StartTransformSession"
    server.media = None
    server.release.clear()
    server.changed.clear()
    started = stack.counts()[2]
    client = http.client.HTTPConnection(stack.b, timeout=30)
    try:
        client.request(
            "POST",
            "/suyori.api.v1.PlaybackService/ResolvePlayback",
            json.dumps(request),
            {
                "Content-Type": "application/json",
                "Connect-Protocol-Version": "1",
                "Authorization": f"Bearer {stack.actors[0][2]}",
            },
        )
        assert server.changed.wait(30), "worker did not start"
        assert active(stack) == 1 and stack.counts()[2] == started + 1
        assert server.media and get(server.media, Range="bytes=0-63")[0] == 206
        client.sock.shutdown(socket.SHUT_RDWR)
        client.close()
        # The reply stays blocked while the server handles the disconnect.
        assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    finally:
        client.close()
        server.mode = ""
        server.release.set()

    wait_for(lambda: active(stack) == 0, timeout=10)
    assert stack.sql("SELECT count(*) FROM playback_sessions") == "0"
    revoked([server.media])
    server.media = None
    worker = stack.containers["worker"]
    scratch = "/tmp/suyori-worker-ffmpeg"
    wait_for(lambda: not run(ENGINE, "exec", worker, "find", scratch, "-mindepth", "1", "-print", "-quit"))
    replacement = stack.call(request)
    assert active(stack) == 1 and stack.counts()[2] == started + 2
    stack.stop(replacement)
    wait_for(lambda: active(stack) == 0)
    print("Client disconnect released the late transform, revoked media and restored capacity")
