"""Isolated HTTPS receiver for the published notification plugin."""

import hashlib
import hmac
import json
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path("/receiver")


class Sink(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        tag = hmac.new((ROOT / "key").read_bytes(), body, hashlib.sha256).hexdigest()
        assert hmac.compare_digest(self.headers["X-Suyori-Signature-256"], "sha256=" + tag)
        event = json.loads(body)
        assert self.path == "/alerts"
        assert event["schema_version"] == "suyori.webhook.v1"
        assert self.headers["Idempotency-Key"] == self.headers["X-Suyori-Event-Id"] == event["event_id"]
        assert self.headers["X-Suyori-Event-Type"] == event["event_type"]
        assert not event.get("image_url") and event["target_channel"] == "default"
        assert set(event.get("metadata", {})) <= {"source_plugin_id"}
        assert b"://" not in body and b"choice" not in body and b"Test Pattern" not in body
        assert b"Bearer " not in body and b"profile_id" not in body
        if event["event_type"] == "new_episode_aired":
            assert event["title"] == "New episode aired"
            assert event["body"] == "A new episode is available."
            assert not event.get("metadata")
        code = int((ROOT / "mode").read_text())
        line = f"{event['event_id']} {event['event_type']} {code}\n"
        with (ROOT / "events").open("a") as log:
            log.write(line)
        self.send_response(code)
        if code == 429:
            self.send_header("Retry-After", "4")
        self.send_header("Content-Length", "0")
        self.end_headers()


if __name__ == "__main__":
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(ROOT / "tls.crt", ROOT / "tls.key")
    with ThreadingHTTPServer(("0.0.0.0", 8443), Sink) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        server.serve_forever()
