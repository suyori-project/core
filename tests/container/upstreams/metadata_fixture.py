"""Embeddable, loopback-only TMDB v3 and TVDB v4 test provider."""

import base64
import json
import os
import re
import secrets
import threading
from collections import Counter, deque
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

from .provider_routes import DATA, tmdb, tvdb

PROVIDERS = ("tmdb", "tvdb")
MAX_EVENTS = 64


def operation(path):
    if path in ("configuration", "login", "languages"):
        return path
    if "/episodes/" in path or "/season/" in path:
        return "episodes"
    if path.endswith("/recommendations"):
        return "recommendations"
    if path.startswith("trending/") or path.endswith("/popular"):
        return "catalog"
    if path.startswith(("search/remoteid/", "find/")):
        return "find"
    if path.startswith("search"):
        return "search"
    return "detail" if path.startswith(("tv/", "movie/", "series/", "movies/")) else "other"


class MetadataFixture:
    """One state object per test stack. The server never forwards requests."""

    def __init__(self, public_base=None):
        self._keys = {name: secrets.token_urlsafe(32) for name in PROVIDERS}
        self._token = secrets.token_urlsafe(40)
        self._lock = threading.RLock()
        self._faults = {}
        self._events = deque(maxlen=MAX_EVENTS)
        self._counts = {name: Counter() for name in PROVIDERS}
        self._public = public_base.rstrip("/") if public_base else None
        if self._public and not re.fullmatch(r"https?://[a-zA-Z0-9._:-]+", self._public):
            raise ValueError("expected a trusted HTTP origin")

    def write_secrets(self, directory):
        directory = Path(directory)
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        result = {}
        for name, value in self._keys.items():
            dest = directory / name
            fd = os.open(dest, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="ascii") as stream:
                stream.write(value + "\n")
            result[name] = dest
        return result

    def _fault(self, provider, status, count, retry_after):
        if (
            provider not in PROVIDERS
            or status not in (429, 503)
            or type(retry_after) is not int
            or not 1 <= retry_after <= 60
        ):
            raise ValueError("invalid provider, fault, or retry deadline")
        with self._lock:
            self._faults[provider] = (status, count, retry_after)

    def fail_next(self, provider, status=503, count=1, retry_after=1):
        if type(count) is not int or not 1 <= count <= 1000:
            raise ValueError("bounded positive fault count required")
        self._fault(provider, status, count, retry_after)

    def outage(self, provider, status=503, retry_after=1):
        self._fault(provider, status, None, retry_after)

    def recover(self, provider):
        if provider not in PROVIDERS:
            raise ValueError("invalid provider")
        with self._lock:
            self._faults.pop(provider, None)

    def _next_fault(self, provider):
        with self._lock:
            fault = self._faults.get(provider)
            if fault:
                status, remaining, retry = fault
                if remaining == 1:
                    del self._faults[provider]
                elif remaining is not None:
                    self._faults[provider] = (status, remaining - 1, retry)
                return status, retry
        return None

    def _record(self, provider, op, status, params, path):
        # Fixed operation and status keys, bounded numeric fields. No raw URLs,
        # client text, provider IDs, headers, bodies or credentials enter evidence.
        event = {"provider": provider, "operation": op, "status": status}
        for key in ("page", "offset", "limit", "season"):
            if re.fullmatch(r"[0-9]{1,6}", params.get(key, "")):
                event[key] = int(params[key])
        lang = params.get("language") or path.rsplit("/", 1)[-1]
        if lang in ("tr", "en", "eng", "tur", "tr-TR", "en-US", "ja", "jpn", "ja-JP"):
            event["language"] = lang
        with self._lock:
            self._events.append(event)
            counts = self._counts[provider]
            counts["requests"] += 1
            counts[op] += 1
            counts[str(status)] += 1

    def metrics(self):
        with self._lock:
            return {
                "providers": {p: dict(c) for p, c in self._counts.items()},
                "recent": [event.copy() for event in self._events],
            }

    @staticmethod
    def _read_body(request):
        length = request.headers.get("Content-Length", "0")
        if (
            request.headers.get("Transfer-Encoding")
            or not length.isdigit()
            or len(length) > 5
            or int(length) > 8192
        ):
            request.close_connection = True
            raise ValueError("unsupported body")
        payload = json.loads(request.rfile.read(int(length))) if int(length) else {}
        if not isinstance(payload, dict):
            raise TypeError("object required")
        return payload

    @staticmethod
    def _send(request, code, payload, origin, retry=None):
        if isinstance(payload, bytes):
            raw, content_type = payload, "image/png"
        else:
            raw = json.dumps(payload, ensure_ascii=False).replace("@BASE@", origin).encode()
            content_type = "application/json; charset=utf-8"
        # Avoid BaseHTTPRequestHandler.log_request, which includes raw query strings.
        request.send_response_only(code)
        request.send_header("Content-Type", content_type)
        request.send_header("Content-Length", str(len(raw)))
        request.send_header("Cache-Control", "no-store")
        if retry is not None:
            request.send_header("Retry-After", str(retry))
        request.end_headers()
        request.wfile.write(raw)
        return True

    def handle(self, request):
        """Call from do_GET and do_POST. Return False for unrelated routes."""
        parsed = urlsplit(request.path)
        match = re.fullmatch(r"/(3|v4|art)/([^?]*)", parsed.path)
        if not match:
            return False
        host = request.headers.get("Host", "")
        origin = self._public or ("http://" + host if re.fullmatch(r"[A-Za-z0-9._:-]+", host) else "")
        method = request.command
        if match[1] == "art":
            art = re.fullmatch(r"(tmdb|tvdb)/[0-9]+/(poster|backdrop|still)\.png", match[2])
            if art and method == "GET":
                return self._send(request, 200, base64.b64decode(DATA["art"][art[1]]), origin)
            return self._send(request, 404, {}, origin)
        provider = "tmdb" if match[1] == "3" else "tvdb"
        path, params, retry = match[2], {}, None
        op = operation(path)
        login = provider == "tvdb" and path == "login"
        try:
            body = self._read_body(request)
            params = dict(parse_qsl(parsed.query, keep_blank_values=True, max_num_fields=24))
            expected = self._keys["tmdb"] if provider == "tmdb" else self._token
            auth = request.headers.get("Authorization", "")
            if method != ("POST" if login else "GET"):
                status, output = 405, {"error": "unsupported method"}
            elif not (body == {"apikey": self._keys["tvdb"]} if login else auth == "Bearer " + expected):
                status, output = 401, {"status": "failure", "message": "Unauthorized"}
            elif fault := self._next_fault(provider):
                status, delay = fault
                retry = delay if status == 429 else None
                output = {"status": "failure", "message": "Throttled" if retry else "Unavailable"}
            elif login:
                status, output = 200, {"status": "success", "data": {"token": self._token}}
            elif provider == "tmdb":
                status, output = tmdb(path, params)
            else:
                status, output = tvdb(path, params)
        except (TypeError, ValueError):
            status, output = 400, {"status": "failure", "message": "Invalid request"}
        self._record(provider, op, status, params, path)
        return self._send(request, status, output, origin, retry)
