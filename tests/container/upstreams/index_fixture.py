"""Test-only Prowlarr, Torznab and Newznab responses for a loopback HTTP server."""

import json
import secrets
import threading
from collections import Counter, defaultdict, deque
from pathlib import Path
from urllib.parse import parse_qs, unquote_to_bytes, urlsplit

from .index_query import one, parse_search
from .index_rows import CAPS, MAGNET, Media, feed, normalized_id

PROVIDERS = ("prowlarr", "torznab", "newznab")


def create_keys(directory):
    """Generate different synthetic keys in a private test directory, never in argv."""
    path = Path(directory)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name in PROVIDERS:
        file = path / (name + "_key")
        with file.open("x") as stream:
            file.chmod(0o600)
            stream.write(secrets.token_hex(24) + "\n")


class IndexFixture:
    """Call handle(request) before any logging. Never log raw URL strings or HTTP headers."""

    def __init__(
        self,
        key_dir,
        base_url="http://127.0.0.1:4000/gateway",
        *,
        defaults=True,
        rogue_titles=True,
        rogue_ids=False,
    ):
        self.base = base_url.rstrip("/")
        parsed = urlsplit(self.base)
        if (
            parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
            or parsed.scheme != "http"
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("expected an HTTP loopback URL")
        self.prefix = parsed.path
        self._keys = {p: (Path(key_dir) / (p + "_key")).read_text().strip() for p in PROVIDERS}
        if not all(self._keys.values()):
            raise ValueError("empty key")
        self.rogue_titles = rogue_titles
        self.rogue_ids = rogue_ids
        self.media = []
        self.rows = {}
        self._owners = {}
        self._pending = defaultdict(deque)
        self._outages = set()
        self._lock = threading.RLock()
        self._counts = {p: Counter() for p in PROVIDERS}
        self.searches = {p: [] for p in PROVIDERS}
        self.violations = []
        if defaults:
            self.register("show", "Example Series", {"tvdb": 1234, "imdb": "tt0004154"}, 1, 5)
            self.register("movie", "Example Feature", {"tmdb": 11})
            self.register("anime", "Example Animation", {"mal": 52991, "anilist": 154587}, 1, 2)

    def register(self, domain, title, ids, season=None, episode=None):
        """Register a neutral test title, identifiers and optional episode coordinates."""
        if domain not in {"movie", "show", "anime"} or not title or not ids:
            raise ValueError("expected domain, title and IDs")
        if domain == "movie" and (season is not None or episode is not None):
            raise ValueError("movies do not have episodes")
        keys = {k: normalized_id(k, v) for k, v in ids.items()}
        with self._lock:
            self.media.append(Media(domain, title, keys, season, episode))

    def fail_next(self, provider, operation, status, *, count=1, retry_after=1):
        """Fail a finite number of health/caps/search/download/static calls or any (*) call."""
        if (
            provider not in PROVIDERS
            or operation not in ("health", "caps", "search", "download", "static", "*")
            or status not in (401, 403, 429, 500, 503)
            or count < 1
            or retry_after < 1
        ):
            raise ValueError("unsupported failure")
        with self._lock:
            self._pending[provider, operation].extend([(status, int(retry_after))] * count)

    def offline(self, provider, enabled=True):
        with self._lock:
            if provider not in PROVIDERS:
                raise ValueError("unknown provider")
            if enabled:
                self._outages.add(provider)
            else:
                self._outages.discard(provider)

    def count(self, provider, operation):
        with self._lock:
            return self._counts[provider][operation]

    def stats(self):
        with self._lock:
            return {name: dict(counts) for name, counts in self._counts.items()}

    def expected_payload(self, candidate_id):
        with self._lock:
            row = self.rows[candidate_id]
            return row.content_type, row.payload

    def assert_payload(self, candidate_id, payload, content_type=None):
        expected_type, expected = self.expected_payload(candidate_id)
        if payload != expected or (content_type is not None and content_type != expected_type):
            raise AssertionError("unexpected release payload")

    def assert_clean(self, *objects):
        """Verify all observed credentials and ensure candidate responses omit key material."""
        with self._lock:
            if self.violations:
                raise AssertionError("upstream protocol violations: " + ", ".join(self.violations))
        for obj in objects:
            raw = (
                obj if isinstance(obj, bytes) else (obj if isinstance(obj, str) else json.dumps(obj)).encode()
            )
            decoded = unquote_to_bytes(raw)
            if any(key.encode() in decoded for key in self._keys.values()) or b"apikey=" in decoded.lower():
                raise AssertionError("credential in response")

    def _resolve(self, path, q):
        if path == "/api/v1/health":
            return "prowlarr", "health", ""
        if path == "/api/v1/search":
            return "prowlarr", "search", ""
        if path in ("/1/api", "/2/api"):
            p = "torznab" if path[1] == "1" else "newznab"
            t = one(q, "t")
            if t == "get" and p == "newznab":
                return p, "download", one(q, "id")
            return p, "caps" if t == "caps" else "search", ""
        if path in ("/1/download", "/2/download"):
            uid = one(q, "link")
            if uid in self.rows and self.rows[uid].index == int(path[1]):
                return self._owners[uid], "download", uid
        if path.startswith("/files/"):
            uid, _, ext = path.removeprefix("/files/").partition(".")
            if uid in self.rows and self.rows[uid].suffix == ext:
                return self._owners[uid], "static", uid
        raise ValueError("unknown gateway path")

    def _valid_auth(self, p, op, headers, q):
        provided = headers.get_all("X-Api-Key", [])
        values = [v for k, vs in q.items() if k.lower() == "apikey" for v in vs]
        other = [v for k, v in headers.items() if k.lower() != "x-api-key"]
        other.extend(v for k, vs in q.items() if k.lower() != "apikey" for v in vs)
        if any(key in value for key in self._keys.values() for value in other):
            return False
        if headers.get("Authorization") or headers.get("Cookie"):
            return False
        if op == "static":
            return not (q or provided)
        if p == "prowlarr":
            return provided == [self._keys[p]] and not values
        return not provided and values == [self._keys[p]]

    def _search(self, p, q):
        query = parse_search(p, q)
        self.searches[p].append(query)
        counter = self._counts[p]
        counter["title" if query.title else "id"] += 1
        rows = query.rows(p, self.media, self.rogue_titles if query.title else self.rogue_ids)
        page = rows[query.offset : query.offset + query.limit]
        for row in page:
            self.rows[row.guid] = row
            self._owners[row.guid] = p
            counter["rogue" if row.rogue else "matched"] += 1
        key = self._keys[p]
        if p == "prowlarr":
            body = [row.rest(self.base, key) for row in page]
            return 200, "application/json", json.dumps(body).encode(), {}
        return 200, "application/xml", feed(p, page, self.base, key, query.offset, len(rows)), {}

    def _answer(self, path, headers, q):
        p, op, uid = self._resolve(path, q)
        counter = self._counts[p]
        counter[op] += 1
        if not self._valid_auth(p, op, headers, q):
            self.violations.append(p + " " + op + " credential")
            return 401, "application/json", b"{}", {}
        counter["anonymous" if op == "static" else "authenticated"] += 1
        pending = self._pending[p, op] or self._pending[p, "*"]
        if p in self._outages or pending:
            code, seconds = (503, 1) if p in self._outages else pending.popleft()
            counter[str(code)] += 1
            extra = {"Retry-After": str(seconds)} if code == 429 else {}
            return code, "application/json", b"{}", extra
        if op == "health":
            return 200, "application/json", b"[]", {}
        if op == "caps":
            return 200, "application/xml", CAPS, {}
        if op == "search":
            return self._search(p, q)
        row = self.rows.get(uid)
        if not row or self._owners[uid] != p or row.content_type == MAGNET:
            raise ValueError("invalid payload")
        if op == "download":
            if one(q, "t") == "get":
                counter["get"] += 1
            url = f"{self.prefix}/files/{uid}.{row.suffix}"
            return 301, "application/octet-stream", b"", {"Location": url}
        counter["bytes"] += len(row.payload)
        return 200, row.content_type, row.payload, {}

    def handle(self, handler):
        parsed = urlsplit(handler.path)
        if not parsed.path.startswith(self.prefix + "/"):
            return False
        with self._lock:
            try:
                if handler.command != "GET":
                    raise ValueError("expected GET")
                q = parse_qs(parsed.query, keep_blank_values=True, max_num_fields=100)
                code, kind, body, headers = self._answer(parsed.path[len(self.prefix) :], handler.headers, q)
            except (ValueError, TypeError, KeyError):
                self.violations.append("invalid request")
                code, kind, body, headers = 400, "application/json", b"{}", {}
        handler.send_response_only(code)
        handler.send_header("Content-Type", kind)
        handler.send_header("Content-Length", str(len(body)))
        for key, value in headers.items():
            handler.send_header(key, value)
        handler.end_headers()
        handler.wfile.write(body)
        return True
