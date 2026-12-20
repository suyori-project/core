"""Handle the three external tracker APIs inside the loopback test server."""

import json
import re
from urllib.parse import parse_qsl, urlsplit

from .mal import mal
from .oauth import Authorizations
from .simkl import simkl
from .state import PROVIDERS, Catalog, Reject, Reply, require
from .trakt import trakt


def pairs(encoded):
    values = parse_qsl(encoded, keep_blank_values=True, strict_parsing=True, max_num_fields=32)
    require(len(dict(values)) == len(values))
    return dict(values)


def request_body(handler, provider):
    if handler.command not in ("POST", "PATCH"):
        return {}
    length = int(handler.headers.get("Content-Length", "0"))
    require(0 < length <= 2_000_000, 413)
    raw = handler.rfile.read(length)
    mime = handler.headers.get_content_type()
    if provider == "mal":
        require(mime == "application/x-www-form-urlencoded", 415)
        return pairs(raw.decode("utf-8"))
    require(mime == "application/json", 415)
    body = json.loads(raw)
    require(isinstance(body, dict))
    return body


def write_reply(handler, reply):
    # send_response() calls log_request() and would log a sensitive authorization URL.
    handler.send_response_only(reply.status)
    raw = b"" if reply.status in (204, 302) else json.dumps(reply.body, separators=(",", ":")).encode()
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(raw)))
    for name, value in reply.headers.items():
        handler.send_header(name, value)
    handler.end_headers()
    if raw:
        handler.wfile.write(raw)


def counter_path(path):
    # Do not retain URLs, arbitrary path components, queries, headers or bodies.
    if re.fullmatch(r"/search/[^/]+/[^/]+", path):
        return "/search/{provider}/{id}"
    if re.fullmatch(r"/(shows|movies)/[^/]+", path):
        return "/" + path.split("/")[1] + "/{slug}"
    if re.fullmatch(r"/(?:v1/)?oauth2?/(?:token|authorize)", path):
        return path
    if re.fullmatch(r"/v2/anime/[0-9]+(?:/my_list_status)?", path):
        return path
    if path in {
        "/users/settings",
        "/v2/users/@me",
        "/v2/users/@me/animelist",
        "/v2/anime/ranking",
        "/genres/shows",
    }:
        return path
    if re.fullmatch(
        r"/sync/(activities|last_activities|all-items|ratings|watched|history|watchlist|add-to-list)"
        r"(/(shows|anime|movies|remove))?(/(plantowatch|watching|completed|hold|dropped))?",
        path,
    ):
        return path
    return "/unknown"


class TrackerFixture(Catalog):
    """Keep a single instance for all requests, including across plugin restarts."""

    def __init__(self, callback, app_id, app_secret):
        super().__init__(page_size=2)
        self.auth = Authorizations(callback, app_id, app_secret)
        self.simkl_max_items = 10000
        self.internal_errors = 0

    def dispatch(self, provider, role, profile, method, path, query, data, origin):
        forced = self.consume_fault(provider, profile, method, counter_path(path))
        if forced:
            return forced
        if role == "authorize":
            return self.auth.authorize(provider, profile, query)
        if role == "token":
            return self.auth.token(provider, data)
        if role == "health":
            if provider == "trakt":
                return Reply(body=[{"name": "Drama", "slug": "drama"}])
            if provider == "mal":
                return Reply(body={"data": [{"node": {"id": 1}, "ranking": {"rank": 1}}], "paging": {}})
            return Reply(401, {"error": "unauthorized"})
        if provider == "simkl":
            return simkl(self, profile, method, path, query, data)
        if provider == "trakt":
            return trakt(self, profile, method, path, query, data)
        return mal(self, profile, method, path, query, data, origin)

    def handle(self, handler):
        """Return False for unrelated routes, allowing an existing handler to continue."""
        target = urlsplit(handler.path)
        provider, _, rest = target.path.lstrip("/").partition("/")
        if provider not in PROVIDERS:
            return False
        verb, path = handler.command, "/" + rest
        profile = "anonymous"
        try:
            data = request_body(handler, provider)
            query = pairs(target.query)
            origin = "http://127.0.0.1:" + str(handler.server.server_port)
            with self.lock:
                role, profile = self.auth.identify(provider, verb, path, handler.headers, data)
                reply = self.dispatch(provider, role, profile, verb, path, query, data, origin)
        except Reject as err:
            reply = Reply(err.status, {"error": err.reason})
        except (KeyError, TypeError, ValueError, IndexError, UnicodeError, OverflowError):
            reply = Reply(400, {"error": "invalid_request"})
        except Exception:  # noqa: BLE001
            # A traceback may include a callback, code or bearer. Surface only an error count.
            with self.lock:
                self.internal_errors += 1
            reply = Reply(500, {"error": "fixture_failure"})
        if provider in PROVIDERS:
            with self.lock:
                self.requests[provider, profile, verb, counter_path(path)] += 1
                self.responses[reply.status] += 1
        try:
            write_reply(handler, reply)
        except (BrokenPipeError, ConnectionResetError):
            pass  # A cancelled parallel detail request can close its connection.
        return True
