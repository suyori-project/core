"""Local HTTP metadata providers. No credentials or request URLs are recorded."""

import json
import re
from collections import Counter
from urllib.parse import parse_qs, urlsplit

from .anime_data import ANIDB, anime_xml, artwork, graphql


class AnimeFixture:
    def __init__(self, origin):
        self.origin = origin.rstrip("/")
        self.counts = Counter()
        self.faults = {"anilist": 0, "anidb": 0}

    def handle(self, handler, raw=b""):
        """Return False if the calling HTTP handler should try other routes."""
        url = urlsplit(handler.path)
        path, method = url.path, handler.command
        if not path.startswith("/metadata/"):
            return False

        def reply(status, payload, mime="application/json"):
            body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            handler.send_response(status)
            handler.send_header("Content-Type", mime)
            handler.send_header("Content-Length", str(len(body)))
            if path == "/metadata/anilist/graphql":
                handler.send_header("X-RateLimit-Limit", "90")
                handler.send_header("X-RateLimit-Remaining", "0" if status == 429 else "84")
            if status in (429, 503):
                handler.send_header("Retry-After", "1")
            handler.end_headers()
            handler.wfile.write(body)
            return True

        try:
            art = re.fullmatch(r"/metadata/art/(anilist|anidb)/\d+-(poster|banner|episode-\d+)\.svg", path)
            if art and method == "GET":
                return reply(200, artwork(*art.groups()), "image/svg+xml")
            if path == "/metadata/anilist/graphql" and method == "POST":
                payload = json.loads(raw)
                operation = re.match(r"\s*query\s+(\w+)", payload["query"]).group(1)
                args = payload.get("variables", {})
                if operation not in {
                    "HealthPing",
                    "SearchAnime",
                    "BatchAnimeById",
                    "BatchAnimeByMalId",
                    "AnimeEpisodes",
                    "GetAnimeMedia",
                }:
                    return reply(400, {})
                self.counts[operation] += 1
                if self.faults["anilist"]:
                    return reply(self.faults["anilist"], {"errors": [{"message": "Upstream unavailable"}]})
                return reply(200, {"data": graphql(operation, args, self.origin)})
            if path == "/metadata/anidb/httpapi" and method == "GET":
                args = parse_qs(url.query)
                if (
                    args.get("request") != ["anime"]
                    or not args.get("client")
                    or args.get("protover") != ["1"]
                    or not args.get("clientver")
                ):
                    return reply(400, {})
                self.counts["anidb"] += 1
                status = self.faults["anidb"]
                if status:
                    return reply(status, b'<error code="503">Unavailable</error>', "application/xml")
                row = ANIDB.get(int(args["aid"][0]))
                if not row:
                    return reply(404, b'<error code="330">Not found</error>', "application/xml")
                return reply(200, anime_xml(row), "application/xml")
        except (AssertionError, AttributeError, KeyError, TypeError, ValueError):
            return reply(400, {"error": "invalid fixture request"})
        return False
