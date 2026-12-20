"""Real Core replicas, runner, catalog and recommendation adapters with TLS PostgreSQL."""

import secrets
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from run import Providers
from shelves import assert_views, ids, layout, presentation, seed_titles, view
from stack import ENGINE, Stack, get, rpc, run, wait_for, write


class Feed(Providers):
    def do_GET(self):
        server = self.server
        url = urlsplit(self.path)
        if not url.path.startswith("/3/"):
            return super().do_GET()
        params = parse_qs(url.query)
        if params.get("api_key") != [server.key]:
            return self.send_error(403)
        page = int(params.get("page", ["1"])[0])
        server.calls[url.path, page] += 1

        def item(media_type, identifier):
            return {
                "id": identifier,
                "name" if media_type == "tv" else "title": f"Catalog {media_type} {identifier}",
                "media_type": media_type,
                "original_language": "en",
                "origin_country": ["US"],
                "genres": [{"id": 18, "name": "Drama"}],
                "genre_ids": [18],
                "overview": "An independent catalog result.",
                "vote_average": 8.2,
                "status": "Returning Series" if media_type == "tv" else "Released",
            }

        if url.path == "/3/configuration":
            return self.reply({"images": {"secure_base_url": "https://example.invalid/images/"}})
        if url.path.startswith("/3/search/"):
            return self.reply({"page": 1, "total_pages": 1, "results": []})
        if url.path == "/3/trending/tv/day":
            if server.offline:
                return self.send_error(503)
            if server.delay:
                server.entered.set()
                server.release.wait(12)
            results = [item("tv", identifier) for identifier in server.shows[page - 1]]
            # Exclude both a foreign Movie and a Japanese animated series.
            results.extend(
                [
                    item("movie", 101),
                    {
                        **item("tv", 888),
                        "original_language": "ja",
                        "origin_country": ["JP"],
                        "genre_ids": [16],
                    },
                ]
            )
            return self.reply({"page": page, "total_pages": 2, "results": results})
        if url.path in ["/3/movie/101/recommendations", "/3/movie/103/recommendations"]:
            seed = int(url.path.split("/")[3])
            return self.reply({"page": 1, "total_pages": 1, "results": [item("movie", seed + 1000)]})
        _, _, kind, *rest = url.path.split("/")
        if kind in ("tv", "movie") and len(rest) == 1 and rest[0].isdigit():
            return self.reply(item(kind, int(rest[0])))
        return self.send_error(404)


class Discovery(Stack):
    def __init__(self, origin):
        super().__init__()
        self.origin = origin
        self.runner_plugins = f"""
  - kind: metadata_tmdb
    config:
      api_base: "{origin}/3"
      auth_mode: api_key
      language: en-US
    secret_files: {{api_key: "file:///fixture/tmdb"}}
"""
        self.core_plugins = f"""
  - id: metadata_tmdb
    endpoint: http://{self.runner}/plugins/metadata_tmdb
    categories: [metadata, catalog, recommendation]
    timeout_ms: 8000
    circuit_breaker: {{failure_threshold: 4, cooldown_seconds: 5}}
"""

    def config(self, public, ops):
        return (
            super().config(public, ops)
            + """
presentation:
  catalog_files: ["feeds.yaml"]
  smart_view_files: ["views.yaml"]
  shelf_files: ["shelves.yaml"]
"""
        )

    def setup(self, server):
        self.postgres()
        presentation(self)
        write(self.root / "runner" / "tmdb", server.key)
        self.launch(self.origin)
        self.seed()
        seed_titles(self)


def titles(response):
    return [item["metadata"]["titles"][0]["value"] for item in response.get("items", [])]


def check_feeds(stack, server):
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(view, stack, "series", 0, stack.a)
        second = pool.submit(view, stack, "series", 0, stack.b)
        expected = ["Catalog tv 512", "Catalog tv 507", "Catalog tv 509"]
        assert titles(first.result()) == expected
        assert titles(second.result()) == expected
    assert server.calls["/3/trending/tv/day", 1] == server.calls["/3/trending/tv/day", 2] == 1
    assert (
        stack.sql("SELECT count(*) FROM media_external_ids WHERE provider='tmdb' AND external_value='888'")
        == "0"
    )
    a = layout(stack)
    assert set(a) == {"next", "direct", "shows", "films"}
    assert ids(a["next"]) == [stack.second]
    assert titles(a["shows"]) == titles(a["direct"]) == expected
    assert titles(a["films"]) == ["Catalog movie 1101"]
    assert titles(view(stack, "movies", 1)) == ["Catalog movie 1103"]
    assert not ids(view(stack, "movies", 2))
    assert server.calls["/3/movie/103/recommendations", 1] == 1
    assert server.calls["/3/movie/101/recommendations", 1] == 1
    _, profile, access = stack.actors[0]
    response = rpc(
        stack.b,
        "MediaService/SearchMedia",
        {"profileId": profile, "domain": "MEDIA_DOMAIN_SHOW", "page": {"pageSize": 3}},
        access,
    )
    assert titles(response) == expected
    stack.sql(f"UPDATE library_entries SET score_normalized=64 WHERE profile_id='{profile}'")
    assert not ids(view(stack, "movies"))
    print("Two-page catalog, concurrent cold reads, score changes and per-profile recommendations passed")


def check_stale(stack, server):
    server.offline = True
    run(ENGINE, "restart", "-t", "2", stack.containers["a"])
    wait_for(lambda: get(f"http://{stack.a}/readyz")[0] == 200)
    initial = view(stack, "series")
    assert len(ids(initial)) == 3 and not initial.get("degraded")
    assert server.calls["/3/trending/tv/day", 1] == 1

    def expire(age):
        stack.sql(
            f"UPDATE discovery_snapshots SET refreshed_at=NOW()-INTERVAL '{age} seconds' WHERE catalog_id='trending'"
        )

    expire(40)
    stale = view(stack, "series")
    assert stale["degraded"] and ids(stale) == ids(initial)
    wait_for(lambda: server.calls["/3/trending/tv/day", 1] >= 2)

    def refresh_finished():
        return (
            stack.sql(
                "SELECT count(*) FROM infra_leases WHERE lease_key LIKE 'catalog:%' AND expires_at>NOW()"
            )
            == "0"
        )

    wait_for(refresh_finished)
    pulls = server.calls["/3/trending/tv/day", 1]
    assert "direct" not in layout(stack)
    wait_for(lambda: server.calls["/3/trending/tv/day", 1] > pulls)
    wait_for(refresh_finished)
    expire(180)
    expired = view(stack, "series")
    assert expired["degraded"] and not ids(expired)
    # Block the next refresh to prove that a stale read actually returns
    # before the upstream HTTP response and shares the lease across replicas.
    server.shows = [[612], [613]]
    server.delay = True
    server.offline = False
    expire(40)
    pending = view(stack, "series", replica=stack.b)
    assert pending["degraded"] and ids(pending) == ids(initial)
    assert server.entered.wait(5)
    assert ids(view(stack, "series", replica=stack.a)) == ids(initial)
    server.release.set()
    wait_for(lambda: titles(view(stack, "series")) == ["Catalog tv 612", "Catalog tv 613"])
    assert not view(stack, "series", replica=stack.b).get("degraded")
    print("Restart, stale serving, expiry, background revalidation and shared recovery passed")


def main():
    with ThreadingHTTPServer(("127.0.0.1", 0), Feed) as server:
        server.key = secrets.token_urlsafe(28)
        server.shows = [[512, 507], [507, 509]]
        server.offline = server.delay = False
        server.entered = threading.Event()
        server.release = threading.Event()
        server.calls = Counter()
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            with Discovery(f"http://127.0.0.1:{server.server_port}") as stack:
                stack.setup(server)
                assert_views(stack)
                check_feeds(stack, server)
                check_stale(stack, server)
        finally:
            server.release.set()
            server.shutdown()


if __name__ == "__main__":
    main()
