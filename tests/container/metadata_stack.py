"""Two real Core replicas, TLS PostgreSQL and the runner. All provider routes stay on loopback."""

import secrets
from pathlib import Path
from urllib.parse import urlsplit

from linking import FINISH, Accounts, Handler, upstreams
from stack import ENGINE, get, rpc, run, wait_for, write
from upstreams.anime_fixture import AnimeFixture
from upstreams.metadata_fixture import MetadataFixture

DATA = Path(__file__).parent / "upstreams"


class MetadataHandler(Handler):
    def do_GET(self):
        if self.server.barrier and urlsplit(self.path).path.startswith("/3/search/"):
            self.server.barrier.wait(10)
        if self.server.metadata.handle(self) or self.server.anime.handle(self):
            return
        super().do_GET()

    def do_POST(self):
        if self.server.metadata.handle(self):
            return
        if self.path == "/graphql":
            self.path = "/metadata/anilist/graphql"
            raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            assert self.server.anime.handle(self, raw)
            return
        super().do_POST()


def providers():
    server = upstreams()
    server.RequestHandlerClass = MetadataHandler
    server.metadata = MetadataFixture()
    server.anime = AnimeFixture(server.base)
    server.barrier = None
    return server


class MetadataStack(Accounts):
    def __init__(self, provider):
        super().__init__(provider)
        base = provider.base
        self.runner_plugins += f"""
  - kind: metadata_tmdb
    config: {{api_base: "{base}/3", auth_mode: bearer, image_base: "{base}/art", language: en-US}}
    secret_files: {{api_key: "file:///fixture/tmdb"}}
  - kind: metadata_tvdb
    config: {{api_base: "{base}/v4", timeout_ms: 4000}}
    secret_files: {{api_key: "file:///fixture/tvdb"}}
  - kind: mapping_ids
    config: {{dataset_paths: ["/fixture/mappings.json"]}}
  - kind: metadata_anidb
    config:
      base_url: "{base}/metadata/anidb/httpapi"
      image_base_url: "{base}/metadata/art/anidb/"
      min_interval_ms: 2000
      ban_cooldown_secs: 1
    secret_files: {{client_name: "file:///fixture/anidb"}}
"""
        for pid, category in [
            ("metadata_tmdb", "metadata, catalog, recommendation"),
            ("metadata_tvdb", "metadata"),
            ("metadata_anidb", "metadata"),
            ("mapping_ids", "mapping"),
        ]:
            self.core_plugins += f"""
  - id: {pid}
    endpoint: http://{self.runner}/plugins/{pid}
    categories: [{category}]
    timeout_ms: 12000
    circuit_breaker: {{failure_threshold: 5, cooldown_seconds: 5}}
"""

    def config(self, public, ops):
        return (
            super().config(public, ops)
            + """
metadata:
  domain_precedence:
    anime:
      numbering: [metadata_anilist]
      titles: [metadata_anilist]
      synopses: [metadata_anidb]
      episodes: [metadata_anidb, metadata_anilist]
      relations: [metadata_anilist, metadata_anidb]
      artwork: [metadata_anilist]
    show:
      titles: [metadata_tvdb, metadata_tmdb]
      synopses: [metadata_tmdb, metadata_tvdb]
      episodes: [metadata_tvdb, metadata_tmdb]
      artwork: [metadata_tmdb, metadata_tvdb]
    movie:
      titles: [metadata_tmdb, metadata_tvdb]
      synopses: [metadata_tvdb, metadata_tmdb]
      artwork: [metadata_tvdb, metadata_tmdb]
"""
        )

    def setup(self):
        root = self.root / "runner"
        write(root / "mappings.json", (DATA / "mappings.json").read_text())
        write(root / "anidb", "test" + secrets.token_hex(4))
        write(root / "client-id", self.provider.app_id)
        # Read-only mount beneath Stack's private temporary directory.
        for path in self.provider.metadata.write_secrets(root).values():
            path.chmod(0o644)
        self.bootstrap()
        # Keep the test sessions and remove the base playback seed. Every new
        # title and alias in this suite must come from a real adapter response.
        self.sql(f"DELETE FROM canonical_media WHERE canonical_id='{self.media}'")

    def connect(self, key):
        req = self.start_link(key, 0)
        rpc(self.b, FINISH, req, self.actors[0][2])
        wait_for(
            lambda: (
                self.sql(
                    f"SELECT count(*) FROM profile_tracker_links WHERE plugin_id='library_{key}' AND last_synced_at IS NOT NULL"
                )
                == "1"
            )
        )

    def search(self, domain, title, address=None, error=None):
        _, profile, bearer = self.actors[0]
        result = rpc(
            address or self.a,
            "MediaService/SearchMedia",
            {"profileId": profile, "domain": "MEDIA_DOMAIN_" + domain.upper(), "query": title},
            bearer,
            error,
        )
        if error:
            return []
        rows = result.get("items", [])
        assert all(item["metadata"]["domain"] == "MEDIA_DOMAIN_" + domain.upper() for item in rows)
        return [item["ref"]["canonicalId"] for item in rows]

    def detail(self, cid):
        _, profile, access = self.actors[0]
        return rpc(self.b, "MediaService/GetMedia", {"profileId": profile, "canonicalMediaId": cid}, access)

    def restart(self):
        run(ENGINE, "restart", "-t", "3", self.containers["a"], self.containers["b"])
        for addr in [self.a, self.b]:
            wait_for(lambda addr=addr: get(f"http://{addr}/readyz")[0] == 200)

    def row(self, cid):
        return self.sql(f"""SELECT primary_title,synopses_json->0->>'value',artwork_json->0->>'source_plugin_id'
                             FROM canonical_media WHERE canonical_id='{cid}'""").split("|")

    def aliases(self, cid):
        return self.sql(
            f"SELECT string_agg(provider,',' ORDER BY provider) FROM media_external_ids WHERE canonical_id='{cid}'"
        )
