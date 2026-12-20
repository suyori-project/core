"""Real Core and runner replicas with four tracker mounts and isolated grants."""

import hashlib
import http.client
import secrets
from urllib.parse import parse_qs, urlsplit

from stack import ENGINE, ORIGIN, get, rpc, run, wait_for, write
from tracker import Provider, TrackerProvider, TrackerStack
from upstreams.fixture import TrackerFixture

START = "ProfileService/StartProfileTrackerOAuth"
FINISH = "ProfileService/CompleteProfileTrackerOAuth"
REDIRECT = ORIGIN + "/callback"
DOMAINS = {"mal": "anime", "simkl": "show, movie", "trakt": "show, movie"}


class Handler(TrackerProvider):
    def do_GET(self):
        if not self.server.rest.handle(self):
            super().do_GET()

    def do_POST(self):
        if not self.server.rest.handle(self):
            super().do_POST()

    def do_PATCH(self):
        assert self.server.rest.handle(self)

    do_DELETE = do_PATCH


def upstreams():
    server = Provider()
    server.RequestHandlerClass = Handler
    server.app_id = secrets.token_hex(16)
    server.rest = TrackerFixture(REDIRECT, server.app_id, server.client_secret)
    server.entry.update(score=70, notes="original")
    for who in ("alice", "bob"):
        server.rest.edit(
            "mal",
            who,
            "anime",
            102,
            status="watching",
            progress=1 if who == "alice" else 2,
            score=7,
            notes="original",
        )
    return server


class Accounts(TrackerStack):
    def __init__(self, provider):
        super().__init__(provider)
        for key in DOMAINS:
            base = f"{provider.base}/{key}"
            self.core_plugins += f"""
  - id: library_{key}
    endpoint: http://{self.runner}/plugins/library_{key}
    categories: [library]
    timeout_ms: 8000
    circuit_breaker: {{failure_threshold: 4, cooldown_seconds: 5}}
"""
            cfg = f"""
      api_base: "{base}"
      oauth_authorize_url: "{base}/oauth/authorize"
      oauth_token_url: "{base}/oauth/token"
"""
            if key == "mal":
                cfg = f"""
      api_base: "{base}/v2"
      oauth_base: "{base}/v1/oauth2"
"""
            if key == "trakt":
                cfg += f'      oauth_redirect_uri: "{REDIRECT}"\n'
            self.runner_plugins += f"""
  - kind: library_{key}
    config:{cfg}
    secret_files:
      client_id: "file:///fixture/client-id"
"""
            if key != "trakt":
                self.runner_plugins += '      client_secret: "file:///fixture/oauth-client"\n'

    def config(self, public, ops):
        config = (
            super().config(public, ops).replace("poll_interval_seconds: 60", "poll_interval_seconds: 3600")
        )
        config += "      conflict_policy: manual_review\n"
        for key, domains in DOMAINS.items():
            config += f"""
    - plugin_id: library_{key}
      sync_role: bidirectional
      domains: [{domains}]
      conflict_policy: manual_review
"""
        return config

    def start_link(self, key, actor):
        _, profile, access = self.actors[actor]
        body = {"profileId": profile, "pluginId": "library_" + key, "redirectUri": REDIRECT}
        result = rpc(self.a, START, body, access)
        assert not {"flowContext", "accessToken", "refreshToken"}.intersection(result)
        url = urlsplit(result["authorizationUrl"])
        assert url.netloc == urlsplit(self.provider.base).netloc and url.scheme == "http"
        assert parse_qs(url.query)["state"] == [result["state"]]
        connection = http.client.HTTPConnection(url.netloc, timeout=5)
        try:
            connection.request(
                "GET", url.path + "?" + url.query, headers={"X-Fixture-Profile": ["alice", "bob"][actor]}
            )
            response = connection.getresponse()
            assert response.status == 302, (key, response.status)
            redirect = urlsplit(response.getheader("Location"))
            assert redirect._replace(query="").geturl() == REDIRECT
            returned = parse_qs(redirect.query)
            assert returned["state"] == [result["state"]]
        finally:
            connection.close()
        return {**body, "code": returned["code"][0], "state": result["state"]}

    def setup(self):
        write(self.root / "runner/client-id", self.provider.app_id)
        self.bootstrap()
        _, alice, access = self.actors[0]
        _, bob, guest = self.actors[1]
        choices = rpc(self.a, "ProfileService/ListProfiles", {}, access)["availableTrackers"]
        assert {t["pluginId"] for t in choices} == {
            "library_anilist",
            "library_mal",
            "library_trakt",
            "library_simkl",
        }
        assert all(t["domains"] and t["displayName"] for t in choices)
        base = {"profileId": alice, "pluginId": "library_mal", "redirectUri": REDIRECT}
        rpc(self.b, START, base, None, "unauthenticated")
        rpc(
            self.b,
            START,
            {**base, "redirectUri": "https://elsewhere.example.org/link"},
            access,
            "invalid_argument",
        )
        rpc(self.b, START, {**base, "pluginId": "storage_local"}, access, "permission_denied")
        requests = [
            (who, self.start_link(key, who))
            for key, who in [("mal", 0), ("mal", 1), ("trakt", 0), ("simkl", 0)]
        ]
        pending = requests[0][1]
        for change in [
            {"state": secrets.token_urlsafe(32)},
            {"redirectUri": ORIGIN + "/other"},
            {"pluginId": "library_simkl"},
        ]:
            rpc(self.b, FINISH, {**pending, **change}, access, "invalid_argument")
        rpc(self.b, FINISH, pending, guest, "permission_denied")
        rpc(self.b, FINISH, {**pending, "profileId": bob}, guest, "invalid_argument")
        digests = [hashlib.sha256(req["state"].encode()).hexdigest() for _, req in requests]
        stored = self.sql(
            "SELECT state FROM tracker_oauth_states WHERE octet_length(flow_nonce)=12 AND octet_length(flow_ciphertext)>=16"
        )
        assert set(stored.splitlines()) == set(digests)
        assert (
            self.sql("SELECT count(*) FROM tracker_oauth_states WHERE octet_length(flow_ciphertext)>16")
            == "3"
        )
        run(ENGINE, "restart", "-t", "3", self.containers["runner"], self.containers["a"])
        for address, path in [(self.runner, "healthz"), (self.a, "readyz")]:
            wait_for(lambda address=address, path=path: get(f"http://{address}/{path}")[0] == 200)

        for who, request in reversed(requests):
            actor = self.actors[who][2]
            link = rpc(self.b, FINISH, request, actor)["link"]
            assert link["pluginId"] == request["pluginId"] and link["accountHandle"]
            rpc(self.a, FINISH, request, actor, "invalid_argument")
        assert self.sql("SELECT count(*) FROM tracker_oauth_states") == "0"
        self.authorize()
        print(
            "Four trackers with overlapping OAuth, wrong bindings, replica restart and rejected replays passed"
        )
        wait_for(
            lambda: (
                self.sql("SELECT count(*) FROM profile_tracker_links WHERE last_synced_at IS NOT NULL") == "5"
            )
        )
        assert self.sql("SELECT count(*) FROM tracker_sync_snapshots") == "3", self.sql(
            "SELECT plugin_id,count(*) FROM tracker_sync_snapshots GROUP BY plugin_id"
        )
        assert self.sql(f"SELECT progress_count FROM library_entries WHERE profile_id='{bob}'") == "2"
        assert self.provider.rest.count("trakt", "POST", "/oauth/token", "alice") == 2
        for name in ["alice", "bob"]:
            assert self.provider.rest.count("mal", "POST", "/v1/oauth2/token", name) == 2
        assert self.provider.rest.internal_errors == 0
        print(
            "Five links, two owners, two domains per watch-history plugin and exactly one rotation per short grant passed"
        )

    def library(self, method, *, actor=0, replica=None, error=None, **args):
        _, profile, access = self.actors[actor]
        return rpc(
            replica or self.a, "LibraryService/" + method, {"profileId": profile, **args}, access, error
        )

    def sync(self, key, **settings):
        return self.library("TriggerLibrarySync", pluginId="library_" + key, **settings)

    def drained(self):
        return self.sql("SELECT count(*) FROM infra_outbox WHERE completed_at IS NULL") == "0"
