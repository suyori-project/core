"""Real tracker plugin and OAuth flow against a loopback provider fixture."""

import json
import secrets
import threading
import time
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from run import Providers
from stack import ORIGIN, Stack, rpc, wait_for, write

PLUGIN = "library_anilist"


class TrackerProvider(Providers):
    def do_POST(self):
        source = self.server
        if self.path == "/graphql":
            return super().do_POST()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/token":
            if (
                body.get("code") != source.code
                or body.get("client_secret") != source.client_secret
                or body.get("grant_type") != "authorization_code"
                or body.get("redirect_uri") != ORIGIN + "/callback"
            ):
                return self.send_error(401)
            return self.reply({"access_token": source.access, "expires_in": 3600})

        query = body.get("query", "")
        params = body.get("variables", {})
        if "HealthPing" in query:
            source.probes += 1
            if source.offline:
                return self.send_error(503)
            return self.reply({"data": {"__typename": "Query"}})
        if self.path != "/tracker" or self.headers.get("Authorization") != "Bearer " + source.access:
            return self.send_error(403)
        if source.offline:
            source.failures += 1
            return self.send_error(503)

        def answer(key, value):
            self.reply({"data": {key: value}})

        if "ViewerInfo" in query:
            return answer("Viewer", {"id": source.viewer, "name": f"viewer{source.viewer}", "updatedAt": 101})
        if "MediaListCollection" in query:
            source.poll_times.append(time.monotonic())
            source.polls += 1
            if source.partial:
                return answer("MediaListCollection", {"lists": []})
            entries = [{"repeat": 0, "private": False, **source.entry}] if source.entry else []
            if source.hold_page:
                source.page_started.set()
                source.release_page.wait(timeout=7)
            return answer(
                "MediaListCollection",
                {
                    "hasNextChunk": False,
                    "lists": [{"name": "Watching", "isCustomList": False, "entries": entries}],
                },
            )
        if "SaveMediaListEntry" in query and params["mediaId"] == 101:
            if source.reject:
                source.failures += 1
                return self.reply({"errors": [{"message": "Change rejected", "status": 400}]})
            if source.block:
                source.entered.set()
                source.release.wait(timeout=10)
            source.saved.append(params)
            source.entry = {
                "private": False,
                "repeat": 0,
                **(source.entry or {}),
                **params,
                "id": 987,
                "updatedAt": int(time.time()),
            }
            if "scoreRaw" in params:
                source.entry["score"] = params["scoreRaw"]
            if "customLists" in params:
                source.entry["customLists"] = [
                    {"name": name, "enabled": True} for name in params["customLists"]
                ]
            return answer("SaveMediaListEntry", source.entry)
        if "LookupEntry" in query and params["mediaId"] == 101:
            return answer("MediaList", {"id": 987} if source.entry else None)
        if "DeleteMediaListEntry" in query and params["id"] == 987:
            source.entry = None
            source.deleted += 1
            return answer("DeleteMediaListEntry", {"deleted": True})
        self.send_error(400)


class Provider(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), TrackerProvider)
        self.base = f"http://127.0.0.1:{self.server_port}"
        self.client_secret = secrets.token_urlsafe(36)
        self.code = secrets.token_urlsafe(30)
        self.access = secrets.token_urlsafe(48)
        self.viewer = 9
        self.failures = self.deleted = self.polls = self.probes = 0
        self.poll_times = []
        self.reject = self.offline = self.block = False
        self.entered = threading.Event()
        self.release = threading.Event()
        self.partial = self.hold_page = False
        self.page_started = threading.Event()
        self.release_page = threading.Event()
        self.saved = []
        self.entry = {"id": 987, "mediaId": 101, "progress": 1, "status": "CURRENT", "updatedAt": 101}

    def __enter__(self):
        threading.Thread(target=self.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *args):
        self.release.set()
        self.release_page.set()
        self.shutdown()
        super().__exit__(*args)


class TrackerStack(Stack):
    def __init__(self, provider):
        super().__init__()
        self.provider = provider
        self.runner_plugins = f"""
  - kind: {PLUGIN}
    config:
      graphql_url: "{provider.base}/tracker"
      oauth_authorize_url: "{provider.base}/authorize"
      oauth_token_url: "{provider.base}/token"
      oauth_client_id: "123"
    secret_files: {{oauth_client_secret: "file:///fixture/oauth-client"}}
"""
        self.core_plugins = f"""
  - id: {PLUGIN}
    endpoint: http://{self.runner}/plugins/{PLUGIN}
    categories: [library]
    timeout_ms: 8000
    circuit_breaker: {{failure_threshold: 3, cooldown_seconds: 5}}
"""

    def config(self, public, ops):
        return (
            super().config(public, ops)
            + f"""
identity:
  self_service_tracker_oauth: true
  rbac:
    roles:
      household: {{multi_profile: true, max_profiles: 3}}
library_sync:
  poll_interval_seconds: 60
  trackers:
    - plugin_id: {PLUGIN}
      sync_role: bidirectional
      domains: [anime]
"""
        )

    def bootstrap(self):
        write(self.root / "runner/oauth-client", self.provider.client_secret)
        self.postgres()
        self.launch(self.provider.base)
        self.seed()
        self.sql(f"UPDATE users SET roles=ARRAY['household'] WHERE user_id='{self.actors[0][0]}'")

    def authorize(self, profile=None):
        _, default, access = self.actors[0]
        profile = profile or default
        body = {"profileId": profile, "pluginId": PLUGIN, "redirectUri": ORIGIN + "/callback"}
        start = rpc(self.a, "ProfileService/StartProfileTrackerOAuth", body, access)
        auth = urlparse(start["authorizationUrl"])
        assert parse_qs(auth.query)["state"] == [start["state"]]
        exchange = {**body, "state": start["state"], "code": self.provider.code}
        result = rpc(self.b, "ProfileService/CompleteProfileTrackerOAuth", exchange, access)
        assert result["link"]["pluginId"] == PLUGIN
        rpc(self.a, "ProfileService/CompleteProfileTrackerOAuth", exchange, access, "invalid_argument")
        return result["link"]["accountHandle"]

    def link(self):
        _, profile, _ = self.actors[0]
        self.authorize()
        wait_for(
            lambda: (
                self.sql("SELECT count(*) FROM profile_tracker_links WHERE last_synced_at IS NOT NULL") == "1"
            )
        )
        assert self.sql("SELECT progress_count FROM library_entries") == "1"
        assert self.provider.polls == 1 and not self.provider.saved
        assert (
            self.sql(
                f"SELECT count(*) FROM infra_leases WHERE lease_key='tracker-poll:{PLUGIN}:{profile}' "
                "AND expires_at-updated_at=INTERVAL '60 seconds'"
            )
            == "1"
        )
        print("Authenticated tracker pull and one 60-second poll lease across two replicas", flush=True)
