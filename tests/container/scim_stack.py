"""Two Core replicas and a published OIDC adapter on a private, persistent directory."""

import base64
import http.client
import json
import secrets
import urllib.error
import urllib.request

from scim_issuer import CLIENT
from stack import CORE, ENGINE, RUNNER, Stack, get, rpc, run, wait_for, write


class DirectoryStack(Stack):
    def launch_directory(self, issuer):
        self.postgres()
        self.grant = secrets.token_urlsafe(40)
        runner = self.root / "runner"
        state = self.root / "state"
        state.mkdir()
        # The outer temporary directory is mode 0700. Only the mounted directory
        # needs to be writable by the unprivileged runner UID.
        state.chmod(0o777)
        write(runner / "client_id", CLIENT)
        write(runner / "secret", issuer.secret)
        write(runner / "grant", self.grant)
        write(self.root / "core" / "grant", self.grant)
        write(
            runner / "runner.yaml",
            f"""
listen: "{self.runner}"
plugins:
  - kind: identity_oidc
    config:
      issuer_url: "{issuer.issuer}"
      scim_state_file: /directory/scim.json
    secret_files:
      client_id: file:///fixture/client_id
      client_secret: file:///fixture/secret
      scim_bearer_token: file:///fixture/grant
""",
        )
        self.start(
            "runner",
            "-v",
            self.mount("runner"),
            "-v",
            f"{state}:/directory",
            RUNNER,
            "--config",
            "/fixture/runner.yaml",
        )
        wait_for(lambda: get(f"http://{self.runner}/healthz")[0] == 200)

    def check_ambiguous_grant(self):
        conn = http.client.HTTPConnection(self.a, timeout=10)
        try:
            conn.putrequest("GET", "/scim/v2/Users")
            conn.putheader("Authorization", "Bearer " + self.grant)
            conn.putheader("Authorization", "Bearer " + secrets.token_urlsafe(32))
            conn.endheaders()
            with conn.getresponse() as response:
                assert response.status == 401 and self.grant.encode() not in response.read()
        finally:
            conn.close()

    def existing_directory(self):
        # Model an upgrade with a persisted provider directory spanning two
        # pages, before an existing JIT deployment has enabled SCIM in Core.
        for number in range(201):
            name = f"prior-{number}"
            body = json.dumps({"userName": name, "externalId": name, "active": number != 200}).encode()
            response = rpc(
                f"{self.runner}/plugins/identity_oidc",
                "IdentityPluginService/HandleScim",
                {
                    "method": "POST",
                    "path": "/scim/v2/Users",
                    "headers": {"Authorization": "Bearer " + self.grant},
                    "body": base64.b64encode(body).decode(),
                },
                namespace="plugin",
            )
            assert response["statusCode"] == 201

    def check_directory(self):
        assert (
            self.sql("""
            SELECT count(*),count(*) FILTER(WHERE active),count(*) FILTER(WHERE is_default)
            FROM users u JOIN profiles p ON p.user_id=u.user_id
            WHERE u.identity_plugin_id='identity_oidc' AND u.external_subject LIKE 'prior-%'
              AND u.scim_id IS NOT NULL
        """)
            == "201|200|201"
        )

    def cores(self, mode="jit", enabled=True):
        config = "  scim_bearer_token_file: file:///fixture/grant" if enabled else ""
        for name, public, ops in (("a", self.a, self.ops_a), ("b", self.b, self.ops_b)):
            base = self.config(public, ops).split("plugins:")[0]
            write(
                self.root / "core" / name,
                base
                + f"""
identity:
  default_provider_plugin_id: identity_oidc
  provisioning_mode: {mode}
{config}
  rbac:
    roles:
      member: {{}}
      operator: {{ops_read: true, multi_profile: true, max_profiles: 3}}
    group_mappings:
      viewers: [member]
      staff: [operator]
plugins:
  - id: identity_oidc
    categories: [identity]
    endpoint: http://{self.runner}/plugins/identity_oidc
    circuit_breaker: {{failure_threshold: 2, cooldown_seconds: 5}}
""",
            )
            if name in self.containers:
                self.restart(name)
            else:
                self.start(name, "-v", self.mount("core"), CORE, "--config", f"/fixture/{name}")
                wait_for(lambda public=public: get(f"http://{public}/readyz")[0] == 200)

    def restart(self, name):
        run(ENGINE, "restart", "-t", "1", self.containers[name])
        path = "healthz" if name == "runner" else "readyz"
        wait_for(lambda: get(f"http://{getattr(self, name)}/{path}")[0] == 200)

    def scim(self, method, path, payload=None, *, expected=200, peer=False, grant=None):
        address = self.b if peer else self.a
        access = self.grant if grant is None else grant
        headers = {"Content-Type": "application/scim+json"}
        if access:
            headers["Authorization"] = f"Bearer {access}"
        request = urllib.request.Request(
            f"http://{address}/scim/v2/{path}",
            method=method,
            headers=headers,
            data=None if payload is None else json.dumps(payload).encode(),
        )
        try:
            response = urllib.request.urlopen(request, timeout=20)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            assert response.status == expected, f"SCIM {method} expected {expected}, got {response.status}"
            raw = response.read()
            assert self.grant.encode() not in raw
            if expected == 204 or not raw:
                return None
            assert response.headers["Content-Type"] == "application/scim+json"
            assert "Set-Cookie" not in response.headers
            result = json.loads(raw)
            if expected >= 400:
                assert result["status"] == str(expected)
                assert b"private-failure" not in raw and b"/directory/" not in raw
            if expected == 201:
                assert response.headers["Location"] == f"/scim/v2/{path}/{result['id']}"
            return result

    def user(self, name="viewer", active=True, **options):
        return self.scim(
            "POST",
            "Users",
            {
                "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
                "externalId": name,
                "userName": name,
                "displayName": "Directory Viewer",
                "active": active,
                "groups": [{"display": "staff"}],
                "roles": [{"value": "operator"}],
            },
            expected=201,
            **options,
        )["id"]

    def group(self, label, *members, **options):
        return self.scim(
            "POST",
            "Groups",
            {
                "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"],
                "displayName": label,
                "members": [{"value": member} for member in members],
            },
            expected=201,
            **options,
        )["id"]

    def patch(self, path, attribute, value, **options):
        return self.scim(
            "PATCH",
            path,
            {
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "replace", "path": attribute, "value": value}],
            },
            **options,
        )

    def persisted(self, subject):
        return self.sql(f"""
            SELECT u.user_id,u.active,u.roles,count(*),count(*) FILTER (WHERE p.is_default)
            FROM users u JOIN profiles p ON p.user_id=u.user_id
            WHERE u.identity_plugin_id='identity_oidc' AND external_subject='{subject}'
            GROUP BY u.user_id;
        """).split("|")

    def check_account(self, subject, roles="", active=True):
        user, enabled, stored_roles, count, defaults = self.persisted(subject)
        assert enabled == ("t" if active else "f") and stored_roles == "{" + roles + "}"
        assert count == defaults == "1"
        if not active:
            assert (
                self.sql(f"""
                SELECT count(*) FROM user_sessions
                WHERE user_id='{user}' AND (revoked_at IS NULL OR refresh_token_hash IS NOT NULL
                   OR idp_refresh_token_aead IS NOT NULL OR idp_refresh_nonce IS NOT NULL)
            """)
                == "0"
            )
        return user
