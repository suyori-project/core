"""Test-only authorization endpoints. All account material stays in process memory."""

import base64
import hashlib
import hmac
import re
import secrets
import time
from urllib.parse import urlencode

from .state import PROFILES, PROVIDERS, Reply, require


def challenge(verifier):
    value = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def check(condition):
    require(condition, 400, "invalid_grant")


class Authorizations:
    def __init__(self, callback, client_id, app_secret):
        self.client_id = client_id
        self.callbacks = dict.fromkeys(PROVIDERS, callback)
        self._application_marker = app_secret
        self._codes, self._access, self._refresh, self._current = {}, {}, {}, {}

    def identify(self, provider, method, path, headers, data):
        auth_base = "/v1/oauth2" if provider == "mal" else "/oauth"
        if path == auth_base + "/authorize":
            profile = headers.get("X-Fixture-Profile", "alice")
            require(profile in PROFILES and method == "GET")
            return "authorize", profile
        if path == auth_base + "/token":
            require(method == "POST")
            code = self._codes.get((provider, data.get("code", "")))
            grant = self._refresh.get((provider, data.get("refresh_token", "")))
            return "token", (code or grant or ("anonymous",))[0]
        app_header = {"mal": "X-MAL-CLIENT-ID", "trakt": "trakt-api-key", "simkl": "simkl-api-key"}
        require(headers.get(app_header[provider]) == self.client_id, 403, "forbidden")
        if provider == "trakt":
            require(headers.get("trakt-api-version") == "2")
        auth = headers.get("Authorization", "")
        if not auth:
            public = {"mal": "/v2/anime/ranking", "trakt": "/genres/shows", "simkl": "/sync/activities"}
            require(method == "GET" and path == public[provider], 401, "unauthorized")
            return "health", "anonymous"
        require(auth.startswith("Bearer "), 401, "unauthorized")
        profile = self._access.get((provider, auth[7:]))
        require(profile in PROFILES, 401, "unauthorized")
        return "api", profile

    def authorize(self, provider, profile, query):
        require(query.get("client_id") == self.client_id and query.get("response_type") == "code")
        callback = self.callbacks[provider]
        require(query.get("redirect_uri") == callback and query.get("state"))
        proof = query.get("code_challenge")
        method = {"trakt": "S256", "mal": "plain", "simkl": None}[provider]
        require(query.get("code_challenge_method") == method)
        if method:
            require(proof and re.fullmatch(r"[A-Za-z0-9._~-]{43,128}", proof))
        else:
            require(not proof)
        code = secrets.token_urlsafe(30)
        self._codes[provider, code] = (profile, callback, proof, time.monotonic() + 300)
        params = urlencode({"code": code, "state": query["state"]})
        location = callback + ("&" if "?" in callback else "?") + params
        return Reply(302, headers={"Location": location})

    def token(self, provider, form):
        check(form.get("client_id") == self.client_id)
        if provider in ("mal", "simkl"):
            check(hmac.compare_digest(form.get("client_secret", ""), self._application_marker))
        else:
            check("client_secret" not in form)
        grant = form.get("grant_type")
        if grant == "authorization_code":
            pending = self._codes.pop((provider, form.get("code")), None)
            check(pending is not None)
            session = secrets.token_urlsafe(20)
            profile, redirect, expected, expires = pending
            check(time.monotonic() < expires and form.get("redirect_uri") == redirect)
            verifier = form.get("code_verifier")
            if expected:
                check(verifier and re.fullmatch(r"[A-Za-z0-9._~-]{43,128}", verifier))
                actual = challenge(verifier) if provider == "trakt" else verifier
                check(hmac.compare_digest(actual, expected))
            else:
                check(not verifier)
        else:
            check(grant == "refresh_token" and provider != "simkl")
            key = (provider, form.get("refresh_token"))
            previous = self._refresh.get(key)
            check(previous is not None)
            profile, redirect, session = previous
            if provider == "trakt":
                check(form.get("redirect_uri") == redirect)
            else:
                check("redirect_uri" not in form)
            check("code_verifier" not in form)
            self._access.pop((provider, self._current[provider, session]), None)
            # Trakt consumes a refresh token. MAL revokes the previous access
            # token but allows an older refresh token until its own expiry.
            if provider == "trakt":
                del self._refresh[key]

        bearer = secrets.token_urlsafe(32)
        self._access[provider, bearer] = profile
        if provider == "simkl":
            return Reply(body={"access_token": bearer, "scope": "public"})
        refresh = secrets.token_urlsafe(32)
        self._current[provider, session] = bearer
        self._refresh[provider, refresh] = (profile, redirect, session)
        response = {
            "access_token": bearer,
            "refresh_token": refresh,
            "token_type": "Bearer",
            "expires_in": 40 if grant == "authorization_code" else 86400,
        }
        if provider == "trakt":
            response.update(created_at=int(time.time()), scope="public")
        return Reply(body=response)
