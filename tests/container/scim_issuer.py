"""Loopback issuer fixture with one-use PKCE codes, device grants and signed claims."""

import base64
import hashlib
import json
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from sessions import auth
from stack import run

CLIENT = "core"
CALLBACK = "https://player.example.org/callback"


def encode(data):
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def compact(value):
    return encode(json.dumps(value, separators=(",", ":")).encode())


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, data, status=200):
        payload = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        issuer = self.server.issuer
        if self.path == "/.well-known/openid-configuration":
            self.reply(
                {
                    "issuer": issuer,
                    "authorization_endpoint": issuer + "/authorize",
                    "token_endpoint": issuer + "/token",
                    "device_authorization_endpoint": issuer + "/device",
                    "jwks_uri": issuer + "/keys",
                }
            )
        elif self.path == "/keys":
            self.reply(
                {
                    "keys": [
                        {
                            "kid": "local",
                            "alg": "RS256",
                            "kty": "RSA",
                            "use": "sig",
                            "n": self.server.modulus,
                            "e": "AQAB",
                        }
                    ]
                }
            )
        else:
            self.reply({}, 404)

    def do_POST(self):
        if self.path == "/device":
            code = self.server.issue(None, None)
            self.reply(
                {
                    "user_code": secrets.token_hex(4),
                    "device_code": code,
                    "verification_uri": self.server.issuer + "/verify",
                    "expires_in": 60,
                    "interval": 1,
                }
            )
            return
        basic = base64.b64encode(f"{CLIENT}:{self.server.secret}".encode()).decode()
        if self.path != "/token" or self.headers.get("Authorization") != "Basic " + basic:
            self.reply({}, 401)
            return
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        code = form.get("code", form.get("device_code", [""]))[0]
        grant = self.server.grants.pop(code, None)
        if not grant:
            self.reply({"error": "invalid_grant"}, 400)
            return
        subject, nonce, challenge = grant
        if nonce is not None:
            verifier = form.get("code_verifier", [""])[0]
            if (
                form.get("redirect_uri") != [CALLBACK]
                or encode(hashlib.sha256(verifier.encode()).digest()) != challenge
            ):
                self.reply({"error": "invalid_grant"}, 400)
                return
        now = int(time.time())
        claims = {
            "iss": self.server.issuer,
            "sub": subject,
            "aud": CLIENT,
            "iat": now,
            "exp": now + 300,
            "name": "OIDC Viewer",
            "preferred_username": "oidc-viewer",
            # A stale upstream assertion must never restore a SCIM-managed group or activation.
            "active": True,
            "groups": ["staff"],
        }
        if nonce is not None:
            claims["nonce"] = nonce
        header = compact({"alg": "RS256", "kid": "local", "typ": "JWT"})
        message = header + "." + compact(claims)
        signature = run("openssl", "dgst", "-sha256", "-sign", self.server.key, stdin=message.encode())
        self.reply(
            {
                "token_type": "Bearer",
                "id_token": message + "." + encode(signature),
                "access_token": secrets.token_urlsafe(32),
                "refresh_token": secrets.token_urlsafe(32),
                "expires_in": 300,
            }
        )


class Issuer(ThreadingHTTPServer):
    def __init__(self, root):
        super().__init__(("127.0.0.1", 0), Provider)
        self.issuer = f"http://127.0.0.1:{self.server_port}"
        self.grants = {}
        self.secret = secrets.token_urlsafe(32)
        self.key = root / "oidc.private"
        run("openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", self.key)
        modulus = run("openssl", "rsa", "-in", self.key, "-noout", "-modulus").decode().split("=", 1)[1]
        self.modulus = encode(bytes.fromhex(modulus))
        self.subject = "viewer"
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)
        self.thread.start()

    def __exit__(self, *args):
        self.shutdown()
        self.thread.join(timeout=5)
        super().__exit__(*args)

    def issue(self, nonce, challenge):
        code = secrets.token_urlsafe(32)
        self.grants[code] = (self.subject, nonce, challenge)
        return code

    def login(self, stack, subject="viewer", *, device=False):
        self.subject = subject
        if device:
            result, _ = auth(stack.a, "BeginDeviceLogin")
            return auth(stack.b, "PollDeviceLogin", {"deviceCode": result["deviceCode"]})
        verifier = secrets.token_urlsafe(48)
        challenge = encode(hashlib.sha256(verifier.encode()).digest())
        start, _ = auth(
            stack.a,
            "BeginLogin",
            {
                "redirectUri": CALLBACK,
                "codeChallenge": challenge,
                "codeChallengeMethod": "S256",
            },
        )
        url = urlsplit(start["authorizationUrl"])
        assert self.issuer + "/authorize" == url._replace(query="").geturl()
        params = parse_qs(url.query)
        assert params["client_id"] == [CLIENT] and params["redirect_uri"] == [CALLBACK]
        assert params["state"] == [start["state"]] and params["code_challenge"] == [challenge]
        assert params["code_challenge_method"] == ["S256"]
        code = self.issue(params["nonce"][0], challenge)
        return auth(
            stack.b,
            "FinishLogin",
            {
                "state": start["state"],
                "code": code,
                "redirectUri": CALLBACK,
                "codeVerifier": verifier,
            },
        )
