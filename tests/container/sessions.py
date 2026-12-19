"""Check session lifetimes and rotation against two independently running replicas."""

import hashlib
import json
import secrets
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from http.cookies import SimpleCookie


def auth(address, method, body=None, *, access=None, cookie=None):
    headers = {"Content-Type": "application/json", "Connect-Protocol-Version": "1"}
    if access is not None:
        headers["Authorization"] = f"Bearer {access}"
    if cookie is not None:
        headers["Cookie"] = f"suyori_session={cookie}"
    request = urllib.request.Request(
        f"http://{address}/suyori.api.v1.AuthService/{method}",
        data=json.dumps(body or {}).encode(),
        headers=headers,
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            jar = SimpleCookie(response.headers.get("Set-Cookie", ""))
            return json.load(response), jar
    except urllib.error.HTTPError as exc:
        if exc.code == 401 and json.load(exc)["code"] == "unauthenticated":
            return None
        raise AssertionError(f"unexpected response from {method}: {exc.code}") from None


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


def check_sessions(stack):
    user = stack.actors[0][0]
    sid = str(uuid.uuid4())
    legacy, refresh = (secrets.token_urlsafe(32) for _ in range(2))
    # A session issued before the new migration has only a shared cookie/bearer.
    stack.sql(f"""
        INSERT INTO user_sessions(
            session_id,user_id,identity_plugin_id,access_token_hash,refresh_token_hash,expires_at)
        VALUES ('{sid}','{user}','identity_oidc',decode('{digest(legacy)}','hex'),
                decode('{digest(refresh)}','hex'),NOW()+interval '1 hour');
    """)
    current = "GetCurrentUser"
    assert auth(stack.a, current, access=legacy)[0]["user"]["userId"] == user
    assert auth(stack.b, current, cookie=legacy)[0]["user"]["userId"] == user

    def race(token):
        def rotate(address):
            return auth(address, "RefreshSession", {"refreshToken": token})

        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(rotate, (stack.a, stack.b)))
        assert results.count(None) == 1
        body, jar = next(r for r in results if r is not None)
        assert body["user"]["userId"] == user
        assert rotate(stack.a) is None
        cookie = jar["suyori_session"]
        assert cookie["httponly"]
        tokens = body["tokens"]
        lifetime = datetime.fromisoformat(tokens["expiresAt"]) - datetime.now(UTC)
        assert 0 < lifetime.total_seconds() <= 900
        assert int(cookie["max-age"]) > lifetime.total_seconds()
        assert (
            len({cookie.value, tokens["accessToken"], tokens["refreshToken"], token})
            == 4
        )
        return tokens["accessToken"], tokens["refreshToken"], cookie.value

    access, refresh, cookie = race(refresh)
    assert auth(stack.b, current, access=legacy) is None
    assert auth(stack.a, current, cookie=legacy) is None
    assert auth(stack.a, current, access=access)
    assert auth(stack.b, current, cookie=cookie)
    assert auth(stack.a, current, access=cookie) is None
    assert auth(stack.b, current, cookie=access) is None
    assert auth(stack.b, current, access=refresh) is None
    assert auth(stack.b, current, cookie=refresh) is None
    assert (
        stack.sql(f"""
        SELECT bearer_expires_at < expires_at AND access_token_hash = decode('{digest(cookie)}','hex')
            AND bearer_token_hash = decode('{digest(access)}','hex')
            AND refresh_token_hash = decode('{digest(refresh)}','hex')
        FROM user_sessions WHERE session_id = '{sid}'
    """)
        == "t"
    )
    stack.sql(
        f"UPDATE user_sessions SET bearer_expires_at = NOW() WHERE session_id = '{sid}'"
    )
    assert auth(stack.a, current, access=access) is None
    assert auth(stack.b, current, cookie=cookie, access=access) is None
    assert auth(stack.b, current, cookie=cookie)
    new_access, new_refresh, new_cookie = race(refresh)
    assert auth(stack.b, current, cookie=cookie) is None
    assert auth(stack.a, current, access=new_access)
    assert auth(stack.b, current, cookie=new_cookie)
    assert auth(stack.a, "Logout", access=new_access)
    assert auth(stack.b, current, access=new_access) is None
    assert auth(stack.b, current, cookie=new_cookie) is None
    assert auth(stack.b, "RefreshSession", {"refreshToken": new_refresh}) is None

    # A valid refresh digest is insufficient after the whole session expires.
    stack.sql(f"""
        INSERT INTO user_sessions(session_id,user_id,identity_plugin_id,access_token_hash,refresh_token_hash,expires_at)
        VALUES ('{uuid.uuid4()}','{user}','identity_oidc',decode('{digest(legacy)}','hex'),
                decode('{digest(refresh)}','hex'),NOW()-interval '1 second');
    """)
    assert auth(stack.a, "RefreshSession", {"refreshToken": refresh}) is None
    print(
        "Session migration, cookie isolation, expiry, single-use rotation, replay and revocation passed",
        flush=True,
    )
