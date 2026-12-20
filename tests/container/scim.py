"""Exercise SCIM HTTP, ConnectRPC and PostgreSQL with two real Core replicas."""

import secrets
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from scim_issuer import Issuer
from scim_stack import DirectoryStack
from sessions import auth, digest
from stack import ENGINE, rpc, run, wait_for


@dataclass(repr=False)
class Session:
    user: str
    access: str
    cookie: str
    refresh: str

    @classmethod
    def read(cls, result, roles):
        assert result is not None, "session was denied"
        body, jar = result
        user = body["user"]
        assert user.get("roles", []) == roles
        assert user.get("canManageMultipleProfiles", False) == ("operator" in roles)
        return cls(
            user["userId"],
            body["tokens"]["accessToken"],
            jar["suyori_session"].value,
            body["tokens"]["refreshToken"],
        )

    def check(self, stack, roles):
        for host, credential in [(stack.a, {"access": self.access}), (stack.b, {"cookie": self.cookie})]:
            reply = auth(host, "GetCurrentUser", **credential)
            assert reply is not None
            user = reply[0]["user"]
            assert user["userId"] == self.user and user.get("roles", []) == roles
            assert user.get("canManageMultipleProfiles", False) == ("operator" in roles)
        profiles = rpc(stack.b, "ProfileService/ListProfiles", {}, self.access)["profiles"]
        assert len(profiles) == 1 and profiles[0]["isDefault"]

    def rotate(self, stack):
        return auth(stack.b, "RefreshSession", {"refreshToken": self.refresh})

    def denied(self, stack):
        assert auth(stack.b, "GetCurrentUser", access=self.access) is None
        assert auth(stack.a, "GetCurrentUser", cookie=self.cookie) is None
        assert self.rotate(stack) is None
        rpc(stack.b, "ProfileService/ListProfiles", {}, self.access, "unauthenticated")
        rpc(stack.a, "AuthService/Logout", {}, self.access, "unauthenticated")


def lifecycle(stack, issuer):
    stack.cores(enabled=False)
    stack.scim("GET", "Users", expected=404)
    jit = Session.read(issuer.login(stack, "unmanaged"), ["operator"])
    jit.check(stack, ["operator"])
    existing = Session.read(issuer.login(stack, "prior-0"), ["operator"])
    disabled = Session.read(issuer.login(stack, "prior-200"), ["operator"])
    stack.existing_directory()
    stack.cores()
    existing.check(stack, [])
    disabled.denied(stack)
    stack.check_directory()
    print("Adopted 201 existing directory entries before serving stale JIT claims", flush=True)
    stack.check_ambiguous_grant()
    stack.scim("GET", "Users", grant="", expected=401)
    stack.scim("POST", "Users", {}, grant=secrets.token_urlsafe(32), expected=401)
    stack.scim("GET", "Users", grant=jit.access, expected=401)
    page = stack.scim("GET", "Users?count=200&startIndex=201")
    assert page["totalResults"] == 201 and len(page["Resources"]) == 1
    rpc(stack.a, "AuthService/BeginLogin", {"pluginId": "missing"}, error="failed_precondition")
    stack.scim("POST", "Users", {"userName": "bad", "externalId": "bad\x00"}, expected=400)
    subject = stack.user()
    path = f"Users/{subject}"
    uid = stack.check_account("viewer")
    stack.scim("POST", "Users", {"userName": "other", "externalId": "viewer"}, expected=409)
    stack.patch(path, "groups", [{"display": "staff"}], expected=400)
    stack.patch(path, "externalId", "unmanaged", expected=400)
    browser = Session.read(issuer.login(stack), [])
    device = Session.read(issuer.login(stack, device=True), [])
    assert browser.user == device.user == uid
    browser.check(stack, [])
    device.check(stack, [])
    print("SCIM opt-in, credential isolation, OIDC PKCE, device login and single default passed", flush=True)

    stack.group("viewers", subject)
    browser.check(stack, ["member"])
    staff = stack.group("staff", subject, peer=True)
    staff_path = f"Groups/{staff}"
    browser.check(stack, ["member", "operator"])
    device.check(stack, ["member", "operator"])
    assert stack.check_account("viewer", "member,operator") == uid
    stack.patch(staff_path, "members", [])
    browser.check(stack, ["member"])
    rpc(stack.a, "ProfileService/CreateProfile", {"name": "extra"}, browser.access, "permission_denied")
    refreshed = Session.read(browser.rotate(stack), ["member"])
    browser.denied(stack)
    fresh = Session.read(issuer.login(stack), ["member"])
    assert fresh.user == uid and refreshed.user == uid
    stack.restart("runner")
    stack.restart("a")
    stack.restart("b")
    assert stack.scim("GET", path, peer=True)["groups"][0]["display"] == "viewers"
    device.check(stack, ["member"])
    fresh.check(stack, ["member"])
    print("Live group grant and removal, stale-claim suppression, rotation and restart passed", flush=True)

    stack.patch(path, "active", False, peer=True)
    for session in [device, refreshed, fresh]:
        session.denied(stack)
    assert stack.check_account("viewer", active=False) == uid
    assert issuer.login(stack) is None and issuer.login(stack, device=True) is None
    stack.patch(path, "active", True)
    fresh.denied(stack)
    revived = Session.read(issuer.login(stack), ["member"])
    assert revived.user == uid and stack.check_account("viewer", "member") == uid
    stack.scim("DELETE", path, expected=204)
    revived.denied(stack)
    stack.restart("b")
    assert issuer.login(stack) is None and issuer.login(stack, device=True) is None
    assert stack.check_account("viewer", active=False) == uid
    jit.check(stack, ["operator"])
    print(
        "Deactivation, reactivation and deletion revoked every cookie, bearer and refresh grant", flush=True
    )
    stack.scim("DELETE", staff_path, expected=204)
    assert stack.user() != subject and stack.check_account("viewer") == uid
    revived.denied(stack)
    return jit


def other_identity(stack):
    # A different provider can legitimately issue the same subject. Exercise
    # a persisted pre-migration credential and a mismatched provider as well.
    user = str(uuid.uuid4())
    grant = secrets.token_urlsafe(32)
    mismatched = secrets.token_urlsafe(32)
    stack.sql(f"""
        INSERT INTO users(user_id,identity_plugin_id,external_subject,username,display_name,roles)
        VALUES ('{user}','other','victim','check','Independent',ARRAY['member']);
        INSERT INTO user_sessions(session_id,user_id,identity_plugin_id,access_token_hash,expires_at)
        VALUES ('{uuid.uuid4()}','{user}','other',decode('{digest(grant)}','hex'),now()+interval '1 hour'),
               ('{uuid.uuid4()}','{user}','identity_oidc',decode('{digest(mismatched)}','hex'),now()+interval '1 hour');
    """)
    assert auth(stack.b, "GetCurrentUser", access=mismatched) is None

    def verify():
        current = auth(stack.a, "GetCurrentUser", access=grant)[0]["user"]
        assert current["userId"] == user and current["roles"] == ["member"]

    verify()
    return verify


def fail_updates(stack, table, statement):
    stack.sql(f"""
        CREATE FUNCTION injection() RETURNS trigger LANGUAGE plpgsql AS $test$
        BEGIN {statement}; RETURN NEW; END $test$;
        CREATE TRIGGER inject BEFORE UPDATE ON {table} FOR EACH ROW EXECUTE FUNCTION injection();
    """)


def restore(stack, table):
    stack.sql(f"DROP TRIGGER inject ON {table}; DROP FUNCTION injection()")


def pending(stack):
    return stack.sql("SELECT pending FROM scim_projections WHERE identity_plugin_id='identity_oidc'") == "t"


def recovery(stack, issuer, jit):
    other = other_identity(stack)
    victim = stack.user("victim")
    friend = stack.user("friend")
    staff = stack.group("staff", victim, friend)
    operator = Session.read(issuer.login(stack, "victim"), ["operator"])
    peer = Session.read(issuer.login(stack, "friend"), ["operator"])
    # Make one successful write span authorization and another provider change
    # on a different replica. Neither the old role nor a transient 401 is OK.
    timed = Session.read(issuer.login(stack, "friend"), ["operator"])
    fail_updates(stack, "users", "PERFORM pg_sleep(1.75)")
    path = f"Groups/{staff}"
    with ThreadPoolExecutor(4) as threads:
        write = threads.submit(stack.patch, path, "members", [{"value": friend}])
        wait_for(lambda: pending(stack), timeout=5)
        expired = threads.submit(auth, stack.b, "GetCurrentUser", access=timed.access)
        wait_for(
            lambda: (
                stack.sql("""
            SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory'
                  AND mode='ShareLock' AND NOT granted)
        """)
                == "t"
            ),
            timeout=3,
        )
        stack.sql(f"""
            UPDATE user_sessions SET bearer_expires_at=clock_timestamp()
            WHERE bearer_token_hash=decode('{digest(timed.access)}','hex')
        """)
        read = threads.submit(operator.check, stack, [])
        independent = threads.submit(jit.check, stack, ["operator"])
        other()
        write.result()
        read.result()
        independent.result()
        assert expired.result() is None, "bearer expired while waiting for the provider lock"
    restore(stack, "users")
    with ThreadPoolExecutor(2) as threads:
        writes = [
            threads.submit(stack.patch, path, "members", [{"value": member}], peer=peer)
            for member, peer in [(victim, False), (friend, True)]
        ]
        for future in writes:
            future.result()
    current = stack.scim("GET", path)["members"]
    for session, member in [(operator, victim), (peer, friend)]:
        session.check(stack, ["operator"] if current[0]["value"] == member else [])
    stack.patch(path, "members", [{"value": friend}, {"value": victim}])
    print("Concurrent group changes, session reads and independent provider isolation passed", flush=True)

    # Fail after the plugin removed both members and a local user row was
    # changed. A second empty PUT has no principal delta to replay.
    fail_updates(stack, "user_sessions", "RAISE EXCEPTION 'private-failure'")
    replacement = {"displayName": "staff", "members": []}
    stack.scim("PUT", path, replacement, expected=503)
    assert pending(stack)
    for who in ["victim", "friend"]:
        stack.check_account(who, "operator")
    operator.denied(stack)
    peer.denied(stack)
    assert issuer.login(stack, "victim") is None
    other()
    restore(stack, "user_sessions")
    stack.restart("runner")
    stack.restart("a")
    stack.restart("b")
    operator.denied(stack)
    stack.scim("PUT", path, replacement, peer=True)
    assert not pending(stack)
    stack.check_directory()
    operator.check(stack, [])
    peer.check(stack, [])
    jit.check(stack, ["operator"])
    other()
    print(
        "Failed batch rolled back, denied stale roles across restarts and recovered an empty Group delta",
        flush=True,
    )

    # A committed remote DELETE also loses its subject on retry.
    fail_updates(stack, "user_sessions", "RAISE EXCEPTION 'private-failure'")
    path = f"Users/{victim}"
    stack.scim("DELETE", path, expected=503)
    assert pending(stack)
    assert stack.check_account("victim") == operator.user
    operator.denied(stack)
    other()
    restore(stack, "user_sessions")
    stack.scim("DELETE", path, expected=404, peer=True)
    assert not pending(stack)
    assert stack.check_account("victim", active=False) == operator.user
    operator.denied(stack)
    assert issuer.login(stack, "victim") is None
    other()
    peer.check(stack, [])
    jit.check(stack, ["operator"])
    print(
        "Recovered missing DELETE delta after failed revocation without sweeping unrelated JIT accounts",
        flush=True,
    )

    # Outage must not acknowledge writes or expose adapter errors.
    run(ENGINE, "stop", "-t", "1", stack.containers["runner"])
    stack.patch(f"Users/{friend}", "active", False, expected=503)
    assert pending(stack)
    peer.denied(stack)
    stack.restart("runner")
    assert stack.scim("GET", f"Users/{friend}", peer=True)["active"]
    assert not pending(stack)
    peer.check(stack, [])
    print("Unavailable identity adapter failed closed and recovered after a provider read", flush=True)


def strict(stack, issuer, jit):
    stack.cores(mode="scim_only")
    jit.denied(stack)
    for name in ["new", "unmanaged", "victim"]:
        assert issuer.login(stack, name) is None
    assert not stack.sql("SELECT user_id FROM users WHERE external_subject='new'")
    resource = stack.user("new", active=False)
    stack.check_account("new", active=False)
    assert issuer.login(stack, "new") is None
    stack.patch(f"Users/{resource}", "active", True)
    live = Session.read(issuer.login(stack, "new"), [])
    live.check(stack, [])
    fail_updates(stack, "users", "PERFORM pg_sleep(2)")
    with ThreadPoolExecutor(3) as threads:
        disable = threads.submit(stack.patch, f"Users/{resource}", "active", False, peer=True)
        wait_for(lambda: pending(stack), timeout=5)
        rotate = threads.submit(live.rotate, stack)
        sign_in = threads.submit(issuer.login, stack, "new")
        disable.result()
        assert rotate.result() is None and sign_in.result() is None
    restore(stack, "users")
    live.denied(stack)
    print("Concurrent refresh and OIDC sign-in could not outlive deactivation", flush=True)
    stack.check_account("new", active=False)
    # Defense in depth for active_session when a legacy account is inactive
    # even if another writer failed to set revoked_at.
    peer = Session.read(issuer.login(stack, "friend"), [])
    stack.sql(f"UPDATE users SET active=FALSE WHERE user_id='{peer.user}'")
    peer.denied(stack)
    print(
        "SCIM-only provisioning, initial inactivity and independent account-active check passed", flush=True
    )


def main():
    with DirectoryStack() as stack, Issuer(stack.root) as issuer:
        stack.launch_directory(issuer)
        jit = lifecycle(stack, issuer)
        recovery(stack, issuer, jit)
        strict(stack, issuer, jit)
        for name in ("a", "b", "runner"):
            log = run(ENGINE, "logs", stack.containers[name])
            assert all(
                secret.encode() not in log
                for secret in [
                    stack.grant,
                    issuer.secret,
                    jit.cookie,
                    jit.access,
                    jit.refresh,
                    "private-failure",
                ]
            )


if __name__ == "__main__":
    main()
