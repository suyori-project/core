"""Exercise the background runtime against PostgreSQL and the published plugin runner."""

import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from expiry import expiry, rollback
from playback import media
from stack import ENGINE, get, rpc, run, wait_for
from tracker import PLUGIN, Provider, TrackerStack


def profiles(stack):
    user, default, owner = stack.actors[0]
    _, other, guest = stack.actors[1]

    def call(method, data, error=None, access=owner, address=stack.a):
        return rpc(address, f"ProfileService/{method}", data, access, error)

    def update(address, profile, **changes):
        return call("UpdateProfile", {"profileId": profile, **changes}, address=address)["profile"]

    call("DeleteProfile", {"profileId": default}, "failed_precondition")
    call("CreateProfile", {"name": "No permission"}, "permission_denied", guest)
    call("UpdateProfile", {"profileId": other, "name": "No permission"}, "permission_denied")
    call("DeleteProfile", {"profileId": other}, "permission_denied")
    call("UpdateProfile", {"profileId": default, "name": "   "}, "invalid_argument")
    first = call("CreateProfile", {"name": "Guest"})["profile"]["profileId"]
    second = call("CreateProfile", {"name": "Family"})["profile"]["profileId"]
    call("CreateProfile", {"name": "Over quota"}, "permission_denied")
    call("DeleteProfile", {"profileId": first}, "permission_denied", guest)
    call("UpdateProfile", {"profileId": first, "makeDefault": True}, "permission_denied", guest)
    prefs = {"preferredAudioLanguages": ["ja"], "autoSkipIntro": True}
    profile = update(
        stack.b,
        first,
        name="  Evening  ",
        playbackPreferences=prefs,
        defaultDomain="MEDIA_DOMAIN_SHOW",
        makeDefault=True,
    )
    assert profile["name"] == "Evening" and profile["userId"] == user and profile["isDefault"]
    assert profile["playbackPreferences"]["preferredAudioLanguages"] == ["ja"]
    call("DeleteProfile", {"profileId": first}, "failed_precondition")
    retained = update(stack.a, first, makeDefault=False)
    assert retained["isDefault"] and retained["defaultDomain"] == "MEDIA_DOMAIN_SHOW"
    assert retained["playbackPreferences"]["autoSkipIntro"]
    cleared = update(stack.b, first, playbackPreferences={}, defaultDomain="MEDIA_DOMAIN_UNSPECIFIED")
    assert not cleared.get("defaultDomain") and not cleared.get("playbackPreferences", {}).get(
        "autoSkipIntro"
    )
    with ThreadPoolExecutor(2) as pool:

        def elect(pair):
            address, profile = pair
            return update(address, profile, makeDefault=True)

        choices = list(pool.map(elect, [(stack.a, second), (stack.b, first)]))
        assert all(p["isDefault"] for p in choices)
    listings = call("ListProfiles", {})["profiles"]
    assert len(listings) == 3 and sum(bool(item.get("isDefault")) for item in listings) == 1
    assert call("ListProfiles", {}, access=guest)["profiles"][0]["profileId"] == other
    assert update(stack.b, default, makeDefault=True)["isDefault"]
    for profile in (first, second):
        call("DeleteProfile", {"profileId": profile})
        call("DeleteProfile", {"profileId": profile}, "permission_denied")
    call("DeleteProfile", {"profileId": default}, "failed_precondition")
    print("Profile CRUD, cap, ownership, preference replacement and concurrent defaults passed", flush=True)


def status(stack, expected, failed=0):
    for address in (stack.ops_a, stack.ops_b):
        result = rpc(address, "OpsService/ListSyncStatuses", {}, namespace="ops")
        tracker = result["trackers"][0]
        assert tracker["pluginId"] == PLUGIN
        assert int(tracker.get("pendingOutboxItems", 0)) == expected
        assert int(tracker.get("failedOutboxItems", 0)) == failed
        metrics = get(f"http://{address}/metrics")[1].decode().splitlines()
        assert f"suyori_pending_outbox_items {expected}" in metrics
        assert f"suyori_failed_outbox_items {failed}" in metrics


def restart(stack):
    run(ENGINE, "stop", stack.containers["a"], stack.containers["b"])
    for name in ("a", "b"):
        assert (
            run(ENGINE, "inspect", "--format", "{{.State.ExitCode}}", stack.containers[name]).strip() == b"0"
        )
    run(ENGINE, "start", stack.containers["a"], stack.containers["b"])
    for address in (stack.a, stack.b):
        wait_for(lambda address=address: get(f"http://{address}/readyz")[0] == 200)


def pending(stack, count=0):
    return stack.sql("SELECT count(*) FROM infra_outbox WHERE completed_at IS NULL") == str(count)


def health(stack):
    states = []
    for address in (stack.ops_a, stack.ops_b):
        plugins = rpc(address, "OpsService/ListPluginStatuses", {}, namespace="ops")["plugins"]
        tracker = next(p for p in plugins if p["endpoint"].endswith("/" + PLUGIN))
        states.append(tracker["health"])
    return states


def outage(stack, provider):
    _, profile, access = stack.actors[0]
    base = {"profileId": profile, "canonicalMediaId": stack.media}
    body = {**base, "notes": "Keep through restart", "idempotencyKey": str(uuid.uuid4())}
    provider.offline = True
    rpc(stack.a, "LibraryService/UpdateLibraryEntry", body, access)
    wait_for(
        lambda: (
            stack.sql(
                "SELECT count(*) FROM infra_outbox WHERE attempts=1 AND last_error IS NOT NULL AND available_at>NOW()"
            )
            == "1"
        )
    )
    assert provider.failures == 1 and not provider.saved
    status(stack, 1)
    assert (
        stack.sql(
            "SELECT payload_json='{}'::jsonb AND last_error='tracker delivery unconfirmed' FROM infra_outbox"
        )
        == "t"
    )
    restart(stack)
    status(stack, 1)
    assert provider.polls == 1
    assert health(stack) == ["HEALTH_STATE_UNHEALTHY"] * 2
    probes = provider.probes
    provider.offline = False
    wait_for(lambda: pending(stack))
    wait_for(lambda: health(stack) == ["HEALTH_STATE_HEALTHY"] * 2)
    assert provider.probes >= probes + 2
    status(stack, 0)
    assert len(provider.saved) == 1 and provider.saved[0]["notes"] == body["notes"]
    rpc(stack.b, "LibraryService/UpdateLibraryEntry", {**body, "notes": "Replayed"}, access)
    assert stack.sql("SELECT notes FROM library_entries") == body["notes"]
    assert pending(stack) and len(provider.saved) == 1
    print("Queued edit survived restart and delivered once. Both real plugin probes recovered", flush=True)


def failed_ack(stack, provider):
    _, profile, access = stack.actors[0]
    base = {"profileId": profile, "canonicalMediaId": stack.media}
    method = "LibraryService/UpdateLibraryEntry"
    provider.reject = True
    previous = len(provider.saved)
    rpc(stack.a, method, {**base, "notes": "Rejected"}, access)
    wait_for(
        lambda: (
            stack.sql(
                "SELECT count(*) FROM infra_outbox WHERE completed_at IS NULL AND attempts=1 AND last_error IS NOT NULL"
            )
            == "1"
        )
    )
    assert len(provider.saved) == previous
    status(stack, 1)
    # Advance the persisted retry budget to exercise the final attempt without
    # waiting through multiple minutes of backoff.
    stack.sql("UPDATE infra_outbox SET attempts=7,available_at=NOW() WHERE completed_at IS NULL")
    wait_for(
        lambda: (
            stack.sql("SELECT count(*) FROM infra_outbox WHERE attempts=8 AND dead_lettered_at IS NOT NULL")
            == "1"
        )
    )
    status(stack, 0, 1)
    assert provider.saved[-1].get("notes") != "Rejected" and len(provider.saved) == previous
    provider.reject = False
    rpc(stack.b, method, {**base, "notes": "Corrected"}, access)
    wait_for(lambda: pending(stack))
    status(stack, 0)
    assert len(provider.saved) == previous + 1 and provider.saved[-1]["notes"] == "Corrected"
    print(
        "Partial provider failure stayed queued, exhausted retries and recovered on the next edit", flush=True
    )


def concurrent_edit(stack, provider):
    _, profile, access = stack.actors[0]
    base = {"profileId": profile, "canonicalMediaId": stack.media}
    method = "LibraryService/UpdateLibraryEntry"
    provider.block = True
    previous = len(provider.saved)
    rpc(stack.a, method, {**base, "notes": "First"}, access)
    assert provider.entered.wait(timeout=10)
    rpc(stack.b, method, {**base, "notes": ""}, access)
    rpc(stack.a, method, {**base, "isPrivate": True}, access)
    assert pending(stack, 1)
    provider.block = False
    with ThreadPoolExecutor(1) as pool:
        stopping = pool.submit(restart, stack)
        time.sleep(0.5)
        provider.release.set()
        stopping.result()
    wait_for(lambda: pending(stack))
    assert len(provider.saved) == previous + 2
    assert provider.saved[-2]["notes"] == "First"
    assert provider.saved[-1]["notes"] == "" and provider.saved[-1]["private"]
    assert stack.sql("SELECT count(*) FROM infra_outbox WHERE locked_until IS NOT NULL") == "0"
    print(
        "In-flight replacement survived shutdown, coalesced edits and retained the explicit clear", flush=True
    )


def delete_and_poll(stack, provider):
    _, profile, access = stack.actors[0]
    base = {"profileId": profile, "canonicalMediaId": stack.media}
    method = "LibraryService/DeleteLibraryEntry"
    assert rpc(stack.b, method, base, access)["deleted"]
    assert not rpc(stack.a, method, base, access).get("deleted")
    wait_for(lambda: pending(stack))
    assert provider.entry is None and provider.deleted == 1
    assert stack.sql("SELECT count(*) FROM tracker_sync_snapshots") == "0"
    assert provider.polls == 1
    provider.entry = {
        "id": 987,
        "mediaId": 101,
        "status": "CURRENT",
        "progress": 3,
        "updatedAt": int(time.time()),
    }
    wait_for(lambda: provider.polls == 2, timeout=75)
    wait_for(lambda: stack.sql("SELECT progress_count FROM library_entries") == "3")
    assert provider.poll_times[1] - provider.poll_times[0] >= 57
    time.sleep(2.5)
    assert provider.polls == 2 and pending(stack)
    print(
        "Delete acknowledged and one automatic import per configured poll window across restarts", flush=True
    )


def replace_account(stack, provider):
    _, profile, access = stack.actors[0]
    _, _, guest = stack.actors[1]
    base = {"profileId": profile, "pluginId": PLUGIN}
    original = stack.sql("SELECT account_handle FROM profile_tracker_links")
    before = len(provider.saved)
    provider.reject = True
    change = {"profileId": profile, "canonicalMediaId": stack.media, "notes": "Pending edit"}
    rpc(stack.a, "LibraryService/UpdateLibraryEntry", change, access)
    wait_for(
        lambda: (
            stack.sql(
                "SELECT count(*) FROM infra_outbox WHERE completed_at IS NULL AND last_error IS NOT NULL"
            )
            == "1"
        )
    )
    assert stack.authorize() == original
    status(stack, 1)
    assert stack.sql("SELECT count(*) FROM tracker_sync_snapshots") == "1"

    # A different account has never seen this title. Its empty list must
    # neither replay the first account's pending edit nor imply a deletion.
    provider.viewer += 1
    provider.entry = None
    assert stack.authorize() != original
    provider.reject = False
    assert (
        stack.sql("SELECT last_synced_at IS NULL AND last_watermark IS NULL FROM profile_tracker_links")
        == "t"
    )
    assert pending(stack)
    status(stack, 0)
    for address in (stack.a, stack.b):
        response = rpc(address, "LibraryService/TriggerLibrarySync", {**base, "pullRemote": True}, access)
        assert not response.get("deletedEntries") and not response.get("pushedEntries")
        assert stack.sql("SELECT count(*) FROM tracker_sync_snapshots") == "0"
        assert stack.sql("SELECT notes FROM library_entries") == change["notes"]
    assert len(provider.saved) == before

    provider.reject = True
    rpc(stack.b, "LibraryService/UpdateLibraryEntry", {**change, "notes": "New edit"}, access)
    wait_for(lambda: pending(stack, 1))
    rpc(stack.b, "ProfileService/UnlinkProfileTracker", base, guest, "permission_denied")
    status(stack, 1)
    rpc(stack.a, "ProfileService/UnlinkProfileTracker", base, access)
    assert pending(stack) and stack.sql("SELECT count(*) FROM profile_tracker_links") == "0"
    status(stack, 0)
    print(
        "Reauthorization retained work. Account replacement and unlink isolated pending edits and snapshots",
        flush=True,
    )


def manual_sync_during_poll(stack, provider):
    _, _, access = stack.actors[0]
    created = rpc(stack.a, "ProfileService/CreateProfile", {"name": "New link"}, access)
    profile = created["profile"]["profileId"]
    provider.reject = False
    provider.entry = {"id": 987, "mediaId": 101, "progress": 1, "status": "CURRENT", "updatedAt": 101}
    previous = provider.polls
    provider.hold_page = True
    stack.authorize(profile)
    assert provider.page_started.wait(timeout=10)
    lease = f"tracker-work:{PLUGIN}:{profile}"
    assert (
        stack.sql(f"SELECT count(*) FROM infra_leases WHERE lease_key='{lease}' AND expires_at>NOW()") == "1"
    )
    # The scheduled page still contains the title, while the new manual pull
    # must see the deletion and apply it after that first import commits.
    provider.entry = None
    body = {"profileId": profile, "pluginId": PLUGIN, "pullRemote": True}
    method = "LibraryService/TriggerLibrarySync"
    with ThreadPoolExecutor(1) as pool:
        manual = pool.submit(rpc, stack.b, method, body, access)
        try:
            time.sleep(0.4)
            assert not manual.done() and provider.polls == previous + 1
        finally:
            provider.hold_page = False
            provider.release_page.set()
        assert manual.result()["deletedEntries"] == 1
    assert provider.polls == previous + 2
    for table in ("library_entries", "tracker_sync_snapshots"):
        assert stack.sql(f"SELECT count(*) FROM {table} WHERE profile_id='{profile}'") == "0"
    assert not rpc(stack.a, method, body, access).get("deletedEntries")
    rpc(stack.b, "ProfileService/DeleteProfile", {"profileId": profile}, access)
    print(
        "Manual pull waited for the first scheduled page and processed a concurrent deletion once", flush=True
    )


def main():
    with Provider() as provider, TrackerStack(provider) as stack:
        media(stack)
        stack.bootstrap()
        profiles(stack)
        expiry(stack)
        stack.link()
        outage(stack, provider)
        rollback(stack, provider)
        failed_ack(stack, provider)
        concurrent_edit(stack, provider)
        delete_and_poll(stack, provider)
        replace_account(stack, provider)
        manual_sync_during_poll(stack, provider)


if __name__ == "__main__":
    main()
