"""Run real tracker, notification, TLS receiver and replica failover traffic."""

import secrets
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from linking import Accounts, upstreams
from multi import MAL, conflicts
from playback import worker_health
from stack import ENGINE, RUNNER, get, port, rpc, run, wait_for, write

PYTHON = (
    "docker.io/library/python:3.13.18-slim-bookworm"
    "@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7"
)
TOPIC = "notifications:notify_webhook"


def credentials(root, receiver, runner):
    generate = ["req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
    run(
        "openssl",
        *generate,
        "-x509",
        "-days",
        "1",
        "-subj",
        "/CN=Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-keyout",
        "issuer.key",
        "-out",
        "runner/ca.crt",
        cwd=root,
    )
    run(
        "openssl",
        *generate,
        "-subj",
        "/CN=receiver.test",
        "-keyout",
        "receiver/tls.key",
        "-out",
        "request",
        cwd=root,
    )
    write(root / "extensions", "subjectAltName=DNS:receiver.test\nextendedKeyUsage=serverAuth\n")
    run(
        "openssl",
        "x509",
        "-req",
        "-in",
        "request",
        "-CA",
        "runner/ca.crt",
        "-CAkey",
        "issuer.key",
        "-CAcreateserial",
        "-days",
        "1",
        "-extfile",
        "extensions",
        "-out",
        "receiver/tls.crt",
        cwd=root,
    )
    (runner / "ca.crt").chmod(0o644)
    key = secrets.token_hex(32)
    write(runner / "key", key)
    write(receiver / "key", key)
    write(receiver / "mode", "429")
    write(receiver / "events", "")
    write(runner / "destination", "https://receiver.test:8443/alerts")
    write(
        runner / "runner.yaml",
        """
listen: 0.0.0.0:8081
plugins:
  - kind: notify_webhook
    config: {allowed_host: receiver.test, timeout_ms: 900}
    secret_files:
      url: file:///fixture/destination
      signing_secret: file:///fixture/key
      private_ca: file:///fixture/ca.crt
""",
    )


@contextmanager
def endpoint():
    host = f"127.0.0.1:{port()}"
    network = "delivery-" + secrets.token_hex(6)
    with ExitStack() as clean:
        root = Path(clean.enter_context(tempfile.TemporaryDirectory()))
        runner, receiver = root / "runner", root / "receiver"
        runner.mkdir()
        runner.chmod(0o755)
        receiver.mkdir()
        credentials(root, receiver, runner)
        run(ENGINE, "network", "create", network)
        clean.callback(run, ENGINE, "network", "rm", network, check=False)

        def launch(name, *args):
            run(ENGINE, "run", "-d", "--network", network, "--name", name, *args)
            clean.callback(run, ENGINE, "rm", "--force", name, check=False)

        script = Path(__file__).resolve().parent / "upstreams/receiver.py"
        launch(
            network + "-peer",
            "--network-alias",
            "receiver.test",
            "-v",
            f"{receiver}:/receiver",
            "-v",
            f"{script}:/server.py:ro",
            PYTHON,
            "python",
            "-B",
            "/server.py",
        )
        launch(
            network + "-runner",
            "-v",
            f"{runner}:/fixture:ro",
            "-p",
            host + ":8081",
            RUNNER,
            "--config",
            "/fixture/runner.yaml",
        )
        wait_for(lambda: get(f"http://{host}/healthz")[0] == 200)
        yield host, receiver


def queue(stack, event, extra=""):
    return stack.sql(
        f"""SELECT event_id FROM infra_outbox WHERE topic='{TOPIC}'
            AND payload_json->>'event_type'='{event}' {extra} ORDER BY created_at"""
    ).splitlines()


def check(stack, provider, receiver):
    def receipts(kind, code):
        return [
            event
            for line in (receiver / "events").read_text().splitlines()
            for event, name, status in [line.split()]
            if name == kind and int(status) == code
        ]

    _, profile, access = stack.actors[0]
    request = {"profileId": profile, "canonicalMediaId": stack.media, "client": {"platform": "test"}}
    rpc(stack.a, "PlaybackService/ResolvePlayback", request, access, "not_found")
    event = "playback.failed"
    wait_for(lambda: len(receipts(event, 429)) == 1)
    [original] = receipts(event, 429)
    wait_for(lambda: queue(stack, event, "AND attempts=1 AND last_error IS NOT NULL") == [original])
    assert (
        stack.sql(
            f"SELECT payload_json=jsonb_build_object('event_type','{event}') AND profile_id IS NULL "
            f"AND plugin_id IS NULL AND canonical_media_id IS NULL FROM infra_outbox WHERE event_id='{original}'"
        )
        == "t"
    )
    assert queue(stack, event, "AND available_at>=created_at+interval '4 seconds'") == [original]
    run(ENGINE, "stop", "-t", "1", stack.containers["a"], stack.containers["b"])
    write(receiver / "mode", "204")
    for key in ("b", "a"):
        run(ENGINE, "start", stack.containers[key])
        wait_for(lambda key=key: get(f"http://{getattr(stack, key)}/readyz")[0] == 200)
    wait_for(lambda: queue(stack, event, "AND attempts>1 AND completed_at IS NOT NULL") == [original])
    assert receipts(event, 204) == [original]
    print("Signed playback failure retried a 429 with the same event ID after both replicas restarted")

    # Exercise the terminal retry boundary without delaying CI for a full
    # backoff cycle. A subsequent failure remains independently deliverable.
    write(receiver / "mode", "429")
    rpc(stack.b, "PlaybackService/ResolvePlayback", request, access, "not_found")
    wait_for(lambda: len(queue(stack, event, "AND attempts=1 AND last_error IS NOT NULL")) == 1)
    [failed] = queue(stack, event, "AND attempts=1 AND last_error IS NOT NULL")
    stack.sql(f"UPDATE infra_outbox SET attempts=7,available_at=NOW() WHERE event_id='{failed}'")
    wait_for(lambda: queue(stack, event, "AND attempts=8 AND dead_lettered_at IS NOT NULL") == [failed])
    write(receiver / "mode", "204")
    rpc(stack.a, "PlaybackService/ResolvePlayback", request, access, "not_found")
    wait_for(lambda: len(queue(stack, event, "AND completed_at IS NOT NULL")) == 2)
    assert failed not in receipts(event, 204) and receipts(event, 429).count(failed) == 2
    print("Retry-After, terminal attempt and independent subsequent delivery passed")

    provider.rest.edit(*MAL, progress=3, score=9, notes="Remote choice")
    stack.library(
        "UpdateLibraryEntry",
        canonicalMediaId=stack.media,
        progressCount=2,
        scoreNormalized=80,
        notes="Local choice",
    )
    stack.sync("mal")
    wait_for(lambda: len(conflicts(stack).get("conflicts", [])) == 3)
    stack.sync("mal")
    event = "sync.conflict"
    wait_for(lambda: len(queue(stack, event, "AND completed_at IS NOT NULL")) == 1)
    assert queue(stack, event) == receipts(event, 204)
    print("Three contested fields produced one signed, content-free review notification")

    event = "plugin.health_degraded"
    worker = "AND payload_json->>'source_plugin_id'='worker_ffmpeg'"
    assert worker_health(stack, "HEALTHY")
    # A paused worker accepts connections but cannot answer. Its normal
    # conversion timeout is two minutes, much longer than the observation.
    run(ENGINE, "pause", stack.containers["worker"])
    try:
        wait_for(lambda: worker_health(stack, "UNHEALTHY"), timeout=20)
        wait_for(lambda: len(queue(stack, event, worker + " AND completed_at IS NOT NULL")) == 1)
    finally:
        run(ENGINE, "unpause", stack.containers["worker"])
    wait_for(lambda: worker_health(stack, "HEALTHY"), timeout=20)
    wait_for(
        lambda: (
            stack.sql("SELECT count(*) FROM notification_incidents WHERE plugin_id='worker_ffmpeg'") == "0"
        )
    )
    [alert] = queue(stack, event, worker)
    assert receipts(event, 204).count(alert) == 1
    print("Both replicas detected a stalled worker, delivered one signed alert and observed recovery")

    run(ENGINE, "stop", "-t", "1", stack.containers["runner"])
    storage = "AND payload_json->>'source_plugin_id'='storage_local'"
    wait_for(lambda: len(queue(stack, event, storage + " AND completed_at IS NOT NULL")) == 1)
    [alert] = queue(stack, event, storage)
    assert receipts(event, 204).count(alert) == 1
    run(ENGINE, "start", stack.containers["runner"])
    wait_for(
        lambda: (
            stack.sql("SELECT count(*) FROM notification_incidents WHERE plugin_id='storage_local'") == "0"
        )
    )
    assert queue(stack, event, storage) == [alert]
    print("One signed storage outage across two replicas and recovery without duplicate events")


def main():
    with endpoint() as (host, receiver), upstreams() as provider, Accounts(provider) as stack:
        stack.core_plugins += f"""
  - id: notify_webhook
    endpoint: http://{host}/plugins/notify_webhook
    categories: [notifications]
    timeout_ms: 3000
"""
        stack.setup()
        check(stack, provider, receiver)


if __name__ == "__main__":
    main()
