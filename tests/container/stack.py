"""Isolated Linux container stack for Core integration tests."""

import hashlib
import json
import os
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ENGINE = os.environ.get("CONTAINER_ENGINE", "docker")
CORE = os.environ.get("CORE_IMAGE", "suyori-core:test")
RUNNER = os.environ.get(
    "RUNNER_IMAGE",
    "ghcr.io/suyori-project/plugin-runner@sha256:2ffc5f9fda3c6455a8327068c2c193c8065c1e42292b76836794f2149ef0f91f",
)
WORKER = os.environ.get(
    "WORKER_IMAGE",
    "ghcr.io/suyori-project/worker-ffmpeg@sha256:a65ed15a5fe472244cceec7ef1fb4f53f336fe482bc26d3e0133e39211d4d274",
)
RELAY = os.environ.get(
    "RELAY_IMAGE",
    "ghcr.io/suyori-project/media-relay@sha256:4d858e8af85469e02eaef6e7cbc81042140a6961a35a0484e94180c1009cacce",
)
ORIGIN = "https://player.example.org"


def run(*args, stdin=None, check=True, **kwargs):
    return subprocess.run(args, check=check, input=stdin, capture_output=True, timeout=90, **kwargs).stdout


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def get(url, **headers):
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=15) as response:
        return response.status, response.read()


def wait_for(probe, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if probe():
                return
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(0.2)
    raise AssertionError("service or database condition timed out")


def rpc(address, method, body, bearer=None, error=None, namespace="api"):
    url = f"http://{address}/suyori.{namespace}.v1.{method}"
    headers = {"Content-Type": "application/json", "Connect-Protocol-Version": "1"}
    if bearer:
        headers["Authorization"] = f"Bearer {bearer}"
    request = urllib.request.Request(url, data=json.dumps(body).encode(), headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=125) as response:
            result = json.load(response)
    except urllib.error.HTTPError as exc:
        code = json.load(exc)["code"]
        if code == error:
            return
        raise AssertionError(f"{method} failed with {code}") from None
    assert error is None, f"{method} accepted a request that should fail"
    return result


def write(path, text):
    path.write_text(text)
    path.chmod(0o644)  # Mounted from inside a private temporary directory.


class Stack:
    def __init__(self, *, worker_image=WORKER, runner_plugins="", core_plugins=""):
        self.worker_image = worker_image
        self.runner_plugins = runner_plugins
        self.core_plugins = core_plugins
        self.name = "core-test-" + secrets.token_hex(6)
        self.files = tempfile.TemporaryDirectory()
        self.root = Path(self.files.name)
        self.containers = {}
        self.a, self.b, self.ops_a, self.ops_b, self.control_a, self.control_b, self.media_relay, self.runner, self.worker = [
            f"127.0.0.1:{port()}" for _ in range(9)
        ]
        self.db = port()
        self.media = str(uuid.uuid4())
        self.episodes = [str(uuid.uuid4()) for _ in range(3)]
        self.actors = [(str(uuid.uuid4()), str(uuid.uuid4()), secrets.token_urlsafe(40)) for _ in range(3)]

    def __enter__(self):
        for directory in ["pg", "core", "runner", "runner/media"]:
            (self.root / directory).mkdir(mode=0o755)
            (self.root / directory).chmod(0o755)
        return self

    def __exit__(self, *_):
        for name in reversed(list(self.containers.values())):
            run(ENGINE, "rm", "--force", name, check=False)
        self.files.cleanup()

    def start(self, key, *args):
        name = f"{self.name}-{key}"
        run(ENGINE, "run", "-d", "--network=host", "--name", name, *args)
        self.containers[key] = name

    def mount(self, directory):
        return f"{self.root / directory}:/fixture:ro"

    def sql(self, query):
        return (
            run(
                ENGINE,
                "exec",
                "-i",
                self.containers["db"],
                "psql",
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "postgres",
                "-p",
                str(self.db),
                stdin=query.encode(),
            )
            .decode()
            .strip()
        )

    def postgres(self):
        pg = self.root / "pg"
        core = self.root / "core"
        password = secrets.token_hex(32)
        write(pg / "password", password)
        write(core / "key", secrets.token_hex(48))
        write(core / "session", secrets.token_hex(48))
        write(core / "relay-key", secrets.token_hex(32))
        write(core / "relay-auth", secrets.token_hex(32))
        run(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=Core Test CA",
            "-out",
            str(core / "ca.crt"),
            "-keyout",
            str(self.root / "ca.key"),
        )
        write(self.root / "ext", "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
        run(
            "openssl",
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
            "-out",
            str(self.root / "request"),
            "-keyout",
            str(pg / "server.key"),
        )
        run(
            "openssl",
            "x509",
            "-req",
            "-in",
            str(self.root / "request"),
            "-CA",
            str(core / "ca.crt"),
            "-CAkey",
            str(self.root / "ca.key"),
            "-CAcreateserial",
            "-days",
            "1",
            "-out",
            str(pg / "server.crt"),
            "-extfile",
            str(self.root / "ext"),
        )
        for path in [pg / "server.crt", core / "ca.crt"]:
            path.chmod(0o644)
        write(
            core / "dsn",
            f"postgres://postgres:{password}@127.0.0.1:{self.db}/postgres?sslrootcert=/fixture/ca.crt",
        )
        self.start(
            "db",
            "-v",
            self.mount("pg"),
            "-e",
            "POSTGRES_PASSWORD_FILE=/fixture/password",
            "docker.io/library/postgres:17-alpine",
            "sh",
            "-ec",
            "cp /fixture/server.key /tmp/server.key && chmod 600 /tmp/server.key && "
            "chown postgres:postgres /tmp/server.key && "
            f"exec docker-entrypoint.sh postgres -p {self.db} -c listen_addresses=127.0.0.1 "
            "-c ssl=on -c ssl_cert_file=/fixture/server.crt -c ssl_key_file=/tmp/server.key",
        )
        wait_for(lambda: self.sql("SELECT 1") == "1")

    def rust_integration(self):
        # The DSN stays in private temporary files. Only its path enters the test environment.
        core = self.root / "core"
        host_dsn = self.root / "host-dsn"
        dsn = (core / "dsn").read_text().replace("/fixture/ca.crt", str(core / "ca.crt"))
        host_dsn.write_text(dsn + "&sslmode=verify-full")
        subprocess.run(
            [
                "cargo",
                "test",
                "-p",
                "suyori-server",
                "--lib",
                "--locked",
                "--",
                "integration::",
                "--include-ignored",
            ],
            env={**os.environ, "SUYORI_TEST_DATABASE_DSN_FILE": str(host_dsn)},
            check=True,
            timeout=1200,
        )

    def launch(self, providers):
        runner = self.root / "runner"
        write(runner / "signing", secrets.token_hex(48))
        write(
            runner / "runner.yaml",
            f"""
listen: "{self.runner}"
plugins:
  - kind: metadata_anilist
    config: {{graphql_url: "{providers}/graphql"}}
  - kind: storage_local
    config:
      root_dir: /fixture/media
      url_base: http://{self.runner}/plugins/storage_local/files
    secret_files: {{signing_key: "file:///fixture/signing"}}
  - kind: enrichment_aniskip
    config: {{api_base_url: "{providers}"}}
{self.runner_plugins}
""",
        )
        self.start("runner", "-v", self.mount("runner"), RUNNER, "--config", "/fixture/runner.yaml")
        self.start(
            "worker",
            "-e",
            f"SUYORI_LISTEN_ADDR={self.worker}",
            "-e",
            f"SUYORI_WORKER_PUBLIC_BASE_URL=http://{self.worker}",
            "-e",
            f"SUYORI_MEDIA_RELAY_ORIGIN=http://{self.media_relay}",
            "-e",
            "SUYORI_WORKER_STARTUP_TIMEOUT_SECS=90",
            self.worker_image,
        )
        for address in [self.runner, self.worker]:
            wait_for(lambda address=address: get(f"http://{address}/healthz")[0] == 200)
        for name, public, ops in [("a", self.a, self.ops_a), ("b", self.b, self.ops_b)]:
            write(self.root / "core" / name, self.config(public, ops))
            self.start(name, "-v", self.mount("core"), CORE, "--config", f"/fixture/{name}")
            wait_for(lambda public=public: get(f"http://{public}/readyz")[0] == 200)
        self.start(
            "media_relay",
            "-v",
            self.mount("core"),
            "-e",
            f"SUYORI_MEDIA_RELAY_LISTEN={self.media_relay}",
            "-e",
            f"SUYORI_MEDIA_RELAY_CONTROL_ENDPOINT=http://{self.control_a}",
            "-e",
            "SUYORI_MEDIA_RELAY_TICKET_SIGNING_KEY_FILE=file:///fixture/relay-key",
            "-e",
            "SUYORI_MEDIA_RELAY_CONTROL_AUTH_TOKEN_FILE=file:///fixture/relay-auth",
            "-e",
            "SUYORI_MEDIA_RELAY_INSTANCE_ID=relay-test-1",
            "-e",
            f"SUYORI_MEDIA_RELAY_CORS_ALLOW_ORIGINS={ORIGIN}",
            RELAY,
        )
        wait_for(lambda: get(f"http://{self.media_relay}/readyz")[0] == 200)
        assert (
            self.sql(
                "SELECT count(*)>=4 AND bool_and(ssl) FROM pg_stat_ssl JOIN pg_stat_activity USING(pid) WHERE client_addr IS NOT NULL"
            )
            == "t"
        )
        print("Two Core replicas connected to PostgreSQL over verified TLS", flush=True)

    def config(self, public, ops):
        control = self.control_a if public == self.a else self.control_b
        return f"""
apiVersion: suyori.io/v1
kind: ServerConfig
server:
  public_listen: "{public}"
  ops_listen: "{ops}"
  cors_allowed_origins: ["{ORIGIN}"]
  ha_mode: true
database:
  postgres: {{dsn_file: file:///fixture/dsn, tls_mode: verify-full}}
security:
  token_encryption_key_file: file:///fixture/key
  session_signing_key_file: file:///fixture/session
media_relay:
  public_base_url: "http://{self.media_relay}/media"
  internal_base_url: "http://{self.media_relay}/media"
  control_listen: "{control}"
  control_endpoint: "http://{control}"
  ticket_signing_key_file: "file:///fixture/relay-key"
  control_auth_token_file: "file:///fixture/relay-auth"
  ticket_ttl_seconds: 900
infrastructure:
  event_bus: {{backend: postgres}}
  client_transport: {{backend: websocket, heartbeat_seconds: 5}}
  distributed_cache: {{backend: postgres}}
  presence_store: {{backend: postgres}}
  outbox_queue: {{backend: postgres}}
  lease_coordinator: {{backend: postgres}}
plugins:
  - id: storage_local
    endpoint: http://{self.runner}/plugins/storage_local
    categories: [storage]
  - id: metadata_anilist
    endpoint: http://{self.runner}/plugins/metadata_anilist
    categories: [metadata]
  - id: enrichment_aniskip
    endpoint: http://{self.runner}/plugins/enrichment_aniskip
    categories: [playback_enrichment]
  - id: worker_ffmpeg
    endpoint: http://{self.worker}
    categories: [playback_transform]
    timeout_ms: 120000
    circuit_breaker: {{failure_threshold: 2, cooldown_seconds: 5}}
{self.core_plugins}
ranking_profiles:
  cached:
    cached_only: true
    allowed_protocols: [storage_path]
delivery_policies:
  remux:
    allow_lossless_remux: true
    allow_audio_transcode: true
    allow_video_transcode: true
    preserve_ass_subtitles: false
    preserve_embedded_fonts: false
    preserve_chapters: false
    preserve_hdr_metadata: true
    preferred_hw_accel: [none]
    max_concurrent_transforms: 1
    resolution_deadline_ms: 90000
"""

    def seed(self):
        sql = f"""BEGIN;
            INSERT INTO canonical_media(canonical_id,domain,primary_title,total_episodes)
            VALUES ('{self.media}','anime','Test Pattern',3);
        """
        for provider, value in [("anilist", 101), ("mal", 102)]:
            sql += f"INSERT INTO media_external_ids(canonical_id,provider,domain,external_value,source_plugin_id) VALUES ('{self.media}','{provider}','anime','{value}','metadata_anilist');"
        for n, ep in enumerate(self.episodes, 1):
            sql += f"INSERT INTO canonical_episodes (canonical_episode_id,canonical_media_id,kind,season_number,episode_number) VALUES ('{ep}','{self.media}','regular',1,{n});"
        sql += f"""UPDATE canonical_episodes SET titles_json='[{{"language":"en","value":"Existing title"}}]' WHERE canonical_episode_id='{self.episodes[1]}';"""
        for user, profile, access in self.actors:
            digest = hashlib.sha256(access.encode()).hexdigest()
            sql += f"""
            INSERT INTO users(user_id,identity_plugin_id,external_subject,username,display_name)
            VALUES ('{user}','identity_oidc','{user}','viewer','Viewer');
            INSERT INTO profiles(profile_id,user_id,name,is_default) VALUES ('{profile}','{user}','Viewer',true);
            INSERT INTO user_sessions(session_id,user_id,identity_plugin_id,access_token_hash,expires_at)
            VALUES ('{uuid.uuid4()}','{user}','identity_oidc',decode('{digest}','hex'),now()+interval '1 hour');
            """
        self.sql(sql + "COMMIT;")
