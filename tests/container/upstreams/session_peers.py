"""TLS news and local desktop peers for signed production-runner tests."""

import json
import secrets
import socketserver
import ssl
import struct
import threading
from contextlib import ExitStack, contextmanager
from http.server import ThreadingHTTPServer
from zlib import crc32

from run import Providers
from stack import run, write

from .index_fixture import IndexFixture, create_keys
from .index_rows import NZB

CLIENT_ID = "123456789012345678"
ACCOUNT = "234567890123456789"
HEADER = struct.Struct("<II")
FILENAME = "Test.Pattern.S01E01.360p.H264.AAC.SDR.mp4"


class Desktop(socketserver.StreamRequestHandler):
    def send(self, opcode, data):
        raw = json.dumps(data).encode()
        self.wfile.write(HEADER.pack(opcode, len(raw)) + raw)

    def handle(self):
        try:
            self.exchange()
        except (AssertionError, ValueError, KeyError, OSError, struct.error):
            self.server.errors.append("invalid desktop exchange")

    def exchange(self):
        ready = False
        while header := self.rfile.read(HEADER.size):
            opcode, length = HEADER.unpack(header)
            assert 0 < length < 4096
            body = json.loads(self.rfile.read(length))
            if not ready:
                assert opcode == 0 and body == {"client_id": CLIENT_ID, "v": 1}
                self.send(1, {"cmd": "DISPATCH", "evt": "READY", "data": {"v": 1, "user": {"id": ACCOUNT}}})
                ready = True
            elif opcode == 3:
                self.send(4, body)
            else:
                assert opcode == 1 and body["cmd"] == "SET_ACTIVITY"
                activity = body["args"].get("activity")
                if activity:
                    assert activity["details"] == "Test Pattern" and activity["type"] == 3
                    assert set(activity) <= {"details", "state", "type", "timestamps", "assets"}
                    paused = activity["assets"]["small_image"] == "paused"
                    assert ("timestamps" not in activity) == paused
                    self.server.events.append("paused" if paused else "watching")
                else:
                    self.server.events.append("clear")
                if self.server.delay and activity:
                    self.server.delayed.set()
                    assert self.server.release.wait(5)
                self.send(1, {"cmd": "SET_ACTIVITY", "evt": None, "nonce": body["nonce"], "data": activity})


def article(content, part, start, end):
    lines = [
        f"=ybegin part={part} total=2 line=128 size={len(content)} name={FILENAME}".encode(),
        f"=ypart begin={start + 1} end={end}".encode(),
    ]
    raw = content[start:end]
    line = bytearray()
    for original in raw:
        value = (original + 42) % 256
        line.extend([61, value + 64] if value in (0, 9, 10, 13, 61) else [value])
        if len(line) >= 128:
            lines.append(bytes(line))
            line.clear()
    if line:
        lines.append(bytes(line))
    footer = f"=yend size={len(raw)} part={part} pcrc32={crc32(raw):08x}"
    if part == 2:
        footer += f" crc32={crc32(content):08x}"
    lines.append(footer.encode())
    return b"".join((b"." if line.startswith(b".") else b"") + line + b"\r\n" for line in lines)


class News(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            with self.server.tls.wrap_socket(self.request, server_side=True) as connection:
                connection.settimeout(5)
                connection.sendall(b"201 reader service\r\n")
                with connection.makefile("rb") as lines:
                    while line := lines.readline(513):
                        if line == b"QUIT\r\n":
                            connection.sendall(b"205 closing\r\n")
                            return
                        verb, _, key = line[:-2].partition(b" ")
                        if key not in self.server.articles:
                            connection.sendall(b"430 unavailable\r\n")
                        elif verb == b"STAT":
                            connection.sendall(b"223 0 " + key + b"\r\n")
                        elif verb == b"BODY":
                            self.server.bodies.append(key)
                            connection.sendall(
                                b"222 0 " + key + b"\r\n" + self.server.articles[key] + b".\r\n"
                            )
                        else:
                            connection.sendall(b"500 unsupported\r\n")
        except OSError:
            return


class Feed(IndexFixture):
    def _answer(self, path, headers, q):
        reply = super()._answer(path, headers, q)
        if reply[:2] == (200, NZB):
            return 200, NZB, self.nzb, {}
        return reply


class Handler(Providers):
    def do_GET(self):
        if not self.server.feed.handle(self):
            super().do_GET()


def generated_clip(root):
    path = root / "clip.mp4"
    run(
        "ffmpeg",
        "-nostdin",
        "-loglevel",
        "error",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=size=640x360:rate=8",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440",
        "-t",
        "3",
        "-threads",
        "2",
        "-c:v",
        "libx264",
        "-c:a",
        "aac",
        "-g",
        "8",
        "-movflags",
        "+faststart",
        str(path),
    )
    return path.read_bytes()


@contextmanager
def peers(stack):
    with ExitStack() as clean:

        def start(server):
            clean.enter_context(server)
            server.daemon_threads = True
            threading.Thread(target=server.serve_forever, daemon=True).start()
            clean.callback(server.shutdown)
            return server

        runner = stack.root / "runner"
        socket = runner / "discord-ipc-0"
        desktop = start(socketserver.ThreadingUnixStreamServer(str(socket), Desktop))
        desktop.events = []
        desktop.delay = False
        desktop.delayed = threading.Event()
        desktop.release = threading.Event()
        desktop.errors = []
        socket.chmod(0o777)  # The runner UID accesses this socket in a private mount.
        http = start(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
        origin = f"http://127.0.0.1:{http.server_port}"
        create_keys(runner)
        (runner / "newznab_key").chmod(0o644)
        http.feed = Feed(runner, origin + "/gateway", defaults=False, rogue_titles=False)
        http.feed.register("anime", "Test Pattern", {"mal": 102, "anilist": 101}, 1, 1)
        news = start(socketserver.ThreadingTCPServer(("127.0.0.1", 0), News))
        news.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        news.tls.load_cert_chain(stack.root / "pg/server.crt", stack.root / "pg/server.key")
        write(runner / "trust.crt", (stack.root / "core/ca.crt").read_text())
        content = generated_clip(stack.root)
        news.articles = {}
        news.bodies = []
        segments = []
        middle = len(content) // 3
        for index, (begin, end) in enumerate([(0, middle), (middle, len(content))], 1):
            name = secrets.token_hex(8) + "@example.invalid"
            data = article(content, index, begin, end)
            news.articles[f"<{name}>".encode()] = data
            segments.append(f'<segment number="{index}" bytes="{len(data)}">{name}</segment>')
        http.feed.nzb = (
            '<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">'
            f'<file subject="&quot;{FILENAME}&quot; yEnc (1/2)"><segments>'
            + "".join(reversed(segments))
            + "</segments></file></nzb>"
        ).encode()
        stack.runner_plugins = f"""
  - kind: indexer_newznab
    config: {{endpoint: "{origin}/gateway/2/api"}}
    secret_files: {{api_key: "file:///fixture/newznab_key"}}
  - kind: source_nntp
    config:
      host: "127.0.0.1"
      port: {news.server_address[1]}
      stream_base_url: "http://{stack.runner}/plugins/source_nntp/streams"
    secret_files: {{ca: file:///fixture/trust.crt}}
  - kind: presence_discord
    config:
      application_id: "{CLIENT_ID}"
      user_id: "{ACCOUNT}"
      profile_id: "{stack.actors[0][1]}"
      ipc_path: /fixture/discord-ipc-0
"""
        stack.core_plugins = ""
        for plugin, category in [
            ("indexer_newznab", "indexer"),
            ("source_nntp", "source"),
            ("presence_discord", "presence"),
        ]:
            stack.core_plugins += f"""
  - id: {plugin}
    endpoint: http://{stack.runner}/plugins/{plugin}
    categories: [{category}]
    circuit_breaker: {{failure_threshold: 3, cooldown_seconds: 5}}
"""
        stack.launch(origin)
        stack.seed()
        yield desktop, http.feed, news, content
