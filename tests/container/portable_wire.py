"""Connect JSON envelopes and independent verification of portable user data."""

import base64
import hashlib
import io
import json
import os
import struct
import tarfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from stack import run

KEEP = "IMPORT_MERGE_POLICY_KEEP_EXISTING"
PREFER = "IMPORT_MERGE_POLICY_PREFER_ARCHIVE"
FAIL = "IMPORT_MERGE_POLICY_FAIL_ON_CONFLICT"
NAMES = {
    "profiles",
    "library_entries",
    "custom_lists",
    "watched_episodes",
    "playback_progress",
    "playback_preferences",
    "canonical_media_refs",
}


def encode(messages):
    frames = bytearray()
    for message in messages:
        raw = json.dumps(message, separators=(",", ":")).encode()
        frames += struct.pack(">BI", 0, len(raw)) + raw
    return bytes(frames)


def send(address, method, messages, access, expected=None):
    path = f"http://{address}/suyori.api.v1.DataPortabilityService/{method}"
    headers = {"Content-Type": "application/connect+json", "Connect-Protocol-Version": "1"}
    if access:
        headers["Authorization"] = "Bearer " + access
    try:
        response = urlopen(Request(path, encode(messages), headers), timeout=45)
    except HTTPError as exc:
        response = exc
    return receive(response, method, expected)


def receive(response, method, expected):
    with response:
        if response.headers.get_content_type() == "application/json":
            code = json.load(response)["code"]
            assert code == expected, f"{method} returned {code}"
            return
        assert response.headers.get_content_type() == "application/connect+json"
        parts = []
        while header := response.read(5):
            flags, size = struct.unpack(">BI", header)
            assert size <= 2**21
            item = json.loads(response.read(size))
            if flags == 2:
                assert not response.read(1)
                actual = item.get("error", {}).get("code")
                assert actual == expected, f"{method} returned {actual}, expected {expected}"
                if expected:
                    assert not parts
                    return
                return parts
            assert flags == 0
            parts.append(item)
        raise AssertionError(f"{method} omitted its end envelope")


def export(address, access, profile=None, expected=None, large=False):
    request = {"profileId": profile} if profile is not None else {}
    parts = send(address, "ExportUserData", [request], access, expected)
    if expected:
        return
    chunks = [base64.b64decode(p["archiveChunk"], validate=True) for p in parts]
    assert chunks and all(0 < len(c) <= 65536 for c in chunks)
    if large:
        assert len(chunks) > 1
    return b"".join(chunks)


def chunks(data):
    return [
        {"archiveChunk": base64.b64encode(data[i : i + 16384]).decode()} for i in range(0, len(data), 16384)
    ]


def restore(address, access, archive, policy=FAIL, *, dry=False, profile=None, expected=None):
    options = {"mergePolicy": policy, "dryRun": dry}
    if profile is not None:
        options["profileId"] = profile
    result = send(address, "ImportUserData", [{"options": options}, *chunks(archive)], access, expected)
    if expected:
        return
    [row] = result
    assert row["archiveId"] and bool(row.get("dryRun")) == dry
    return tuple(int(row.get(key + "Records", 0)) for key in ("inserted", "updated", "skipped"))


def members(archive):
    raw = run("zstd", "-qd", "-c", stdin=archive)
    with tarfile.open(mode="r:", fileobj=io.BytesIO(raw)) as tar:
        files = {part.name: tar.extractfile(part).read() for part in tar if part.isfile()}
        assert len(files) == len(tar.getmembers())
    return files


def pack(files, extra=None):
    tar = io.BytesIO()
    with tarfile.open(mode="w:", fileobj=tar, format=tarfile.GNU_FORMAT) as output:
        for name, data in files.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            output.addfile(member, io.BytesIO(data))
        if extra is not None:
            output.addfile(extra)
    return run("zstd", "-q", "-c", stdin=tar.getvalue())


def edit(archive, name, change):
    files = members(archive)
    manifest = json.loads(files["manifest.json"])
    [spec] = [item for item in manifest["streams"] if item["record_type"] == name]
    rows = [json.loads(line) for line in files[spec["path"]].splitlines()]
    change(rows)
    raw = b"".join(json.dumps(row).encode() + b"\n" for row in rows)
    files[spec["path"]] = raw
    spec.update(record_count=len(rows), sha256=hashlib.sha256(raw).hexdigest())
    files["manifest.json"] = json.dumps(manifest).encode()
    return pack(files)


def inspect(archive, root, scope, forbidden=()):
    files = members(archive)
    for value in forbidden:
        assert all(value.encode() not in raw for raw in files.values())
    manifest = json.loads(files.pop("manifest.json"))
    assert manifest["scope"] == scope and manifest["includes_secrets"] is False
    assert manifest["kind"] == "ExportArchiveManifest" and manifest["apiVersion"] == "suyori.io/v1"
    assert len(files) == len(manifest["streams"]) == len(NAMES)
    result = {}
    for spec in manifest["streams"]:
        name = spec["record_type"]
        assert spec["path"] == f"data/{name}.ndjson"
        raw = files.pop(spec["path"])
        assert hashlib.sha256(raw).hexdigest() == spec["sha256"]
        assert len(raw.splitlines()) == spec["record_count"]
        result[name] = [json.loads(line) for line in raw.splitlines()]
    assert set(result) == NAMES
    if binary := os.environ.get("SUYORI_CLI"):
        path = root / "viewer.tar.zst"
        path.write_bytes(archive)
        report = json.loads(run(binary, "verify-export", str(path), "--json"))
        assert report["archive_id"] == manifest["archive_id"] and report["includes_secrets"] is False
        assert report["scope"] == scope and len(report["streams"]) == len(NAMES)
        path.unlink()
        print(f"CLI verified all seven {scope} streams")
    return result
