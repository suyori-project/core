"""Generate and verify selected media and standalone sheets using the system decoder."""

import json

from assets import ffmpeg, fixtures
from stack import get, run


def inspect(path):
    return json.loads(run("ffprobe", "-v", "error", "-show_streams", "-of", "json", str(path)))["streams"]


def make_files(stack):
    font = fixtures(stack)
    media = stack.root / "runner" / "media"
    next(media.glob("*.mkv")).rename(stack.root / "chapters.mkv")
    backup = media / "test_pattern_101_e01_720p_h264_aac.mp4"
    ffmpeg(
        "-i",
        stack.root / "primary.mp4",
        "-c:v",
        "copy",
        "-ac",
        "6",
        "-c:a",
        "aac",
        "-t",
        "2",
        backup,
    )
    # Force both an index seek and a seek back to packet data on a short input.
    data = backup.read_bytes()
    assert data.index(b"moov") > data.index(b"mdat")
    assert inspect(backup)[1]["channels"] == 6
    target = media / "test_pattern_101_e01_1080p_AV1_AAC.mkv"
    pattern = [
        "-f",
        "lavfi",
        "-i",
        "testsrc2=size=320x240:rate=12",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440",
    ]
    # Deliberately misleading audio hint. Only the selected file can prove
    # the actual codec and languages. Its untrusted title must stay private.
    ffmpeg(
        *pattern,
        "-i",
        stack.root / "styled.ass",
        "-t",
        "6",
        "-map",
        "0:v",
        "-map",
        "1:a",
        "-map",
        "1:a",
        "-map",
        "2:s",
        "-metadata:s:a:0",
        "language=jpn",
        "-metadata:s:a:1",
        "language=eng",
        "-metadata:s:a:0",
        "title=untrusted-track-name",
        "-metadata:s:s:0",
        "language=eng",
        "-c:v",
        "libaom-av1",
        "-cpu-used",
        "8",
        "-threads",
        "2",
        "-crf",
        "26",
        "-b:v",
        "0",
        "-c:a",
        "libopus",
        "-c:s",
        "ass",
        "-attach",
        font,
        "-metadata:s:t:0",
        "mimetype=application/x-truetype-font",
        target,
    )
    streams = inspect(target)
    assert [s["codec_name"] for s in streams[:4]] == ["av1", "opus", "opus", "ass"]
    assert streams[4]["codec_type"] == "attachment"
    for name, encoder, profile in [
        ("e02_hevc_aac", ["-c:v", "libx265", "-x265-params", "pools=1:frame-threads=1"], "Main 10"),
        ("e03_h264_aac", ["-c:v", "libx264", "-threads", "2"], "High 10"),
    ]:
        path = media / f"test_pattern_101_{name}.mp4"
        ffmpeg(
            *pattern,
            "-t",
            "4",
            *encoder,
            "-pix_fmt",
            "yuv420p10le",
            "-c:a",
            "aac",
            "-movflags",
            "+faststart",
            path,
        )
        video = inspect(path)[0]
        assert video["profile"] == profile and video["pix_fmt"] == "yuv420p10le"
    for path in media.iterdir():
        path.chmod(0o644)
    return target


def decode(stack, stream, captions=False):
    path = stack.root / "received"
    status, data = get(stream["streamUrl"])
    assert status == 200 and data
    path.write_bytes(data)

    def frames(*filters):
        return ffmpeg(
            "-i",
            path,
            "-ss",
            "1",
            "-an",
            *filters,
            "-frames:v",
            "2",
            "-threads:v",
            "1",
            "-pix_fmt",
            "rgb24",
            "-f",
            "rawvideo",
            "-",
        )

    plain = frames()
    n = 320 * 240 * 3
    assert len(plain) == 2 * n and plain[:n] != plain[n:] and max(plain) > 120
    if captions:
        assert plain != frames("-vf", f"subtitles={path}")
    return inspect(path)[0]


def sheet_urls(stack, result):
    sheet = result["trickplay"]
    sprite = get(sheet["spriteUrls"][0])[1]
    index = get(sheet["vttUrl"])[1]
    assert sprite.startswith(bytes.fromhex("ffd8")) and len(sprite) > 512
    assert index.startswith(b"WEBVTT") and b"#xywh=" in index
    path = stack.root / "tile.jpg"
    path.write_bytes(sprite)
    rgb = ffmpeg(
        "-i",
        path,
        "-vf",
        f"crop={sheet['tileWidth']}:{sheet['tileHeight']}:0:0",
        "-frames:v",
        "1",
        "-threads:v",
        "1",
        "-pix_fmt",
        "rgb24",
        "-f",
        "rawvideo",
        "-",
    )
    assert len(rgb) == sheet["tileWidth"] * sheet["tileHeight"] * 3 and max(rgb) > 120
    return [sheet["vttUrl"], *sheet["spriteUrls"]]
