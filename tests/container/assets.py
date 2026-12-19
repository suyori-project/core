"""Verify real HDR video, styled subtitles, chapters and signed trickplay assets."""

import json
from pathlib import Path
from urllib.error import HTTPError

from stack import get, run

WORKER_ASSETS = "ghcr.io/suyori-project/worker-ffmpeg@sha256:592db43579d73785a0d9d1e0db641c5bd0ca39cb7ce3a3ca420c7a99cd88d71c"


def ffmpeg(*args):
    return run("ffmpeg", "-nostdin", "-loglevel", "error", "-threads", "2", *map(str, args))


def fixtures(stack):
    root = stack.root
    pattern = [
        "-f",
        "lavfi",
        "-i",
        "testsrc2=size=320x240:rate=12",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440",
        "-t",
        "4",
        "-c:a",
        "aac",
    ]
    ffmpeg(*pattern, "-c:v", "libx264", "-threads", "2", "-g", "12", root / "primary.mp4")
    ffmpeg(
        *pattern,
        "-c:v",
        "libx265",
        "-x265-params",
        "pools=1:frame-threads=1:hdr10=1:colorprim=bt2020:transfer=smpte2084:colormatrix=bt2020nc",
        "-pix_fmt",
        "yuv420p10le",
        "-color_primaries",
        "bt2020",
        "-color_trc",
        "smpte2084",
        "-colorspace",
        "bt2020nc",
        root / "hdr.mp4",
    )
    ffmpeg("-i", root / "primary.mp4", "-c", "copy", root / "incompatible.mkv")
    (root / "backup.mp4").write_bytes((root / "primary.mp4").read_bytes())
    (root / "styled.ass").write_text("""[Script Info]
ScriptType: v4.00+
PlayResX: 320
PlayResY: 240
[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,DejaVu Sans,24,&H0000FFFF,&H000000FF,&H00000000,&H00000000,-1,0,0,0,100,100,0,0,1,2,0,2,10,10,20,1
[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
Dialogue: 0,0:00:00.10,0:00:03.90,Default,,0,0,0,,Styled caption
""")
    (root / "chapters.ffmeta").write_text(""";FFMETADATA1
[CHAPTER]
TIMEBASE=1/1000
START=0
END=2000
title=Opening
[CHAPTER]
TIMEBASE=1/1000
START=2000
END=4000
title=Part Two
""")
    font = Path(run("fc-match", "-f", "%{file}", "DejaVu Sans").decode())
    target = root / "runner" / "media" / "test_pattern_101_e01_240p_h264_aac.mkv"
    ffmpeg(
        "-i",
        root / "primary.mp4",
        "-i",
        root / "styled.ass",
        "-i",
        root / "chapters.ffmeta",
        "-map",
        "0",
        "-map",
        "1",
        "-map_metadata",
        "2",
        "-map_chapters",
        "2",
        "-c",
        "copy",
        "-metadata:s:s:0",
        "language=eng",
        "-attach",
        font,
        "-metadata:s:t:0",
        "mimetype=application/x-truetype-font",
        target,
    )
    target.chmod(0o644)
    return font


def inspect_hdr(stack, url):
    target = stack.root / "received.mp4"
    target.write_bytes(get(url)[1])
    probe = json.loads(
        run("ffprobe", "-v", "error", "-select_streams", "v:0", "-show_streams", "-of", "json", str(target))
    )["streams"][0]
    assert probe["codec_name"] == "hevc"
    assert probe["color_transfer"] == "smpte2084" and probe["color_primaries"] == "bt2020"
    assert max(ffmpeg("-ss", "1", "-i", target, "-an", "-frames:v", "1", "-f", "rawvideo", "-")) > 50


def inspect_assets(stack, font, result):
    stream = result["primaryStream"]
    assert stream["deliveryMode"] == "DELIVERY_MODE_LOSSLESS_REMUX"
    assert [c["title"] for c in result["chapters"]] == ["Opening", "Part Two"]
    assert abs(result["chapters"][1]["startSeconds"] - 2) < 0.1
    track = next(t for t in result["subtitles"] if t["format"] == "ass")
    assert track["sourcePluginId"] == "worker_ffmpeg" and track["fontUrls"] == result["fontUrls"]
    assert get(track["fontUrls"][0])[1] == font.read_bytes()
    captions = get(track["url"])[1]
    assert b"Styled caption" in captions and b"DejaVu Sans" in captions
    root = stack.root
    (root / "track.ass").write_bytes(captions)
    fonts = root / "fonts"
    fonts.mkdir()
    (fonts / "extracted.ttf").write_bytes(get(track["fontUrls"][0])[1])
    output = root / "out.mp4"
    output.write_bytes(get(stream["streamUrl"])[1])

    def frame(*filters):
        return ffmpeg(
            "-i",
            output,
            "-ss",
            "1",
            "-an",
            *filters,
            "-frames:v",
            "1",
            "-pix_fmt",
            "rgb24",
            "-f",
            "rawvideo",
            "-",
        )

    plain = frame()
    assert len(plain) == 320 * 240 * 3 and plain != frame(
        "-vf", f"subtitles={root / 'track.ass'}:fontsdir={fonts}"
    )

    sheet = result["trickplay"]
    picture = get(sheet["spriteUrls"][0])[1]
    vtt = get(sheet["vttUrl"])[1]
    assert picture.startswith(bytes.fromhex("ffd8")) and b"WEBVTT" in vtt and b"#xywh=" in vtt
    target = root / "sheet.jpg"
    target.write_bytes(picture)
    tile = ffmpeg(
        "-i",
        target,
        "-vf",
        f"crop={sheet['tileWidth']}:{sheet['tileHeight']}:0:0",
        "-frames:v",
        "1",
        "-pix_fmt",
        "rgb24",
        "-f",
        "rawvideo",
        "-",
    )
    assert len(tile) == sheet["tileWidth"] * sheet["tileHeight"] * 3 and max(tile) > 120
    return [stream["streamUrl"], track["url"], *track["fontUrls"], *sheet["spriteUrls"], sheet["vttUrl"]]


def revoked(urls):
    for url in urls:
        try:
            get(url)
        except HTTPError as e:
            assert e.code in (403, 404, 410)
        else:
            raise AssertionError("worker asset still available after stop")
