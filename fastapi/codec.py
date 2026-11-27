"""libvips CLI backend shared in behavior with the Rust benchmark service."""

import asyncio
from contextlib import suppress
from hashlib import sha256
import os
from pathlib import Path
import struct
from uuid import uuid4

MAX_INPUT = 20_000_000
MIN_TARGET = 500_000

# Extension, media type, libvips loader, quality control, browser inline.
FORMATS = {
    "jpeg": ("jpg", "image/jpeg", "jpegload", True, True),
    "png": ("png", "image/png", "pngload", False, True),
    "webp": ("webp", "image/webp", "webpload", True, True),
    "avif": ("avif", "image/avif", "heifload", True, True),
    "heic": ("heic", "image/heic", "heifload", True, False),
    "tiff": ("tiff", "image/tiff", "tiffload", False, False),
    "bmp": ("bmp", "image/bmp", "magickload", False, True),
    "ico": ("ico", "image/vnd.microsoft.icon", "magickload", False, True),
    "jp2": ("jp2", "image/jp2", "jp2kload", True, False),
    "jxl": ("jxl", "image/jxl", "jxlload", True, False),
    "psd": ("psd", "image/vnd.adobe.photoshop", "magickload", False, False),
}
EXPENSIVE = {"avif", "heic", "jp2", "jxl"}


class Problem(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status
        self.code = code


def identify(data):
    if data.startswith(b"\xff\xd8\xff"):
        return "jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        container(data, False)
        return "png"
    if data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        container(data, True)
        return "webp"
    if data[4:8] == b"ftyp":
        size = min(256, int.from_bytes(data[:4], "big"))
        marks = {data[offset:offset + 4] for offset in range(8, size - 3, 4) if offset != 12}
        if marks & {b"avis", b"msf1", b"hevc", b"hevx"}:
            raise Problem(422, "multi_frame_or_page")
        if b"avif" in marks:
            return "avif"
        if marks & {b"heic", b"heix"}:
            return "heic"
    if data.startswith((b"II*\0", b"MM\0*", b"II+\0", b"MM\0+")):
        return "tiff"
    if data.startswith(b"BM"):
        return "bmp"
    if data.startswith(b"\0\0\x01\0"):
        if int.from_bytes(data[4:6], "little") > 1:
            raise Problem(422, "multi_frame_or_page")
        return "ico"
    if data.startswith(b"\xff\x4f\xff\x51"):
        return "jp2"
    if data.startswith(b"\0\0\0\x0cjP  \r\n\x87\n"):
        check_jp2(data)
        return "jp2"
    if data.startswith((b"\xff\x0a", b"\0\0\0\x0cJXL \r\n\x87\n")):
        return "jxl"
    if data.startswith(b"8BPS"):
        return "psd"
    raise Problem(415, "unsupported_input_format")


def check_jp2(data):
    position, streams = 12, 0
    file_type = False
    while position < len(data):
        if len(data) - position < 8:
            raise Problem(422, "invalid_image")
        length, marker = struct.unpack_from(">I4s", data, position)
        header = 8
        if length == 0:
            length = len(data) - position
        elif length == 1:
            header = 16
            if len(data) - position < header:
                raise Problem(422, "invalid_image")
            length = struct.unpack_from(">Q", data, position + 8)[0]
        if not header <= length <= len(data) - position:
            raise Problem(422, "invalid_image")
        if marker == b"ftyp":
            if length < header + 4 or data[position + header:position + header + 4] != b"jp2 ":
                raise Problem(415, "unsupported_input_format")
            file_type = True
        if marker == b"jp2c":
            streams += 1
            if streams > 1:
                raise Problem(422, "multi_frame_or_page")
        position += length
    if not file_type or streams != 1:
        raise Problem(422, "invalid_image")


def container(data, webp):
    position = 12 if webp else 8
    frames = 0
    while position + 8 <= len(data):
        head = data[position:position + 8]
        kind, size = struct.unpack("<4sI" if webp else ">I4s", head)
        if not webp:
            kind, size = size, kind
        end = position + size + 8
        if end > len(data):
            break
        if kind in (b"ANMF", b"fcTL"):
            frames += 1
        if frames > 1 or kind == b"ANIM" or (kind == b"acTL" and int.from_bytes(data[position + 8:position + 12], "big") > 1):
            raise Problem(422, "multi_frame_or_page")
        if kind == b"IEND" and end + 4 <= len(data) and size == 0:
            return
        position = end + (size % 2 if webp else 4)
    if not webp or position != len(data):
        raise Problem(422, "invalid_image")


def hash_file(path):
    digest = sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def persist(root, original, final):
    source, target = root / original, root / final
    target.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as file:
        os.fsync(file.fileno())
    os.replace(source, target)
    for directory in {source.parent, target.parent, target.parent.parent}:
        sync_directory(directory)


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Codec:
    def __init__(self, root, max_pixels, max_memory, max_output):
        self.root = root
        self.max_pixels = max_pixels
        self.max_memory = max_memory
        self.max_output = max_output
        self.vips = os.getenv("IMAGE_VIPS", "vips")
        self.vipsheader = os.getenv("IMAGE_VIPSHEADER", "vipsheader")
        self.env = dict(os.environ, VIPS_CONCURRENCY=os.getenv("IMAGE_VIPS_THREADS", "1"),
                        OMP_NUM_THREADS="1", TMPDIR=str(root / "scratch"))
        self.read = set()
        self.write = set()
        self.webp_size = False

    async def command(self, executable, *args):
        process = await asyncio.create_subprocess_exec(executable, *args, cwd=self.root, env=self.env,
                                                       stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            async with asyncio.timeout(30):
                output, _ = await process.communicate()
        except (TimeoutError, asyncio.CancelledError):
            if process.returncode is None:
                with suppress(ProcessLookupError):
                    process.kill()
            await process.wait()
            raise
        return process.returncode, output.decode(errors="replace")

    async def startup(self):
        _, operations = await self.command(self.vips, "-l")
        self.read = {key for key, (_, _, loader, _, _) in FORMATS.items() if f" ({loader})," in operations}
        _, usage = await self.command(self.vips, "webpsave", "--help-operation")
        self.webp_size = "--target-size" in usage
        source = "scratch/startup.png"
        code, _ = await self.command(self.vips, "black", source, "16", "16", "--bands", "3")
        if code:
            raise RuntimeError("Could not generate libvips capability fixture")
        try:
            for item in sorted(self.read - {"psd"}):
                candidate = f"scratch/startup-{item}.{FORMATS[item][0]}"
                try:
                    if await self.encode(source, candidate, item, 80 if FORMATS[item][3] else None) and (await self.probe(candidate))["format"] == item:
                        self.write.add(item)
                except Problem:
                    pass
                finally:
                    (self.root / candidate).unlink(missing_ok=True)
        finally:
            (self.root / source).unlink(missing_ok=True)
        if "webp" not in self.write:
            raise RuntimeError("libvips must support WebP encoding")

    async def probe(self, relative):
        data = await asyncio.to_thread((self.root / relative).read_bytes)
        return await self.header(relative, identify(data))

    async def header(self, relative, kind):
        _, _, loader, _, _ = FORMATS[kind]
        if kind not in self.read:
            raise Problem(415, "unsupported_input_format")
        code, text = await self.command(self.vipsheader, "-a", relative)
        if code:
            raise Problem(422, "invalid_image")
        fields = dict(line.split(": ", 1) for line in text.splitlines() if ": " in line)
        if fields.get("vips-loader") != loader:
            raise Problem(415, "unsupported_input_format")
        # JP2 layers are reduced resolutions of the same validated codestream.
        if kind != "jp2" and int(fields.get("n-pages", "1")) > 1:
            raise Problem(422, "multi_frame_or_page")
        width, height, bands = (int(fields[item]) for item in ("width", "height", "bands"))
        if int(fields.get("orientation", "1")) in {5, 6, 7, 8}:
            width, height = height, width
        bps = {"uchar": 1, "char": 1, "ushort": 2, "short": 2,
               "uint": 4, "int": 4, "float": 4, "double": 8, "complex": 8, "dpcomplex": 16}
        memory = width * height * max(4, bands) * bps[fields["format"]] * 3 + 64_000_000
        if not (0 < bands <= 24 and 0 < width * height <= self.max_pixels and memory <= self.max_memory):
            raise Problem(422, "image_exceeds_processing_budget")
        return {"format": kind, "width": width, "height": height, "memory": memory}

    async def encode(self, source, relative, kind, quality=None, target=None, scale=None):
        parameters = ["keep=none"]
        if quality is not None:
            parameters.append(f"Q={quality}")
        if target is not None:
            parameters.extend((f"target_size={target}", "passes=5"))
        if kind == "png":
            parameters.append("compression=6")
        if kind == "tiff":
            parameters.append("compression=deflate")
        name = f"{relative}[{','.join(parameters)}]"
        args = ("thumbnail", source, name, str(scale), "--height", str(scale), "--size", "down") if scale else ("autorot", source, name)
        code, _ = await self.command(self.vips, *args)
        return code == 0

    async def convert(self, source, options, candidate):
        kind = options["format"]
        settings = options["compression"]
        target, quality = settings.get("max_bytes"), settings.get("quality")
        limit = target or self.max_output
        source_size = max(source["width"], source["height"])
        maximum = 16383 if kind == "webp" else 2**32 - 1
        sizes = [None] if source_size <= maximum else []
        if target:
            bound = min(source_size, maximum)
            if bound == source_size:
                bound = max(1, bound * 72 // 100)
            for _ in range(9):
                sizes.append(bound)
                if bound == 1:
                    break
                bound = max(1, bound * 72 // 100)
        if not sizes:
            raise Problem(422, "output_dimensions_unsupported")
        tries = [(item, None) for item in (90, 75, 55, 35, 15, 1)] if target and FORMATS[kind][3] else [(quality, None)]
        if target and kind == "webp" and self.webp_size:
            tries.insert(0, (None, target))
        path = self.root / candidate
        for size in sizes:
            for selected_quality, selected_target in tries:
                path.unlink(missing_ok=True)
                if await self.encode(source["path"], candidate, kind, selected_quality, selected_target, size):
                    length = path.stat().st_size
                    if 0 < length <= limit:
                        result = await self.header(candidate, kind)
                        return {**result, "bytes": length,
                                "sha": await asyncio.to_thread(hash_file, path),
                                "path": candidate}
        raise Problem(422, "target_search_exhausted" if target else "encoding_failed_or_output_limit")


def new_path(category, kind=None):
    return f"{category}/{uuid4()}" + (f".{FORMATS[kind][0]}" if kind else ".upload")
