"""Exercise the HTTP API with an isolated data directory and real libvips."""

from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import json
import os
import random
import re
import shutil
import socket
import sqlite3
import struct
import subprocess
import time
import zlib


def chunk(kind, content):
    return struct.pack(">I", len(content)) + kind + content + struct.pack(">I", zlib.crc32(kind + content))


def png(width, height, noise=False):
    rng = random.Random(2026)
    row = bytes(width * 3)
    pixels = b"".join(b"\0" + (rng.randbytes(len(row)) if noise else row) for _ in range(height))
    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(pixels)) + chunk(b"IEND", b"")


def multipart(file, options):
    boundary = "image-service-test-boundary"
    body = bytearray()
    if options is not None:
        body += (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"options\"\r\n"
            "Content-Type: application/json\r\n\r\n"
        ).encode() + json.dumps(options).encode() + b"\r\n"
    body += (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"封面 100% #1/原名.png\"\r\n"
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + file + f"\r\n--{boundary}--\r\n".encode()
    return body, f"multipart/form-data; boundary={boundary}"


class Client:
    def __init__(self, port):
        self.base = f"http://127.0.0.1:{port}"

    def call(self, method, endpoint, expected, *, token=None, payload=None, file=None, headers=None):
        headers = dict(headers or {})
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if file is not None:
            data, headers["Content-Type"] = multipart(file, payload)
        elif payload is not None:
            data = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
        else:
            data = None
        request = Request(self.base + endpoint, method=method, data=data, headers=headers)
        try:
            response = urlopen(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            content_type = response.headers.get("Content-Type", "")
            data = json.loads(raw) if raw and "json" in content_type else raw
            assert response.status == expected, (method, endpoint, response.status, data)
            return data, response.headers

    def json(self, *args, **kwargs):
        return self.call(*args, **kwargs)[0]

    def create_credential(self, name):
        credentials = {"name": name, "password": "temporary-test-password"}
        self.json("POST", "/v1/credentials", 201, payload=credentials)
        return self.json("POST", "/v1/tokens", 200, payload=credentials)["access_token"]

    def job(self, token, payload, *, file=None, key=None, expected=202):
        headers = {"Idempotency-Key": key} if key else {}
        return self.json("POST", "/v1/jobs", expected, token=token, payload=payload, file=file, headers=headers)

    def status(self, token, job_id):
        return self.json("GET", f"/v1/jobs/{job_id}", 200, token=token)

    def wait(self, token, job_id, terminal="succeeded"):
        for _ in range(160):
            current = self.status(token, job_id)
            if current["status"] == terminal:
                return current
            assert current["status"] not in {"succeeded", "failed", "canceled", "expired"}, current
            time.sleep(0.1)
        raise AssertionError(f"Job took too long: {job_id}")


@contextmanager
def service(port, work, bindir):
    binary = os.environ.get("IMAGE_SERVICE_BIN", str(Path("target/debug/image-service").resolve()))
    env = dict(os.environ, IMAGE_DATA=str(work / "data"), IMAGE_LISTEN=f"127.0.0.1:{port}",
               IMAGE_VIPS=str(work / "vips-wrapper"), IMAGE_VIPSHEADER=str(bindir / "vipsheader"),
               SMOKE_REAL_VIPS=str(bindir / "vips"), IMAGE_WORKERS="2", IMAGE_HEAVY_WORKERS="1",
               IMAGE_QUEUE="4", IMAGE_PER_CREDENTIAL_JOBS="2", IMAGE_PER_CREDENTIAL_RUNNING="1",
               IMAGE_NORMAL_RESERVE="1", IMAGE_HEAVY_RESERVE="1")
    env.pop("IMAGE_INVITE", None)
    env.pop("IMAGE_ASSET_BASE", None)
    with (work / "service.log").open("w+") as log:
        process = subprocess.Popen([binary], env=env, stdout=log, stderr=log)
        client = Client(port)
        try:
            for _ in range(100):
                assert process.poll() is None, "Image service exited during startup"
                try:
                    client.call("GET", "/readyz", 204)
                    break
                except OSError:
                    time.sleep(0.1)
            else:
                raise AssertionError("Image service failed the readiness check")
            yield client
        except BaseException:
            log.seek(0)
            print(log.read(), flush=True)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(20)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def run():
    executable = shutil.which("vips")
    configured = os.environ.get("IMAGE_TEST_VIPS_DIR")
    assert configured or executable, "Install vips or set IMAGE_TEST_VIPS_DIR"
    bindir = Path(configured) if configured else Path(executable).parent
    with TemporaryDirectory(prefix="image-service-test-") as root:
        work = Path(root)
        wrapper = work / "vips-wrapper"
        wrapper.write_text(
            '#!/bin/sh\ncase "$*" in *target_size=*) sleep 3 ;; esac\nexec "$SMOKE_REAL_VIPS" "$@"\n'
        )
        wrapper.chmod(0o700)
        with socket.socket() as port_socket:
            port_socket.bind(("127.0.0.1", 0))
            port = port_socket.getsockname()[1]
        sample = png(72, 48)
        noise = png(1200, 900, noise=True)
        object_options = {"visibility": "public", "display_name": "封面 100% #1"}
        with service(port, work, bindir) as api:
            a = api.create_credential("测试 A")
            b = api.create_credential("project-b")
            c = api.create_credential("project-c")
            d = api.create_credential("project-d")
            capabilities = api.json("GET", "/v1/capabilities", 200, token=a)
            assert capabilities["max_input_bytes"] == 20_000_000
            assert capabilities["min_target_bytes"] == 500_000
            assert any(row["format"] == "webp" and row["write"] and row["quality"] for row in capabilities["formats"])
            print("Writable formats:", ", ".join(row["format"] for row in capabilities["formats"] if row["write"]))

            obj = api.json("POST", "/v1/objects", 201, token=a, payload=object_options, file=sample)
            object_id = obj["object_id"]
            assert re.fullmatch(r"[0-9a-f-]{36}\.png", obj["file_name"])
            public = obj["public_url"]
            data, headers = api.call("GET", public, 200)
            assert data == sample
            assert obj["file_name"] in headers["Content-Disposition"]
            api.call("HEAD", public, 200)
            api.call("GET", public, 304, headers={"If-None-Match": headers["ETag"]})
            api.call("GET", obj["content_url"], 404, token=b)
            api.call("GET", obj["content_url"], 401)
            assert api.json("GET", "/v1/objects", 200, token=b)["items"] == []

            invalid = sample[:33] + chunk(b"acTL", struct.pack(">II", 2, 0)) + sample[33:]
            reply = api.json("POST", "/v1/objects", 422, token=a, file=invalid)
            assert reply["code"] == "multi_frame_or_page"
            (work / "one.png").write_bytes(sample)
            subprocess.run([bindir / "vips", "arrayjoin", "one.png one.png", "tall.png", "--across", "1"],
                           cwd=work, check=True)
            subprocess.run([bindir / "vips", "tiffsave", "tall.png", "pages.tiff", "--page-height", "48"],
                           cwd=work, check=True)
            pages = api.json("POST", "/v1/objects", 422, token=a, file=(work / "pages.tiff").read_bytes())
            assert pages["code"] == "multi_frame_or_page"
            api.call("POST", "/v1/objects", 415, token=a, file=b"GIF89a fake")
            api.call("POST", "/v1/objects", 413, token=a, file=bytes(20_000_001))

            desired = {"format": "webp", "compression": {"max_bytes": 500000}}
            first = api.job(a, desired, file=noise)["job_id"]
            api.wait(a, first, terminal="running")
            second = api.job(a, desired, file=sample)["job_id"]
            assert api.job(a, desired, file=sample, expected=429)["code"] == "credential_limit"
            queued_b = api.job(b, desired, file=sample)["job_id"]
            queued_c = api.job(c, desired, file=sample)["job_id"]
            assert api.job(d, desired, file=sample, expected=503)["code"] == "service_busy"

            ordinary = api.job(d, {"format": "webp", "compression": {"quality": 80}}, file=sample)["job_id"]
            for token, job_id in ((a, second), (b, queued_b), (c, queued_c)):
                api.call("POST", f"/v1/jobs/{job_id}/cancel", 200, token=token)
                assert api.status(token, job_id)["status"] == "canceled"
            simple = api.wait(d, ordinary)
            assert api.status(a, first)["status"] == "running"
            assert (simple["result"]["width"], simple["result"]["height"]) == (72, 48)
            returned, _ = api.call("GET", simple["result"]["download_url"], 200, token=d)
            assert returned[:4] == b"RIFF" and returned[8:12] == b"WEBP"
            api.call("GET", simple["result"]["download_url"], 404, token=a)
            capped = api.wait(a, first)["result"]
            assert capped["bytes"] <= 500_000 and "resized" in capped
            print("Verified per-credential 429, heavy-queue 503, cancellation, and reserved ordinary capacity")

            shrunk = api.job(a, {"format": "png", "compression": {"max_bytes": 500000}}, file=noise)["job_id"]
            resized = api.wait(a, shrunk)["result"]
            assert resized["resized"] and resized["bytes"] <= 500_000
            assert abs(resized["width"] / resized["height"] - 1200 / 900) < 0.01

            permanent = {
                "source_object_id": object_id,
                "format": "webp",
                "destination": {"type": "object", "visibility": "public"},
            }
            created = api.job(a, permanent, key="permanent-demo")["job_id"]
            assert api.job(a, permanent, key="permanent-demo")["job_id"] == created
            assert api.job(a, {**permanent, "format": "png"}, key="permanent-demo", expected=409)["code"] == "idempotency_conflict"
            persisted = api.wait(a, created)["result"]
            assert persisted["type"] == "object"
            api.call("GET", persisted["public_url"], 200)
            assert len(api.json("GET", "/v1/objects?limit=1", 200, token=a)["items"]) == 1

            api.json("PATCH", f"/v1/objects/{object_id}", 200, token=a,
                     payload={"visibility": "private", "display_name": None})
            api.call("GET", public, 404)
            assert api.json("GET", f"/v1/objects/{object_id}", 200, token=a)["display_name"] is None

            delta = datetime.fromisoformat(simple["result"]["expires_at"].replace("Z", "+00:00")) - datetime.fromisoformat(simple["finished_at"].replace("Z", "+00:00"))
            assert delta.total_seconds() == 1800
            with sqlite3.connect(work / "data/metadata.sqlite") as conn:
                conn.execute("UPDATE jobs SET expires=0 WHERE id=?", (ordinary,))
            api.call("GET", simple["result"]["download_url"], 410, token=d)
            assert api.status(d, ordinary)["status"] == "expired"
            expired_file = work / "data/results" / simple["result"]["file_name"]
            for _ in range(85):
                if not expired_file.exists():
                    break
                time.sleep(0.2)
            assert not expired_file.exists()
            print("Verified byte limit, resize fallback, idempotency, and 30-minute expiry semantics")

            interrupted = api.job(a, desired, file=sample)["job_id"]
            api.wait(a, interrupted, terminal="running")
        with service(port, work, bindir) as api:
            recovered = api.wait(a, interrupted)["result"]
            assert (recovered["width"], recovered["height"], recovered["resized"]) == (72, 48, False)
            assert recovered["bytes"] <= 500_000
            assert api.call("GET", persisted["public_url"], 200)[0][8:12] == b"WEBP"
            api.call("DELETE", f"/v1/objects/{persisted['object_id']}", 204, token=a)
            api.call("GET", persisted["public_url"], 404)
        print("Verified in-flight job recovery and long-term object persistence across process restart")


if __name__ == "__main__":
    run()
