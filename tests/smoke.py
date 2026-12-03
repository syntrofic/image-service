"""Exercise the HTTP API against a local s3lite with an isolated data directory and real libvips."""

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen
import hashlib
import hmac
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
        """Submit a job; 200 means the result cache answered."""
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

    def ttl(self, status):
        finished = datetime.fromisoformat(status["finished_at"].replace("Z", "+00:00"))
        expires = datetime.fromisoformat(status["result"]["expires_at"].replace("Z", "+00:00"))
        return (expires - finished).total_seconds()


ACCESS_KEY = "smoke-access-key"
SECRET_KEY = "smoke-secret-key-not-a-real-secret"
REGION = "us-east-1"


def free_port():
    with socket.socket() as port_socket:
        port_socket.bind(("127.0.0.1", 0))
        return port_socket.getsockname()[1]


def sign(key, message):
    return hmac.new(key, message.encode(), hashlib.sha256).digest()


def s3_put(port, bucket, key, body):
    """PUT one object with a SigV4 header signature (stdlib only)."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = f"/{bucket}/{quote(key, safe='/-_.~')}"
    host = f"127.0.0.1:{port}"
    payload = hashlib.sha256(body).hexdigest()
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = "\n".join(["PUT", path, "", f"host:{host}", f"x-amz-content-sha256:{payload}",
                           f"x-amz-date:{stamp}", "", signed, payload])
    scope = f"{stamp[:8]}/{REGION}/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key_bytes = ("AWS4" + SECRET_KEY).encode()
    for part in (stamp[:8], REGION, "s3", "aws4_request"):
        key_bytes = sign(key_bytes, part)
    signature = hmac.new(key_bytes, to_sign.encode(), hashlib.sha256).hexdigest()
    headers = {
        "x-amz-date": stamp, "x-amz-content-sha256": payload,
        "Authorization": f"AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{scope}, SignedHeaders={signed}, Signature={signature}",
    }
    with urlopen(Request(f"http://{host}{path}", method="PUT", data=body, headers=headers), timeout=15) as response:
        assert response.status == 200, response.status
        return response.headers["ETag"]


@contextmanager
def s3lite(work):
    binary = os.environ.get("S3LITE_BIN") or shutil.which("s3lite")
    assert binary, "Install s3lite (cargo install --git https://github.com/syntrofic/s3lite) or set S3LITE_BIN"
    port = free_port()
    env = dict(os.environ, S3LITE_LISTEN=f"127.0.0.1:{port}", S3LITE_DATA=str(work / "s3"),
               S3LITE_ACCESS_KEY_ID=ACCESS_KEY, S3LITE_SECRET_ACCESS_KEY=SECRET_KEY,
               S3LITE_REGION=REGION, S3LITE_BUCKETS="originals")
    with (work / "s3lite.log").open("w+") as log:
        process = subprocess.Popen([binary], env=env, stdout=log, stderr=log)
        try:
            for _ in range(100):
                assert process.poll() is None, "s3lite exited during startup"
                try:
                    urlopen(f"http://127.0.0.1:{port}/-/health", timeout=2).close()
                    break
                except OSError:
                    time.sleep(0.1)
            else:
                raise AssertionError("s3lite failed the health check")
            yield port
        except BaseException:
            log.seek(0)
            print(log.read(), flush=True)
            raise
        finally:
            process.terminate()
            process.wait(20)


@contextmanager
def service(port, work, bindir, s3_port, grants, **extra):
    binary = os.environ.get("IMAGE_SERVICE_BIN", str(Path("target/debug/image-service").resolve()))
    env = dict(os.environ, IMAGE_DATA=str(work / "data"), IMAGE_LISTEN=f"127.0.0.1:{port}",
               IMAGE_VIPS=str(work / "vips-wrapper"), IMAGE_VIPSHEADER=str(bindir / "vipsheader"),
               SMOKE_REAL_VIPS=str(bindir / "vips"), IMAGE_WORKERS="2", IMAGE_HEAVY_WORKERS="1",
               IMAGE_QUEUE="4", IMAGE_PER_CREDENTIAL_JOBS="2", IMAGE_PER_CREDENTIAL_RUNNING="1",
               IMAGE_NORMAL_RESERVE="1", IMAGE_HEAVY_RESERVE="1",
               IMAGE_S3_ENDPOINT=f"http://127.0.0.1:{s3_port}", IMAGE_S3_REGION=REGION,
               IMAGE_S3_ACCESS_KEY_ID=ACCESS_KEY, IMAGE_S3_SECRET_ACCESS_KEY=SECRET_KEY,
               IMAGE_S3_GRANTS=json.dumps(grants), **extra)
    env.pop("IMAGE_INVITE", None)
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
    with TemporaryDirectory(prefix="image-service-test-") as root, s3lite(Path(root)) as s3_port:
        work = Path(root)
        wrapper = work / "vips-wrapper"
        wrapper.write_text(
            '#!/bin/sh\ncase "$*" in *target_size=*) sleep 3 ;; esac\nexec "$SMOKE_REAL_VIPS" "$@"\n'
        )
        wrapper.chmod(0o700)
        port = free_port()
        sample = png(72, 48)
        noise = png(1200, 900, noise=True)
        shared = {"*": ["originals/shared/"]}
        with service(port, work, bindir, s3_port, shared) as api:
            registration = {"name": "测试 A", "password": "temporary-test-password"}
            a_id = api.json("POST", "/v1/credentials", 201, payload=registration)["credential_id"]
            a = api.json("POST", "/v1/tokens", 200, payload=registration)["access_token"]
            b = api.create_credential("project-b")
            c = api.create_credential("project-c")
            d = api.create_credential("project-d")
            capabilities = api.json("GET", "/v1/capabilities", 200, token=a)
            assert capabilities["max_input_bytes"] == 20_000_000
            assert capabilities["min_target_bytes"] == 500_000
            assert capabilities["s3_source"] is True and capabilities["result_ttl_seconds"] == 1800
            assert any(row["format"] == "webp" and row["write"] and row["quality"] for row in capabilities["formats"])
            print("Writable formats:", ", ".join(row["format"] for row in capabilities["formats"] if row["write"]))
            for removed in ("/v1/objects", f"/i/{a_id}.png", f"/v1/usage/accounts/{a_id}"):
                api.call("GET", removed, 404, token=a)
            assert "object_bytes" not in api.json("GET", "/v1/usage", 200, token=a)["limits"]

            quick = {"format": "webp", "compression": {"quality": 80}}
            invalid = sample[:33] + chunk(b"acTL", struct.pack(">II", 2, 0)) + sample[33:]
            assert api.job(a, quick, file=invalid, expected=422)["code"] == "multi_frame_or_page"
            (work / "one.png").write_bytes(sample)
            subprocess.run([bindir / "vips", "arrayjoin", "one.png one.png", "tall.png", "--across", "1"],
                           cwd=work, check=True)
            subprocess.run([bindir / "vips", "tiffsave", "tall.png", "pages.tiff", "--page-height", "48"],
                           cwd=work, check=True)
            pages = api.job(a, quick, file=(work / "pages.tiff").read_bytes(), expected=422)
            assert pages["code"] == "multi_frame_or_page"
            api.job(a, quick, file=b"GIF89a fake", expected=415)
            api.job(a, quick, file=bytes(20_000_001), expected=413)
            print("Verified upload validation and removal of the object storage API")

            desired = {"format": "webp", "compression": {"max_bytes": 500000}}
            first = api.job(a, desired, file=noise)["job_id"]
            api.wait(a, first, terminal="running")
            second = api.job(a, desired, file=sample)["job_id"]
            assert api.job(a, desired, file=png(73, 48), expected=429)["code"] == "credential_limit"
            queued_b = api.job(b, desired, file=sample)["job_id"]
            queued_c = api.job(c, desired, file=sample)["job_id"]
            assert api.job(d, desired, file=sample, expected=503)["code"] == "service_busy"

            ordinary = api.job(d, quick, file=sample)["job_id"]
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

            # Uploads are cached by content digest and options, per credential.
            again = api.job(d, quick, file=sample, expected=200)
            assert (again["job_id"], again["cache"], again["status"]) == (ordinary, "hit", "succeeded")
            # A canceled job is not reused.
            retried = api.job(a, desired, file=sample)
            assert retried["cache"] == "miss" and retried["job_id"] != second
            api.wait(a, retried["job_id"])

            shrunk = api.job(a, {"format": "png", "compression": {"max_bytes": 500000}}, file=noise)["job_id"]
            resized = api.wait(a, shrunk)["result"]
            assert resized["resized"] and resized["bytes"] <= 500_000
            assert abs(resized["width"] / resized["height"] - 1200 / 900) < 0.01

            etag = s3_put(s3_port, "originals", "shared/封面 #1.png", sample)
            from_s3 = {**quick, "source": {"bucket": "originals", "key": "shared/封面 #1.png"}}
            submitted = api.job(a, from_s3)
            assert submitted["cache"] == "miss" and submitted["status"] in {"fetching", "queued"}
            fetched = api.wait(a, submitted["job_id"])
            assert fetched["source"] == {"bucket": "originals", "key": "shared/封面 #1.png", "etag": etag}
            assert (fetched["result"]["width"], fetched["result"]["height"]) == (72, 48)
            assert api.ttl(fetched) == 1800
            webp, _ = api.call("GET", fetched["result"]["download_url"], 200, token=a)
            assert webp[8:12] == b"WEBP"
            hit = api.job(a, from_s3, expected=200)
            assert (hit["job_id"], hit["cache"]) == (submitted["job_id"], "hit")
            as_png = api.job(a, {**from_s3, "format": "png", "compression": {}})
            for_b = api.job(b, from_s3)
            assert as_png["cache"] == for_b["cache"] == "miss"
            api.wait(a, as_png["job_id"])
            api.wait(b, for_b["job_id"])
            print("Verified S3 fetch, result download, and cache hits per credential and options")

            # Replacing the original changes its ETag, so the cache misses.
            s3_put(s3_port, "originals", "shared/封面 #1.png", png(80, 40))
            changed = api.job(a, from_s3)
            assert changed["cache"] == "miss"
            assert (api.wait(a, changed["job_id"])["result"]["width"]) == 80

            s3_put(s3_port, "originals", "private/secret.png", sample)
            s3_put(s3_port, "originals", "shared/huge.bin", bytes(20_000_001))
            source = lambda bucket, key: {**quick, "source": {"bucket": bucket, "key": key}}
            assert api.job(a, source("originals", "private/secret.png"), expected=403)["code"] == "source_not_permitted"
            assert api.job(a, source("originals", "shared/missing.png"), expected=404)["code"] == "source_not_found"
            assert api.job(a, source("B", "shared/x.png"), expected=422)["code"] == "invalid_source"
            assert api.job(a, source("originals", "shared/huge.bin"), expected=413)["code"] == "input_too_large"
            assert api.job(a, quick, expected=422)["code"] == "missing_source"
            assert api.job(a, from_s3, file=sample, expected=422)["code"] == "multiple_sources"
            s3_put(s3_port, "originals", "shared/not-an-image.png", b"definitely not a PNG")
            broken = api.job(a, source("originals", "shared/not-an-image.png"))["job_id"]
            assert api.wait(a, broken, terminal="failed")["error"]["code"] == "unsupported_input_format"
            print("Verified source grants, missing and oversized sources, and fetch-time probing")

            keyed = source("originals", "shared/封面 #1.png") | {"format": "jpeg"}
            created = api.job(a, keyed, key="cache-demo")
            replay = api.job(a, keyed, key="cache-demo")
            assert (replay["job_id"], replay["cache"]) == (created["job_id"], "replay")
            assert api.job(a, {**keyed, "format": "webp"}, key="cache-demo", expected=409)["code"] == "idempotency_conflict"
            api.wait(a, created["job_id"])

            with sqlite3.connect(work / "data/metadata.sqlite") as conn:
                conn.execute("UPDATE jobs SET expires=0 WHERE id=?", (changed["job_id"],))
            api.call("GET", f"/v1/jobs/{changed['job_id']}/result", 410, token=a)
            assert api.status(a, changed["job_id"])["status"] == "expired"
            renewed = api.job(a, from_s3)
            assert renewed["cache"] == "miss" and renewed["job_id"] != changed["job_id"]
            print("Verified idempotent replays and that expired results are converted again")

            api.wait(a, renewed["job_id"])
            interrupted = api.job(a, desired, file=png(1100, 900, noise=True))["job_id"]
            api.wait(a, interrupted, terminal="running")
        only_a = {a_id: ["originals"]}
        with service(port, work, bindir, s3_port, only_a, IMAGE_RESULT_TTL_SECONDS="2") as api:
            recovered = api.wait(a, interrupted)["result"]
            assert recovered["bytes"] <= 500_000
            assert api.json("GET", "/v1/capabilities", 200, token=a)["result_ttl_seconds"] == 2
            # Cached results survive the restart and keep the TTL they were created with.
            kept = api.job(d, quick, file=sample, expected=200)
            assert (kept["job_id"], kept["cache"]) == (ordinary, "hit")
            assert api.job(b, from_s3, expected=403)["code"] == "source_not_permitted"
            private = api.job(a, source("originals", "private/secret.png"))["job_id"]
            done = api.wait(a, private)
            assert api.ttl(done) == 2
            result_file = work / "data/results" / done["result"]["file_name"]
            assert result_file.exists()
            assert api.job(a, source("originals", "private/secret.png"), expected=200)["cache"] == "hit"
            time.sleep(2.5)
            assert api.status(a, private)["status"] == "expired"
            api.call("GET", done["result"]["download_url"], 410, token=a)
            again = api.job(a, source("originals", "private/secret.png"))
            assert again["cache"] == "miss" and again["job_id"] != private
            api.wait(a, again["job_id"])
            for _ in range(100):
                if not result_file.exists():
                    break
                time.sleep(0.2)
            assert not result_file.exists()
        print("Verified restart recovery, per-credential grants, and a configurable result TTL with file cleanup")


if __name__ == "__main__":
    run()
