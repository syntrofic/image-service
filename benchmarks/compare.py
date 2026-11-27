"""Loopback-only performance workload for the Rust and FastAPI image services."""

import argparse
import asyncio
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import random
import statistics
import struct
import time
import uuid
import zlib

import httpx


def fixture(work):
    noise = work / "noise.png"
    if noise.exists():
        return
    width, height = 2400, 1600
    rng = random.Random(20261127)
    pixels = b"".join(b"\0" + rng.randbytes(width * 3) for _ in range(height))

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    noise.write_bytes(b"\x89PNG\r\n\x1a\n" +
                      chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)) +
                      chunk(b"IDAT", zlib.compress(pixels, level=1)) + chunk(b"IEND", b""))


def stats(times):
    if not times:
        return {"n": 0}
    ordered = sorted(times)

    def pct(part):
        return round(ordered[max(0, min(len(ordered) - 1, int(part * len(ordered) + .99999) - 1))], 3)

    return {"n": len(times), "p50_ms": round(statistics.median(times), 3),
            "p95_ms": pct(.95), "p99_ms": pct(.99)}


class Bench:
    def __init__(self, args, http):
        self.args = args
        self.http = http
        self.photo = (args.fixtures / "photo.jpg").read_bytes()
        self.noise = (args.fixtures / "noise.png").read_bytes()
        self.users = {}
        self.obj = None
        self.scenarios = []

    async def credential(self, name):
        data = {"name": name, "password": "ephemeral-benchmark-password"}
        (await self.http.post("/v1/credentials", json=data)).raise_for_status()
        response = await self.http.post("/v1/tokens", json=data)
        response.raise_for_status()
        self.users[name] = {"Authorization": "Bearer " + response.json()["access_token"]}

    async def setup(self):
        suffix = uuid.uuid4().hex[:10]
        for name in ["read", "heavy", "probe"] + [f"batch{i}" for i in range(4)]:
            named = f"{name}-{suffix}"
            await self.credential(named)
            self.users[name] = self.users.pop(named)
        response = await self.http.post(
            "/v1/objects", headers=self.users["read"], data={"options": '{"visibility":"public"}'},
            files={"file": ("fixture.jpg", self.photo, "image/jpeg")},
        )
        response.raise_for_status()
        self.obj = response.json()
        assert self.obj["public_url"].startswith("/i/")
        fetched = await self.http.get(self.obj["public_url"])
        fetched.raise_for_status()
        assert fetched.content == self.photo
        await self.convert("probe", False)

    async def metadata(self, _=0):
        response = await self.http.get(f"/v1/objects/{self.obj['object_id']}", headers=self.users["read"])
        response.raise_for_status()
        assert response.json()["bytes"] == len(self.photo)

    async def asset(self, _=0):
        response = await self.http.get(self.obj["public_url"])
        response.raise_for_status()
        assert len(response.content) == len(self.photo)

    async def convert(self, owner, heavy):
        options = {"format": "webp", "compression": {"max_bytes": 500000} if heavy else {"quality": 82}}
        current = time.perf_counter()
        response = await self.http.post(
            "/v1/jobs", headers=self.users[owner],
            data={"options": json.dumps(options)},
            files={"file": ("noise.png", self.noise, "image/png") if heavy else ("photo.jpg", self.photo, "image/jpeg")},
        )
        response.raise_for_status()
        assert response.status_code == 202
        accepted = (time.perf_counter() - current) * 1000
        url = response.json()["status_url"]
        assert url.startswith("/v1/jobs/")
        for _ in range(1000):
            received = await self.http.get(url, headers=self.users[owner])
            received.raise_for_status()
            job = received.json()
            if job["status"] == "succeeded":
                body = job["result"]
                if heavy:
                    assert body["bytes"] <= 500000
                else:
                    assert (body["width"], body["height"], body["resized"]) == (1280, 1280, False)
                return accepted
            if job["status"] not in {"queued", "running"}:
                raise RuntimeError(f"terminal:{job.get('error', job['status'])}")
            await asyncio.sleep(.025)
        raise TimeoutError("conversion did not reach a terminal state")

    async def phase(self, name, groups, seconds):
        started = time.perf_counter()
        stop = started + seconds
        results = {}
        sampler = ResourceSampler(self.args.cgroup)
        sample = asyncio.create_task(sampler.run())

        async def run(label, number, operation):
            group = results[label]
            while time.perf_counter() < stop:
                start = time.perf_counter()
                try:
                    accept = await operation(number)
                    finished = time.perf_counter()
                    group["last"] = max(group["last"], finished)
                    group["latency"].append((finished - start) * 1000)
                    if accept is not None:
                        group["accepted"].append(accept)
                except httpx.HTTPStatusError as error:
                    group["errors"][str(error.response.status_code)] += 1
                    await asyncio.sleep(.04)
                except Exception as error:
                    group["errors"][str(error)[:120]] += 1
                    await asyncio.sleep(.04)

        slots = []
        for label, concurrency, action in groups:
            results[label] = {"latency": [], "accepted": [], "errors": Counter(), "concurrency": concurrency, "last": started}
            slots.extend(run(label, ident, action) for ident in range(concurrency))
        await asyncio.gather(*slots)
        sample.cancel()
        await asyncio.gather(sample, return_exceptions=True)
        elapsed = time.perf_counter() - started
        output = {"phase": name, "seconds": round(elapsed, 3), "service": sampler.metrics(elapsed), "groups": {}}
        for label, measurements in results.items():
            timing = stats(measurements["latency"])
            group_elapsed = max(seconds, measurements["last"] - started)
            output["groups"][label] = {
                "concurrency": measurements["concurrency"], "seconds": round(group_elapsed, 3),
                "per_second": round(timing["n"] / group_elapsed, 3),
                "latency": timing, "acceptance": stats(measurements["accepted"]),
                "errors": dict(measurements["errors"]),
            }
        print(json.dumps(output, sort_keys=True), flush=True)
        self.scenarios.append(output)

    async def read_phase(self, label, endpoint, headers=None):
        command = [str(self.args.oha), "--no-tui", "--output-format", "json", "--worker-threads", "1",
                   "-c", "16", "-z", f"{self.args.seconds:g}s", "-w",
                   f"http://127.0.0.1:{self.args.port}{endpoint}"]
        for key, value in (headers or {}).items():
            command.extend(("-H", f"{key}: {value}"))
        sampler = ResourceSampler(self.args.cgroup)
        sample = asyncio.create_task(sampler.run())
        start = time.perf_counter()
        try:
            process = await asyncio.create_subprocess_exec(*command, stdout=asyncio.subprocess.PIPE,
                                                           stderr=asyncio.subprocess.PIPE)
            report, diagnostics = await process.communicate()
        finally:
            sample.cancel()
            await asyncio.gather(sample, return_exceptions=True)
        if process.returncode:
            raise RuntimeError(f"oha ended with exit code {process.returncode}: {diagnostics.decode()[:150]}")
        elapsed = time.perf_counter() - start
        raw = json.loads(report)
        summary, quantiles, codes = raw["summary"], raw["latencyPercentiles"], raw["statusCodeDistribution"]
        errors = {str(code): count for code, count in codes.items() if str(code) != "200"}
        errors.update(raw["errorDistribution"])
        success = codes.get("200", 0)
        result = {"phase": f"{label}_c16", "seconds": round(summary["total"], 3), "loadgen": "oha",
                  "service": sampler.metrics(elapsed), "groups": {label: {
                      "concurrency": 16, "per_second": round(success / summary["total"], 3),
                      "latency": {"n": success, **{f"{key}_ms": round(quantiles[key] * 1000, 3)
                                                  for key in ("p50", "p95", "p99")}},
                      "acceptance": {"n": 0}, "errors": errors}}}
        print(json.dumps(result, sort_keys=True), flush=True)
        self.scenarios.append(result)

    async def matrix(self):
        token = self.users["probe"]
        capabilities = (await self.http.get("/v1/capabilities", headers=token)).json()
        available = [row["format"] for row in capabilities["formats"] if row["read"] and row["write"]]

        async def encode(source, output):
            response = await self.http.post("/v1/jobs", headers=token,
                                            data={"options": json.dumps({"format": output})},
                                            files={"file": ("sample", source, "application/octet-stream")})
            response.raise_for_status()
            url = response.json()["status_url"]
            assert url.startswith("/v1/jobs/")
            for _ in range(1500):
                status = await self.http.get(url, headers=token)
                status.raise_for_status()
                body = status.json()
                if body["status"] == "succeeded":
                    info = body["result"]
                    assert info["download_url"].startswith("/v1/jobs/")
                    downloaded = await self.http.get(info["download_url"], headers=token)
                    downloaded.raise_for_status()
                    assert downloaded.headers["Content-Type"] == info["content_type"]
                    assert len(downloaded.content) == info["bytes"]
                    assert (info["width"], info["height"], info["resized"]) == (1280, 1280, False)
                    return downloaded.content
                assert body["status"] in {"running", "queued"}, body
                await asyncio.sleep(.04)
            raise TimeoutError(output)

        formats = {}
        for kind in sorted(available):
            encoded = await encode(self.photo, kind)
            roundtrip = await encode(encoded, "webp")
            if kind == "jp2":
                duplicate = encoded + struct.pack(">I4s", 9, b"jp2c") + b"\0"
                rejected = await self.http.post("/v1/jobs", headers=token,
                                                data={"options": '{"format":"webp"}'},
                                                files={"file": ("two-codestreams.jp2", duplicate, "image/jp2")})
                assert rejected.status_code == 422 and rejected.json()["code"] == "multi_frame_or_page"

            formats[kind] = {"bytes": len(encoded), "sha256": hashlib.sha256(encoded).hexdigest(),
                             "webp_roundtrip_sha256": hashlib.sha256(roundtrip).hexdigest()}
            print(json.dumps({kind: formats[kind]}), flush=True)
        self.args.out.write_text(json.dumps({"version": self.args.label, "formats": formats},
                                            indent=2, sort_keys=True) + "\n")

    async def run(self):
        await self.setup()
        if self.args.matrix:
            await self.matrix()
            return
        duration = self.args.seconds
        ordinary = lambda slot: self.convert("probe", False)
        target = lambda slot: self.convert("heavy", True)
        if self.args.soak:
            await self.phase("mixed_soak", [("ordinary", 2, ordinary), ("target", 2, target)], self.args.soak)
            return
        if self.args.oha:
            await self.read_phase("metadata", f"/v1/objects/{self.obj['object_id']}", self.users["read"])
            await self.read_phase("public", self.obj["public_url"])
        else:
            await self.phase("metadata_c16", [("metadata", 16, self.metadata)], duration)
            await self.phase("public_c16", [("public", 16, self.asset)], duration)
        await self.phase("quality_c1", [("quality", 1, lambda slot: self.convert("batch0", False))], duration)
        await self.phase("quality_c8", [("quality", 8, lambda slot: self.convert(f"batch{slot % 4}", False))], duration)
        await self.phase("target_c2", [("target", 2, lambda slot: self.convert(f"batch{slot}", True))], 2 * duration)
        await self.phase("mixed_c4", [("ordinary", 2, ordinary), ("target", 2, target)], 2 * duration)


class ResourceSampler:
    def __init__(self, path):
        self.path = path
        self.initial = self.cpu()
        self.memory = 0
        self.rss = 0

    def cpu(self):
        if not self.path:
            return 0
        text = (self.path / "cpu.stat").read_text()
        return int(dict(line.split() for line in text.splitlines())["usage_usec"])

    async def run(self):
        if not self.path:
            return
        while True:
            self.memory = max(self.memory, int((self.path / "memory.current").read_text()))
            rss = 0
            for pid in (self.path / "cgroup.procs").read_text().split():
                try:
                    with open(f"/proc/{pid}/status") as proc:
                        rss += next(int(line.split()[1]) * 1024 for line in proc if line.startswith("VmRSS:"))
                except (OSError, StopIteration):
                    pass
            self.rss = max(self.rss, rss)
            await asyncio.sleep(.1)

    def metrics(self, elapsed):
        return {"cpu_cores_avg": round((self.cpu() - self.initial) / 1e6 / elapsed, 3),
                "rss_mib_sample_max": round(self.rss / 2**20, 2),
                "cgroup_mib_sample_max": round(self.memory / 2**20, 2)} if self.path else {}


async def main(args):
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{args.port}", trust_env=False,
                                 timeout=60, limits=httpx.Limits(max_connections=24, max_keepalive_connections=24)) as http:
        bench = Bench(args, http)
        await bench.run()
        if args.matrix:
            return
        inputs = {key: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
                  for key, data in (("photo", bench.photo), ("noise", bench.noise))}
        args.out.write_text(json.dumps({"version": args.label, "fixtures": inputs, "phases": bench.scenarios},
                                       indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oha", type=Path)
    parser.add_argument("--soak", type=float)
    parser.add_argument("--matrix", action="store_true")
    parser.add_argument("--port", default=38180, type=int)
    parser.add_argument("--cgroup", type=Path)
    parser.add_argument("--seconds", default=8, type=float)
    parser.add_argument("--fixtures", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--label", default="rust")
    parser.add_argument("--prepare", action="store_true")
    args = parser.parse_args()
    if args.prepare:
        os.makedirs(args.fixtures, exist_ok=True)
        fixture(args.fixtures)
    else:
        assert args.out
        asyncio.run(main(args))
