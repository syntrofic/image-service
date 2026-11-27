"""FastAPI implementation of the asynchronous image service API for comparison."""

import asyncio
from collections import Counter
from contextlib import asynccontextmanager, contextmanager, suppress
from datetime import datetime, timezone
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import shutil
from uuid import UUID, uuid4

from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, ConfigDict
from starlette.datastructures import UploadFile
from starlette.exceptions import HTTPException

from codec import Codec, EXPENSIVE, FORMATS, MAX_INPUT, MIN_TARGET, Problem, new_path, persist, sync_directory
from store import Store, now

CACHE = "private, no-store"
log = logging.getLogger("image-service")
passwords = PasswordHasher(time_cost=2, memory_cost=19456, parallelism=1)


def integer(key, value):
    return int(os.getenv("IMAGE_" + key, value))


def stamp(value):
    return datetime.fromtimestamp(value, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def digest(value):
    return hashlib.sha256(value.encode() if isinstance(value, str) else value).hexdigest()


def valid_id(value):
    try:
        return str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


def validate_id(value):
    if not valid_id(value):
        raise Problem(404, "not_found")


def object_path(identity, kind):
    return f"objects/{identity[:2]}/{identity}.{FORMATS[kind][0]}"


def response(data, code=200, **headers):
    return JSONResponse(data, code, {"Cache-Control": CACHE, **headers})


def problem_reply(error):
    identity = str(uuid4())
    headers = {"Cache-Control": CACHE, "X-Request-ID": identity}
    if error.status in (429, 503):
        headers["Retry-After"] = "2"
    if error.status == 401:
        headers["WWW-Authenticate"] = "Bearer"
    return JSONResponse({"type": "about:blank", "status": error.status, "title": error.code,
                         "code": error.code, "request_id": identity}, error.status, headers,
                        media_type="application/problem+json")


class BodyLimit:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        size = 0

        async def read():
            nonlocal size
            event = await receive()
            size += len(event.get("body", b""))
            if size > MAX_INPUT + 32768:
                raise Problem(413, "input_too_large")
            return event

        await self.app(scope, read, send)


class Limits:
    def __init__(self, count, per_owner):
        self.count, self.per_owner = count, per_owner
        self.active = 0
        self.owners = Counter()

    @contextmanager
    def take(self, owner):
        if self.owners[owner] >= self.per_owner:
            raise Problem(429, "credential_limit")
        if self.active >= self.count:
            raise Problem(503, "service_busy")
        self.owners[owner] += 1
        self.active += 1
        try:
            yield
        finally:
            self.active -= 1
            self.owners[owner] -= 1
            if not self.owners[owner]:
                del self.owners[owner]


class Service:
    def __init__(self):
        root = Path(os.getenv("IMAGE_DATA", "data")).resolve()
        self.root = root
        for name in ("uploads", "scratch", "results", "objects"):
            (root / name).mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = Store(root)
        self.workers = integer("WORKERS", 4)
        self.max_heavy = integer("HEAVY_WORKERS", max(1, self.workers // 2))
        self.max_memory = integer("WORKING_MEMORY", 3_000_000_000)
        self.max_output = integer("MAX_OUTPUT", 64_000_000)
        self.max_pixels = integer("MAX_PIXELS", 64_000_000)
        self.per_running = integer("PER_CREDENTIAL_RUNNING", 2)
        self.upload_seconds = integer("UPLOAD_SECONDS", 60)
        self.download_seconds = integer("DOWNLOAD_SECONDS", 120)
        self.run_seconds = integer("RUN_SECONDS", 90)
        self.public_cache = integer("PUBLIC_CACHE_SECONDS", 300)
        self.asset_base = os.getenv("IMAGE_ASSET_BASE", "").rstrip("/")
        self.uploads = Limits(integer("UPLOAD_SLOTS", 8), integer("PER_CREDENTIAL_UPLOADS", 2))
        self.downloads = Limits(integer("DOWNLOAD_SLOTS", 64), integer("PER_CREDENTIAL_DOWNLOADS", 12))
        self.probe = asyncio.Semaphore(integer("PROBE_WORKERS", 2))
        self.auth = Limits(2, 2)
        self.invite = os.getenv("IMAGE_INVITE")
        queue = integer("QUEUE", 32)
        self.limits = {
            "queue": queue, "normal_reserve": integer("NORMAL_RESERVE", queue // 4),
            "heavy_reserve": integer("HEAVY_RESERVE", queue // 16),
            "jobs": integer("PER_CREDENTIAL_JOBS", 8), "queue_seconds": integer("QUEUE_SECONDS", 120),
            "object_bytes": integer("OBJECT_BYTES", 10_000_000_000), "object_count": integer("OBJECT_COUNT", 50_000),
            "temporary": integer("TEMP_BYTES", 2_000_000_000),
            "owner_temp": integer("PER_CREDENTIAL_TEMP_BYTES", 512_000_000), "max_output": self.max_output,
        }
        self.codec = Codec(root, self.max_pixels, self.max_memory, self.max_output)
        self.skip = asyncio.Event()
        self.running = {}
        self.cancel = {}
        self.score = ({}, {})
        self.floor = [0, 0]
        self.dummy = passwords.hash(str(uuid4()))

    def readable(self, item):
        blob = item["blob"]
        suffix, media, *_ = FORMATS[blob["format"]]
        identity = item["id"]
        public = f"{self.asset_base}/i/{identity}.{suffix}" if item["visibility"] == "public" else None
        return {"object_id": identity, "file_name": f"{identity}.{suffix}", "content_type": media,
                "visibility": item["visibility"], "format": blob["format"], "bytes": blob["bytes"],
                "width": blob["width"], "height": blob["height"], "created_at": stamp(item["created"]),
                "display_name": item["display_name"], "content_url": f"/v1/objects/{identity}/content",
                "public_url": public}

    async def disk(self):
        available = (await asyncio.to_thread(shutil.disk_usage, self.root)).free
        required = integer("DISK_HEADROOM", 256_000_000) + self.max_output * self.workers + MAX_INPUT * self.uploads.count
        if available <= required:
            raise Problem(503, "storage_unavailable")

    def choose(self, queued):
        live = [entry[0] for entry in self.running.values()]
        if len(live) >= self.workers:
            return None
        counts = Counter(job["owner"] for job in live)
        heavy = [job for job in live if job["heavy"]]
        available = self.max_memory - sum(job["source"]["memory"] for job in live)
        eligible = [job for job in queued if counts[job["owner"]] < self.per_running
                    and (not job["heavy"] or len(heavy) < self.max_heavy)]
        aging = next((job for job in eligible if now() - job["queued"] >= 8), None)
        if aging:
            return aging if aging["source"]["memory"] <= available else None
        reserve = self.max_memory // 5 if self.workers > 1 else 0
        heavy_available = min(available, self.max_memory - reserve - sum(job["source"]["memory"] for job in heavy))
        return (self.lane(eligible, 1, heavy_available)
                or self.lane(eligible, 0, available)
                or (not live and self.lane(eligible, 1, available))
                or None)

    def lane(self, queued, lane, memory):
        heads = {}
        for job in queued:
            if job["heavy"] == lane:
                heads.setdefault(job["owner"], job)
        score = self.score[lane]
        for key in set(score) - set(heads):
            score.pop(key)
        for key in heads:
            score.setdefault(key, self.floor[lane])
        job = min((job for job in heads.values() if job["source"]["memory"] <= memory),
                  key=lambda value: (score[value["owner"]], value["queued"], value["id"]), default=None)
        if job:
            image = job["source"]
            score[job["owner"]] += 1 + image["width"] * image["height"] // 8_000_000 + lane * 2
        if score:
            self.floor[lane] = min(score.values())
        return job

    async def schedule(self):
        while True:
            self.skip.clear()
            queued = await self.db.call(self.db.queued)
            while (job := self.choose(queued)):
                queued.remove(job)
                if await self.db.call(self.db.claim, job["id"]):
                    job["attempt"] += 1
                    cancel = self.cancel[job["id"]] = asyncio.Event()
                    self.running[job["id"]] = job, asyncio.create_task(self.execute(job, cancel))
            with suppress(TimeoutError):
                await asyncio.wait_for(self.skip.wait(), .5)

    async def execute(self, job, cancel):
        identity, candidate = job["id"], new_path("scratch", job["options"]["format"])
        published = None
        try:
            current = await self.db.call(self.db.job, job["owner"], identity)
            if current["status"] == "cancel_requested":
                cancel.set()
            convert = asyncio.create_task(self.codec.convert(job["source"], job["options"], candidate))
            stop = asyncio.create_task(cancel.wait())
            try:
                async with asyncio.timeout(self.run_seconds):
                    await asyncio.wait((convert, stop), return_when=asyncio.FIRST_COMPLETED)
                if cancel.is_set():
                    raise Problem(409, "canceled")
                blob = await convert
            finally:
                for task in (convert, stop):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(convert, stop, return_exceptions=True)
            permanent = job["permanent"]
            object_id = str(uuid4()) if permanent else None
            path = object_path(object_id, blob["format"]) if permanent else new_path("results", blob["format"])
            await asyncio.to_thread(persist, self.root, candidate, path)
            blob["path"] = path
            published = path
            if not await self.db.call(self.db.finish, job, blob, object_id, None):
                (self.root / published).unlink(missing_ok=True)
        except Problem as error:
            await self.db.call(self.db.finish, job, None, None, error.code)
        except TimeoutError:
            await self.db.call(self.db.finish, job, None, None, "processing_timeout")
        except Exception:
            log.exception("Conversion failed")
            await self.db.call(self.db.finish, job, None, None, "worker_interrupted")
        finally:
            (self.root / candidate).unlink(missing_ok=True)
            self.running.pop(identity, None)
            self.cancel.pop(identity, None)
            self.skip.set()

    async def cleanup(self):
        while True:
            rows = await self.db.call(self.db.cleanup_paths)
            removed = []
            for row in rows:
                try:
                    await asyncio.to_thread((self.root / row[2]).unlink, missing_ok=True)
                    removed.append(row)
                except OSError:
                    log.warning("File cleanup will be retried")
            await self.db.call(self.db.cleaned, removed)
            await asyncio.sleep(15)


@asynccontextmanager
async def lifespan(application):
    state = Service()
    application.state.service = state
    try:
        await state.codec.startup()
        await state.db.call(state.db.recover)
        scheduler = asyncio.create_task(state.schedule())
        cleanup = asyncio.create_task(state.cleanup())
        try:
            yield
        finally:
            scheduler.cancel()
            cleanup.cancel()
            await asyncio.gather(scheduler, cleanup, return_exceptions=True)
            live = [task for _, task in state.running.values()]
            for task in live:
                task.cancel()
            await asyncio.gather(*live, return_exceptions=True)
    finally:
        state.db.close()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(BodyLimit)


@app.exception_handler(Problem)
async def domain_error(_request, error):
    return problem_reply(error)


def service(request):
    return request.app.state.service


async def owner(request):
    bearer = request.headers.get("authorization", "")
    if not bearer.startswith("Bearer ") or len(bearer) != 80:
        raise Problem(401, "invalid_token")
    identity = await service(request).db.call(service(request).db.owner, digest(bearer[7:]))
    if identity is None:
        raise Problem(401, "invalid_token")
    return identity


class Credentials(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    password: str
    invite: str | None = None


def verify_password(password):
    if not isinstance(password, str) or not 8 <= len(password.encode()) <= 256:
        raise Problem(422, "invalid_password")


def verify_credential(credentials):
    verify_password(credentials.password)
    name = credentials.name
    if not name or len(name) > 80 or name.strip() != name or any(not value.isprintable() for value in name):
        raise Problem(422, "invalid_credential_name")


def check_password(plain, stored):
    try:
        return passwords.verify(stored, plain)
    except VerifyMismatchError:
        return False


@app.get("/livez")
async def live():
    return Response(status_code=204)


@app.get("/readyz")
async def ready(request: Request):
    state = service(request)
    await state.db.call(state.db.one, "SELECT 1")
    return Response(status_code=204)


@app.post("/v1/credentials")
async def register(request: Request, credentials: Credentials):
    state = service(request)
    verify_credential(credentials)
    if state.invite and not hmac.compare_digest(digest(state.invite), digest(credentials.invite or "")):
        raise Problem(403, "invalid_registration_invite")
    with state.auth.take("auth"):
        password = await asyncio.to_thread(passwords.hash, credentials.password)
    identity = str(uuid4())
    await state.db.call(state.db.register, identity, credentials.name, password)
    return response({"credential_id": identity, "name": credentials.name}, 201)


@app.post("/v1/tokens")
async def token(request: Request, credentials: Credentials):
    state = service(request)
    verify_credential(credentials)
    with state.auth.take("auth"):
        account = await state.db.call(state.db.credential, credentials.name)
        verified = await asyncio.to_thread(check_password, credentials.password, account["password"] if account else state.dummy)
    if not account or not verified:
        raise Problem(401, "invalid_credentials")
    value = f"{uuid4()}.{uuid4()}"
    expires = now() + 3600
    await state.db.call(state.db.issue, digest(value), account["id"], account["password"], expires)
    return response({"access_token": value, "token_type": "Bearer", "expires_at": stamp(expires)})


@app.post("/v1/credentials/me/password")
async def rotate(request: Request):
    identity, state = await owner(request), service(request)
    options = await json_body(request)
    current, replacement = options.get("current_password"), options.get("new_password")
    verify_password(current)
    verify_password(replacement)
    account = await state.db.call(state.db.credential, identity, True)
    with state.auth.take("auth"):
        if not await asyncio.to_thread(check_password, current, account["password"]):
            raise Problem(401, "invalid_credentials")
        hashed = await asyncio.to_thread(passwords.hash, replacement)
    await state.db.call(state.db.rotate, identity, account["password"], hashed)
    return Response(status_code=204)


@app.get("/v1/capabilities")
async def capabilities(request: Request):
    await owner(request)
    state = service(request)
    return response({"formats": [{"format": key, "extension": ext, "read": key in state.codec.read,
                                   "write": key in state.codec.write, "quality": key in state.codec.write and quality,
                                   "public_inline": key in state.codec.read and public}
                                  for key, (ext, _, _, quality, public) in FORMATS.items()],
                     "max_input_bytes": MAX_INPUT, "min_target_bytes": MIN_TARGET,
                     "max_output_bytes": state.max_output, "max_pixels": state.max_pixels})


@app.get("/v1/usage")
async def usage(request: Request):
    identity, state = await owner(request), service(request)
    used = await state.db.call(state.db.usage, identity)
    return response({"usage": used, "limits": {"object_bytes": state.limits["object_bytes"],
                                               "object_count": state.limits["object_count"],
                                               "temporary_bytes": state.limits["owner_temp"],
                                               "incomplete_jobs": state.limits["jobs"],
                                               "running_jobs": state.per_running,
                                               "uploads": state.uploads.per_owner}})


async def json_body(request):
    if request.headers.get("content-type", "").split(";")[0] != "application/json":
        raise Problem(415, "unsupported_content_type")
    async with asyncio.timeout(12):
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > 16384:
                raise Problem(413, "options_too_large")
    return decode_options(body)


def decode_options(raw):
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        raise Problem(422, "invalid_options") from None
    if not isinstance(value, dict):
        raise Problem(422, "invalid_options")
    return value


def idempotency(request, fields, sha):
    key = request.headers.get("idempotency-key")
    if key is None:
        return None
    if not 0 < len(key) <= 128 or not all(33 <= ord(byte) <= 126 for byte in key):
        raise Problem(400, "invalid_idempotency_key")
    return digest(key), digest(json.dumps([fields, sha], sort_keys=True, separators=(",", ":")))


def validate_job(state, options, has_file):
    if set(options) - {"format", "compression", "destination", "source_object_id"}:
        raise Problem(422, "invalid_options")
    output = options.get("format")
    if not isinstance(output, str) or output not in state.codec.write:
        raise Problem(422, "unsupported_output_format")
    compression = options.setdefault("compression", {})
    if not isinstance(compression, dict) or set(compression) - {"quality", "max_bytes"}:
        raise Problem(422, "invalid_compression")
    size, quality = compression.get("max_bytes"), compression.get("quality")
    if quality is not None and (type(quality) is not int or not 1 <= quality <= 100 or size is not None):
        raise Problem(422, "invalid_compression")
    if size is not None and (type(size) is not int or not MIN_TARGET <= size <= state.max_output):
        raise Problem(422, "invalid_target_size")
    if quality is not None and not FORMATS[output][3]:
        raise Problem(422, "quality_unsupported")
    destination = options.setdefault("destination", {"type": "temporary"})
    if not isinstance(destination, dict) or destination.get("type") not in ("temporary", "object"):
        raise Problem(422, "invalid_options")
    if destination["type"] == "object":
        visibility = destination.setdefault("visibility", "private")
        validate_visibility(visibility, output)
    elif len(destination) > 1:
        raise Problem(422, "invalid_options")
    reference = options.get("source_object_id")
    if has_file and reference is not None:
        raise Problem(422, "multiple_sources")
    if not has_file:
        validate_id(reference)


def validate_visibility(value, output):
    if value not in ("public", "private"):
        raise Problem(422, "invalid_options")
    if value == "public" and not FORMATS[output][4]:
        raise Problem(422, "public_format_unsupported")


def validate_name(name):
    if name is not None and (not isinstance(name, str) or len(name.encode()) > 1024 or any(not char.isprintable() for char in name)):
        raise Problem(422, "invalid_display_name")


def write_upload(file, path):
    hashed = hashlib.sha256()
    length = 0
    with path.open("xb") as target:
        for part in iter(lambda: file.read(65536), b""):
            length += len(part)
            if length > MAX_INPUT:
                raise Problem(413, "input_too_large")
            hashed.update(part)
            target.write(part)
        target.flush()
        os.fsync(target.fileno())
    sync_directory(path.parent)
    return length, hashed.hexdigest()


async def multipart(request, state, validate, options_optional=False):
    relative = new_path("uploads")
    path = state.root / relative
    done = False
    try:
        async with asyncio.timeout(state.upload_seconds):
            async with request.form(max_files=1, max_fields=1, max_part_size=16384) as form:
                raw, uploaded = form.get("options"), form.get("file")
                if (set(form.keys()) - {"options", "file"}) or not isinstance(uploaded, UploadFile):
                    raise Problem(400, "invalid_multipart")
                if uploaded.size and uploaded.size > MAX_INPUT:
                    raise Problem(413, "input_too_large")
                options = {} if raw is None and options_optional else decode_options(raw)
                validate(options)
                count, fingerprint = await asyncio.to_thread(write_upload, uploaded.file, path)
                async with asyncio.timeout(8):
                    async with state.probe:
                        image = await state.codec.probe(relative)
                done = True
                return options, {**image, "bytes": count, "sha": fingerprint, "path": relative}
    except HTTPException:
        raise Problem(400, "invalid_multipart") from None
    except TimeoutError:
        raise Problem(408, "upload_timeout") from None
    finally:
        if not done:
            path.unlink(missing_ok=True)


@app.post("/v1/jobs")
async def submit(request: Request):
    identity, state = await owner(request), service(request)
    format_type = request.headers.get("content-type", "").split(";")[0]
    with state.uploads.take(identity):
        await state.disk()
        if format_type == "multipart/form-data":
            options, source = await multipart(request, state, lambda value: validate_job(state, value, True))
            staged = state.root / source["path"]
        elif format_type == "application/json":
            options = await json_body(request)
            validate_job(state, options, False)
            item = await state.db.call(state.db.object, identity, options["source_object_id"])
            source, staged = item["blob"], None
        else:
            raise Problem(415, "unsupported_content_type")
        job = str(uuid4())
        heavy = (options["format"] in EXPENSIVE or source["format"] in EXPENSIVE
                 or source["width"] * source["height"] >= 12_000_000 or options["compression"].get("max_bytes") is not None)
        try:
            fingerprint = idempotency(request, options, source["sha"])
            found = await state.db.call(state.db.submit, identity, job, source, options, heavy, fingerprint, state.limits)
        except Problem:
            if staged:
                staged.unlink(missing_ok=True)
            raise
        if staged and found != job:
            staged.unlink(missing_ok=True)
    state.skip.set()
    location = f"/v1/jobs/{found}"
    return response({"job_id": found, "status": "queued", "status_url": location, "poll_after_ms": 1000}, 202, Location=location)


@app.get("/v1/jobs/{identity}")
async def job_status(request: Request, identity: str):
    user, state = await owner(request), service(request)
    validate_id(identity)
    job = await state.db.call(state.db.job, user, identity)
    expired = job["expires"] is not None and job["expires"] <= now()
    status = "expired" if expired else job["status"]
    data = {"job_id": identity, "status": status, "queued_at": stamp(job["queued"])}
    if job["finished"] is not None:
        data["finished_at"] = stamp(job["finished"])
    if status in ("queued", "running", "cancel_requested"):
        data["poll_after_ms"] = 1000
    if job["error"]:
        data["error"] = {"code": job["error"]}
    if status == "succeeded":
        if job["result"]:
            blob = job["result"]
            data["result"] = {"type": "temporary", "file_name": Path(blob["path"]).name,
                              "content_type": FORMATS[blob["format"]][1], "format": blob["format"],
                              "bytes": blob["bytes"], "width": blob["width"], "height": blob["height"],
                              "resized": (blob["width"], blob["height"]) != (job["source"]["width"], job["source"]["height"]),
                              "expires_at": stamp(job["expires"]), "download_url": f"/v1/jobs/{identity}/result"}
        elif job["object_id"]:
            try:
                item = await state.db.call(state.db.object, user, job["object_id"])
            except Problem as error:
                if error.status != 404:
                    raise
                data["result"] = {"type": "object", "object_id": job["object_id"]}
            else:
                data["result"] = {"type": "object", **state.readable(item)}
    return response(data)


@app.post("/v1/jobs/{identity}/cancel")
async def cancel_job(request: Request, identity: str):
    user, state = await owner(request), service(request)
    validate_id(identity)
    pending = await state.db.call(state.db.cancel, user, identity)
    if pending and identity in state.cancel:
        state.cancel[identity].set()
    state.skip.set()
    return response({"job_id": identity, "status": "cancel_requested" if pending else "canceled"}, 202 if pending else 200)


@app.get("/v1/jobs/{identity}/result")
async def job_content(request: Request, identity: str):
    user, state = await owner(request), service(request)
    validate_id(identity)
    job = await state.db.call(state.db.job, user, identity)
    if job["status"] == "expired" or (job["expires"] is not None and job["expires"] <= now()):
        raise Problem(410, "result_expired")
    if not job["result"]:
        raise Problem(409, "result_stored_as_object" if job["object_id"] else "result_unavailable")
    return await deliver(request, state, user, job["result"], False)


def check_object_options(fields):
    if set(fields) - {"display_name", "visibility"}:
        raise Problem(422, "invalid_options")
    validate_name(fields.get("display_name"))


@app.post("/v1/objects")
async def put_object(request: Request):
    user, state = await owner(request), service(request)
    with state.uploads.take(user):
        await state.disk()
        fields, blob = await multipart(request, state, check_object_options, options_optional=True)
        staged = blob["path"]
        identity = Path(staged).stem
        visibility = fields.setdefault("visibility", "private")
        path = object_path(identity, blob["format"])
        try:
            validate_visibility(visibility, blob["format"])
            booking = idempotency(request, fields, blob["sha"])
            await asyncio.to_thread(persist, state.root, staged, path)
            blob["path"] = path
            found = await state.db.call(state.db.put_object, user, identity, blob, visibility,
                                        fields.get("display_name"), booking, state.limits)
        except Problem:
            for filename in (staged, path):
                (state.root / filename).unlink(missing_ok=True)
            raise
        if found != identity:
            (state.root / path).unlink(missing_ok=True)
    item = await state.db.call(state.db.object, user, found)
    return response(state.readable(item), 201, Location=f"/v1/objects/{found}")


@app.get("/v1/objects")
async def list_objects(request: Request, limit: int = 50, cursor: str | None = None):
    user, state = await owner(request), service(request)
    if not 1 <= limit <= 100:
        raise Problem(422, "invalid_page_limit")
    before, identity = 2**63 - 1, ""
    if cursor:
        try:
            first, identity = cursor.split(":", 1)
            before = int(first)
            assert valid_id(identity) and 0 <= before < 2**63
        except (AssertionError, ValueError):
            raise Problem(422, "invalid_cursor") from None
    items = await state.db.call(state.db.objects, user, before, identity, limit + 1)
    next_cursor = f"{items[limit - 1]['created']}:{items[limit - 1]['id']}" if len(items) > limit else None
    return response({"items": [state.readable(item) for item in items[:limit]], "next_cursor": next_cursor})


@app.get("/v1/objects/{identity}")
async def object_metadata(request: Request, identity: str):
    user, state = await owner(request), service(request)
    validate_id(identity)
    return response(state.readable(await state.db.call(state.db.object, user, identity)))


@app.patch("/v1/objects/{identity}")
async def patch_object(request: Request, identity: str):
    user, state = await owner(request), service(request)
    validate_id(identity)
    item = await state.db.call(state.db.object, user, identity)
    fields = await json_body(request)
    check_object_options(fields)
    if "visibility" in fields:
        validate_visibility(fields["visibility"], item["blob"]["format"])
    return response(state.readable(await state.db.call(state.db.patch, user, identity, fields)))


@app.delete("/v1/objects/{identity}")
async def delete_object(request: Request, identity: str):
    user, state = await owner(request), service(request)
    validate_id(identity)
    await state.db.call(state.db.delete, user, identity)
    return Response(status_code=204)


@app.get("/v1/objects/{identity}/content")
async def object_content(request: Request, identity: str):
    user, state = await owner(request), service(request)
    validate_id(identity)
    item = await state.db.call(state.db.object, user, identity)
    return await deliver(request, state, user, item["blob"], False)


@app.api_route("/i/{filename}", methods=["GET", "HEAD"])
async def public_asset(request: Request, filename: str):
    state = service(request)
    identity, _, extension = filename.partition(".")
    validate_id(identity)
    item = await state.db.call(state.db.object, None, identity)
    spec = FORMATS[item["blob"]["format"]]
    if item["visibility"] != "public" or extension != spec[0] or not spec[4]:
        raise Problem(404, "not_found")
    return await deliver(request, state, item["owner"], item["blob"], True)


async def deliver(request, state, user, blob, public):
    cache = f"public, max-age={state.public_cache}, must-revalidate" if public and state.public_cache else CACHE
    etag = f'"{blob["sha"]}"'
    headers = {"ETag": etag, "Cache-Control": cache}
    tags = {value.strip().removeprefix("W/") for value in request.headers.get("if-none-match", "").split(",")}
    if public and tags & {etag, "*"}:
        return Response(status_code=304, headers=headers)
    _, media, _, _, inline = FORMATS[blob["format"]]
    path = state.root / blob["path"]
    headers.update({"Content-Length": str(blob["bytes"]), "Content-Disposition":
                    f'{"inline" if inline else "attachment"}; filename="{path.name}"', "X-Content-Type-Options": "nosniff"})
    if request.method == "HEAD":
        if not await asyncio.to_thread(path.is_file):
            raise Problem(404, "not_found")
        return Response(headers=headers, media_type=media)
    guard = state.downloads.take(user)
    guard.__enter__()
    try:
        handle = await asyncio.to_thread(path.open, "rb")
    except OSError:
        guard.__exit__(None, None, None)
        raise Problem(404, "not_found") from None

    async def chunks():
        try:
            async with asyncio.timeout(state.download_seconds):
                while part := await asyncio.to_thread(handle.read, 65536):
                    yield part
        finally:
            handle.close()
            guard.__exit__(None, None, None)

    return StreamingResponse(chunks(), headers=headers, media_type=media)
