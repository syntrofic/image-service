"""SQLite state and transaction boundaries for the FastAPI comparison service."""

import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
import json
import sqlite3
import time

from codec import Problem

LIVE = "('queued','running','cancel_requested')"
TERMINAL = {"succeeded", "failed", "canceled", "expired"}
TTL = 1800

SCHEMA = """
CREATE TABLE IF NOT EXISTS credentials(id TEXT PRIMARY KEY, name TEXT UNIQUE, password TEXT);
CREATE TABLE IF NOT EXISTS tokens(digest TEXT PRIMARY KEY, owner TEXT, expires INTEGER);
CREATE INDEX IF NOT EXISTS token_expiry ON tokens(expires);
CREATE TABLE IF NOT EXISTS objects(
    id TEXT PRIMARY KEY, owner TEXT, blob TEXT, visibility TEXT, display_name TEXT, created INTEGER,
    deleted INTEGER, removed INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS object_owner ON objects(owner, deleted, created DESC, id DESC);
CREATE TABLE IF NOT EXISTS jobs(
    id TEXT PRIMARY KEY, owner TEXT, source TEXT, options TEXT, status TEXT, heavy INTEGER,
    queued INTEGER, deadline INTEGER, attempt INTEGER DEFAULT 0, finished INTEGER, expires INTEGER,
    result TEXT, object_id TEXT, error TEXT, reserve INTEGER, permanent INTEGER, source_removed INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS job_queue ON jobs(status, heavy, queued, id);
CREATE INDEX IF NOT EXISTS job_owner ON jobs(owner, status);
CREATE INDEX IF NOT EXISTS job_expiry ON jobs(expires);
CREATE TABLE IF NOT EXISTS idempotency(
    owner TEXT, endpoint TEXT, key TEXT, fingerprint TEXT, resource TEXT, expires INTEGER,
    PRIMARY KEY(owner, endpoint, key)
);
"""


def now():
    return int(time.time())


def decode(row, *fields):
    if row is None:
        return None
    value = dict(row)
    for item in fields:
        if value[item] is not None:
            value[item] = json.loads(value[item])
    return value


class Store:
    def __init__(self, root):
        self.conn = sqlite3.connect(root / "metadata.sqlite", isolation_level=None, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=3000;" + SCHEMA)
        self.executor = ThreadPoolExecutor(max_workers=1)

    async def call(self, action, *args):
        return await asyncio.get_running_loop().run_in_executor(self.executor, partial(action, *args))

    def close(self):
        self.executor.shutdown(wait=True)
        self.conn.close()

    @contextmanager
    def transaction(self):
        self.conn.execute("BEGIN")
        try:
            yield
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise

    def execute(self, sql, *args):
        return self.conn.execute(sql, args)

    def one(self, sql, *args):
        return self.execute(sql, *args).fetchone()

    def recover(self):
        with self.transaction():
            self.execute("UPDATE jobs SET status='queued' WHERE status='running' AND attempt<2 AND deadline>?", now())
            self.execute("UPDATE jobs SET status='failed',error='worker_interrupted',finished=? WHERE status='running'", now())
            self.execute("UPDATE jobs SET status='canceled',finished=? WHERE status='cancel_requested'", now())

    def credential(self, identity, by_id=False):
        sql = "SELECT * FROM credentials WHERE id=?" if by_id else "SELECT * FROM credentials WHERE name=?"
        return self.one(sql, identity)

    def register(self, owner, name, password):
        if not self.execute("INSERT INTO credentials VALUES (?,?,?) ON CONFLICT(name) DO NOTHING", owner, name, password).rowcount:
            raise Problem(409, "credential_name_taken")

    def issue(self, hashed_token, owner, password, expires):
        if not self.execute("INSERT INTO tokens SELECT ?,id,? FROM credentials WHERE id=? AND password=?",
                            hashed_token, expires, owner, password).rowcount:
            raise Problem(401, "invalid_credentials")

    def owner(self, hashed):
        row = self.one("SELECT owner FROM tokens WHERE digest=? AND expires>?", hashed, now())
        return row[0] if row else None

    def rotate(self, owner, previous, replacement):
        with self.transaction():
            if not self.execute("UPDATE credentials SET password=? WHERE id=? AND password=?", replacement, owner, previous).rowcount:
                raise Problem(401, "invalid_credentials")
            self.execute("DELETE FROM tokens WHERE owner=?", owner)

    def object(self, owner, identity):
        value = decode(self.one("SELECT * FROM objects WHERE id=? AND deleted IS NULL", identity), "blob")
        if value is None or (owner is not None and value["owner"] != owner):
            raise Problem(404, "not_found")
        return value

    def objects(self, owner, before, identity, limit):
        return [decode(row, "blob") for row in self.execute(
            "SELECT * FROM objects WHERE owner=? AND deleted IS NULL AND (created,id)<(?,?) ORDER BY created DESC,id DESC LIMIT ?",
            owner, before, identity, limit)]

    def patch(self, owner, identity, fields):
        with self.transaction():
            item = self.object(owner, identity)
            item.update(fields)
            self.execute("UPDATE objects SET visibility=?,display_name=? WHERE id=?",
                         item["visibility"], item["display_name"], identity)
        return item

    def delete(self, owner, identity):
        if not self.execute("UPDATE objects SET deleted=COALESCE(deleted,?) WHERE id=? AND owner=?",
                            now(), identity, owner).rowcount:
            raise Problem(404, "not_found")

    def replay(self, owner, kind, booking):
        if not booking:
            return None
        key, fingerprint = booking
        saved = self.one("SELECT fingerprint,resource FROM idempotency WHERE owner=? AND endpoint=? AND key=? AND expires>?",
                         owner, kind, key, now())
        if not saved:
            return None
        if saved["fingerprint"] != fingerprint:
            raise Problem(409, "idempotency_conflict")
        return saved["resource"]

    def remember(self, owner, kind, booking, identifier):
        if booking:
            self.execute("INSERT INTO idempotency VALUES (?,?,?,?,?,?) ON CONFLICT(owner,endpoint,key) DO UPDATE "
                         "SET fingerprint=excluded.fingerprint,resource=excluded.resource,expires=excluded.expires",
                         owner, kind, *booking, identifier, now() + 86400)

    def insert_object(self, owner, identifier, blob, visibility, name):
        self.execute("INSERT INTO objects (id,owner,blob,visibility,display_name,created) VALUES (?,?,?,?,?,?)",
                     identifier, owner, json.dumps(blob), visibility, name, now())

    def object_room(self, owner, length, limits, usage):
        pending = self.one(f"SELECT COUNT(*) FROM jobs WHERE owner=? AND permanent=1 AND status IN {LIVE}", owner)[0]
        if usage["object_count"] + pending >= limits["object_count"] or (
            usage["object_bytes"] + usage["object_bytes_reserved"] + length > limits["object_bytes"]
        ):
            raise Problem(409, "storage_quota_exceeded")

    def put_object(self, owner, identifier, blob, visibility, name, booking, limits):
        with self.transaction():
            found = self.replay(owner, "objects", booking)
            if found:
                return found
            used = self.usage(owner)
            self.object_room(owner, blob["bytes"], limits, used)
            self.insert_object(owner, identifier, blob, visibility, name)
            self.remember(owner, "objects", booking, identifier)
        return identifier

    def usage(self, owner):
        count, size = self.one("SELECT COUNT(*),COALESCE(SUM(json_extract(blob,'$.bytes')),0) FROM objects WHERE owner=? AND removed=0", owner)
        counts = self.one(f"""SELECT
            COALESCE(SUM(CASE WHEN permanent=1 AND status IN {LIVE} THEN reserve END),0),
            COALESCE(SUM(json_extract(result,'$.bytes')),0),
            COALESCE(SUM(CASE WHEN permanent=0 AND status IN {LIVE} THEN reserve END),0),
            COUNT(CASE WHEN status='queued' THEN 1 END),
            COUNT(CASE WHEN status IN ('running','cancel_requested') THEN 1 END)
            FROM jobs WHERE owner=?""", owner)
        keys = ("object_bytes_reserved", "temporary_bytes", "temporary_bytes_reserved", "queued", "running")
        return {"object_count": count, "object_bytes": size, **dict(zip(keys, counts))}

    def submit(self, owner, identifier, source, options, heavy, booking, limits):
        with self.transaction():
            found = self.replay(owner, "jobs", booking)
            if found:
                return found
            ref = options.get("source_object_id")
            if ref:
                self.object(owner, ref)
            used = self.usage(owner)
            if used["queued"] + used["running"] >= limits["jobs"]:
                raise Problem(429, "credential_limit")
            queued = Counter({row[0]: row[1] for row in self.execute("SELECT heavy,COUNT(*) FROM jobs WHERE status='queued' GROUP BY heavy")})
            other = limits["normal_reserve"] if heavy else limits["heavy_reserve"]
            if sum(queued.values()) >= limits["queue"] or queued[heavy] >= limits["queue"] - other:
                raise Problem(503, "service_busy")
            reserve = options["compression"].get("max_bytes") or limits["max_output"]
            permanent = options["destination"]["type"] == "object"
            if permanent:
                self.object_room(owner, reserve, limits, used)
            else:
                total = self.one(f"""SELECT COALESCE(SUM(CASE WHEN status IN {LIVE} THEN reserve
                                 ELSE COALESCE(json_extract(result,'$.bytes'),0) END),0) FROM jobs WHERE permanent=0""")[0]
                if used["temporary_bytes"] + used["temporary_bytes_reserved"] + reserve > limits["owner_temp"]:
                    raise Problem(429, "credential_limit")
                if total + reserve > limits["temporary"]:
                    raise Problem(503, "service_busy")
            self.execute("INSERT INTO jobs (id,owner,source,options,status,heavy,queued,deadline,reserve,permanent) "
                         "VALUES (?,?,?,?,'queued',?,?,?,?,?)",
                         identifier, owner, json.dumps(source), json.dumps(options), heavy, now(),
                         now() + limits["queue_seconds"], reserve, permanent)
            self.remember(owner, "jobs", booking, identifier)
        return identifier

    def queued(self):
        stamp = now()
        self.execute("UPDATE jobs SET status='failed',error='queue_deadline_exceeded',finished=? WHERE status='queued' AND deadline<=?", stamp, stamp)
        return [decode(row, "source", "options") for row in self.execute("SELECT * FROM jobs WHERE status='queued' ORDER BY queued,id")]

    def job(self, owner, identity):
        value = decode(self.one("SELECT * FROM jobs WHERE id=?", identity), "source", "options", "result")
        if not value or value["owner"] != owner:
            raise Problem(404, "not_found")
        return value

    def claim(self, identity):
        return self.execute("UPDATE jobs SET status='running',attempt=attempt+1 WHERE id=? AND status='queued' AND deadline>?",
                            identity, now()).rowcount == 1

    def cancel(self, owner, identity):
        with self.transaction():
            value = self.job(owner, identity)
            if value["status"] == "queued":
                self.execute("UPDATE jobs SET status='canceled',finished=? WHERE id=?", now(), identity)
                return False
            if value["status"] in {"running", "cancel_requested"}:
                self.execute("UPDATE jobs SET status='cancel_requested' WHERE id=?", identity)
                return True
            if value["status"] == "canceled":
                return False
            raise Problem(409, "job_already_finished")

    def finish(self, job, blob, object_id, error):
        with self.transaction():
            current = self.job(job["owner"], job["id"])
            if current["attempt"] != job["attempt"] or current["status"] not in {"running", "cancel_requested"}:
                return False
            mark = now()
            if current["status"] == "cancel_requested":
                self.execute("UPDATE jobs SET status='canceled',finished=? WHERE id=?", mark, job["id"])
                return False
            if error:
                self.execute("UPDATE jobs SET status='failed',error=?,finished=? WHERE id=?", error, mark, job["id"])
                return False
            if object_id:
                self.insert_object(job["owner"], object_id, blob, job["options"]["destination"]["visibility"], None)
                self.execute("UPDATE jobs SET status='succeeded',object_id=?,finished=? WHERE id=?",
                             object_id, mark, job["id"])
            else:
                self.execute("UPDATE jobs SET status='succeeded',finished=?,expires=?,result=? WHERE id=?",
                             mark, mark + TTL, json.dumps(blob), job["id"])
            return True

    def cleanup_paths(self):
        mark = now()
        with self.transaction():
            self.execute("UPDATE jobs SET status='expired' WHERE result IS NOT NULL AND expires<=?", mark)
            self.execute("DELETE FROM tokens WHERE expires<=?", mark)
            self.execute("DELETE FROM idempotency WHERE expires<=?", mark)
            rows = [("result", row["id"], json.loads(row["result"])["path"]) for row in self.execute(
                "SELECT id,result FROM jobs WHERE status='expired' AND result IS NOT NULL ORDER BY expires LIMIT 512")]
            rows += [("source", row["id"], json.loads(row["source"])["path"]) for row in self.execute(
                "SELECT id,source FROM jobs WHERE finished IS NOT NULL AND source_removed=0 "
                "AND json_extract(options,'$.source_object_id') IS NULL ORDER BY finished LIMIT 512")]
            rows += [("object", row["id"], json.loads(row["blob"])["path"]) for row in self.execute(
                f"""SELECT id,blob FROM objects o WHERE deleted IS NOT NULL AND removed=0 AND NOT EXISTS (
                SELECT 1 FROM jobs j WHERE json_extract(options,'$.source_object_id')=o.id AND j.status IN {LIVE})
                ORDER BY deleted LIMIT 512""")]
        return rows

    def cleaned(self, paths):
        statements = {"source": "UPDATE jobs SET source_removed=1 WHERE id=?",
                      "result": "UPDATE jobs SET result=NULL WHERE id=?",
                      "object": "UPDATE objects SET removed=1 WHERE id=?"}
        if paths:
            with self.transaction():
                for kind, identity, _ in paths:
                    self.execute(statements[kind], identity)
        self.execute("DELETE FROM jobs WHERE finished<? AND result IS NULL AND "
                     "(source_removed=1 OR json_extract(options,'$.source_object_id') IS NOT NULL)", now() - 86400)
