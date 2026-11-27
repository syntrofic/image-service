use crate::model::{
    ACCOUNT_OBJECT_BYTES, Blob, Config, Destination, Job, Object, RECORD_TTL, RESULT_TTL,
    Visibility, now,
};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Semaphore;

const LIVE: &str = "('queued','running','cancel_requested')";
const JOB: &str = "id, owner, source_object, source, options, status, heavy, queued, deadline, attempt, finished, expires, result, object_id, error";
const OBJECT: &str =
    "id, owner, blob, visibility, display_name, created, deleted, quota_account_id";
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS credentials (
    id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, password TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tokens (
    digest TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES credentials(id), expires INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS tokens_owner ON tokens(owner);
CREATE INDEX IF NOT EXISTS tokens_expiry ON tokens(expires);
CREATE TABLE IF NOT EXISTS objects (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES credentials(id), blob TEXT NOT NULL,
    path TEXT NOT NULL UNIQUE, bytes INTEGER NOT NULL, visibility INTEGER NOT NULL, display_name TEXT,
    created INTEGER NOT NULL, deleted INTEGER, removed INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS objects_owner ON objects(owner, deleted, created DESC, id DESC);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES credentials(id), source_object TEXT,
    source TEXT NOT NULL, source_path TEXT NOT NULL, options TEXT NOT NULL,
    status TEXT NOT NULL, heavy INTEGER NOT NULL, queued INTEGER NOT NULL, deadline INTEGER NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0, finished INTEGER, expires INTEGER, result TEXT,
    result_path TEXT, result_bytes INTEGER, object_id TEXT, error TEXT,
    reserve INTEGER NOT NULL, permanent INTEGER NOT NULL, source_removed INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, heavy, queued, id);
CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(owner, status);
CREATE INDEX IF NOT EXISTS jobs_source_object ON jobs(source_object, status);
CREATE INDEX IF NOT EXISTS jobs_expiry ON jobs(expires) WHERE result_path IS NOT NULL;
CREATE INDEX IF NOT EXISTS jobs_owner_results ON jobs(owner) WHERE result_path IS NOT NULL;
CREATE INDEX IF NOT EXISTS jobs_source_cleanup ON jobs(finished) WHERE source_object IS NULL AND source_removed=0 AND finished IS NOT NULL;
CREATE INDEX IF NOT EXISTS objects_cleanup ON objects(deleted) WHERE deleted IS NOT NULL AND removed=0;
CREATE TABLE IF NOT EXISTS queue_activity (
    job_id TEXT NOT NULL,
    stage TEXT NOT NULL CHECK(stage IN ('queued','running')),
    entered_ms INTEGER NOT NULL,
    left_ms INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS queue_activity_open ON queue_activity(job_id) WHERE left_ms IS NULL;
CREATE INDEX IF NOT EXISTS queue_activity_recent ON queue_activity(left_ms) WHERE left_ms IS NOT NULL;
CREATE TRIGGER IF NOT EXISTS record_queue_entry AFTER INSERT ON jobs
WHEN NEW.status IN ('queued','running','cancel_requested')
BEGIN
    INSERT INTO queue_activity(job_id,stage,entered_ms)
    VALUES (NEW.id, CASE WHEN NEW.status='queued' THEN 'queued' ELSE 'running' END,
            CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER));
END;
CREATE TRIGGER IF NOT EXISTS record_queue_change AFTER UPDATE OF status ON jobs
WHEN (CASE WHEN OLD.status='cancel_requested' THEN 'running' ELSE OLD.status END)
  <> (CASE WHEN NEW.status='cancel_requested' THEN 'running' ELSE NEW.status END)
AND (OLD.status IN ('queued','running','cancel_requested') OR NEW.status IN ('queued','running','cancel_requested'))
BEGIN
    UPDATE queue_activity
    SET left_ms=CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER)
    WHERE job_id=NEW.id AND left_ms IS NULL;
    INSERT INTO queue_activity(job_id,stage,entered_ms)
    SELECT NEW.id, CASE WHEN NEW.status='queued' THEN 'queued' ELSE 'running' END,
           CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER)
    WHERE NEW.status IN ('queued','running','cancel_requested');
END;
INSERT OR IGNORE INTO queue_activity(job_id,stage,entered_ms)
    SELECT id, CASE WHEN status='queued' THEN 'queued' ELSE 'running' END,
           CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER)
    FROM jobs WHERE status IN ('queued','running','cancel_requested');

CREATE TABLE IF NOT EXISTS conversion_totals (
    id INTEGER PRIMARY KEY CHECK (id=1),
    completed INTEGER NOT NULL, timed INTEGER NOT NULL, elapsed_us INTEGER NOT NULL
);
INSERT OR IGNORE INTO conversion_totals
    SELECT 1,COUNT(*),0,0 FROM jobs WHERE status IN ('succeeded','expired');
CREATE TABLE IF NOT EXISTS idempotency (
    owner TEXT NOT NULL, endpoint TEXT NOT NULL, key TEXT NOT NULL, fingerprint TEXT NOT NULL,
    resource TEXT NOT NULL, expires INTEGER NOT NULL, PRIMARY KEY(owner, endpoint, key)
);
CREATE INDEX IF NOT EXISTS idempotency_expiry ON idempotency(expires);
";

// The empty account ID is the credential's total, including legacy objects.
const OBJECT_USAGE_MIGRATION: &str = "
ALTER TABLE objects ADD COLUMN quota_account_id TEXT;
CREATE TABLE object_usage (
    owner TEXT NOT NULL REFERENCES credentials(id), account_id TEXT NOT NULL,
    bytes INTEGER NOT NULL CHECK (bytes>=0), objects INTEGER NOT NULL CHECK (objects>=0),
    active INTEGER NOT NULL CHECK (active>=0), PRIMARY KEY(owner, account_id)
) WITHOUT ROWID;
CREATE INDEX object_usage_credential_totals ON object_usage(owner) WHERE account_id='';
INSERT INTO object_usage(owner,account_id,bytes,objects,active)
    SELECT owner,'',SUM(bytes),COUNT(*),COUNT(CASE WHEN deleted IS NULL THEN 1 END)
    FROM objects WHERE removed=0 GROUP BY owner;
CREATE TRIGGER object_usage_add AFTER INSERT ON objects WHEN NEW.removed=0
BEGIN
    INSERT INTO object_usage(owner,account_id,bytes,objects,active)
    SELECT NEW.owner,account_id,NEW.bytes,1,NEW.deleted IS NULL
    FROM (SELECT '' AS account_id UNION ALL SELECT NEW.quota_account_id)
    WHERE account_id IS NOT NULL
    ON CONFLICT(owner,account_id) DO UPDATE SET
        bytes=bytes+excluded.bytes,objects=objects+excluded.objects,active=active+excluded.active;
END;
CREATE TRIGGER object_usage_release AFTER UPDATE OF removed,deleted ON objects
WHEN (OLD.removed=0 AND NEW.removed=1) OR (OLD.deleted IS NULL AND NEW.deleted IS NOT NULL)
BEGIN
    UPDATE object_usage SET
        bytes=bytes-CASE WHEN OLD.removed=0 AND NEW.removed=1 THEN OLD.bytes ELSE 0 END,
        objects=objects-(OLD.removed=0 AND NEW.removed=1),
        active=active-(OLD.deleted IS NULL AND NEW.deleted IS NOT NULL)
    WHERE owner=NEW.owner AND account_id IN ('',NEW.quota_account_id);
END;
";

#[derive(Clone)]
pub struct Db {
    inner: Arc<Mutex<Connection>>,
    waiting: Arc<Semaphore>,
    account_limits: Arc<HashMap<String, u64>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reject {
    CredentialLimit,
    Busy,
    Quota,
    AccountQuota,
    Conflict,
    Missing,
    NameTaken,
    Terminal,
    Unauthorized,
}

impl fmt::Display for Reject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Reject {}

pub struct Idempotency {
    pub key: String,
    pub fingerprint: String,
}

#[derive(Serialize)]
pub struct Usage {
    pub object_bytes: u64,
    pub object_count: usize,
    pub object_bytes_reserved: u64,
    pub temporary_bytes: u64,
    pub temporary_bytes_reserved: u64,
    pub queued: usize,
    pub running: usize,
}

pub enum Outcome {
    Temporary(Blob, i64),
    Permanent(Object, i64),
    Failed(&'static str),
}

pub enum Finalized {
    Published,
    Terminal,
    Stale,
}

#[derive(Serialize)]
pub struct PublicStats {
    pub stored_bytes: u64,
    pub permanent_bytes: u64,
    pub temporary_bytes: u64,
    pub permanent_images: u64,
    pub completed_conversions: u64,
    pub average_conversion_ms: Option<f64>,
    pub queued: u64,
    pub running: u64,
    pub sampled_at: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct QueueActivity {
    pub window_start: i64,
    pub queued: u64,
    pub running: u64,
}

pub struct Removal {
    pub id: String,
    pub path: String,
    pub kind: RemovalKind,
}

pub enum RemovalKind {
    Object,
    Result,
    Source,
}

impl Db {
    pub fn open(path: PathBuf, account_limits: HashMap<String, u64>) -> Result<Self> {
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(3))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        conn.execute_batch(SCHEMA)?;
        migrate_object_usage(&mut conn)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(conn)),
            waiting: Arc::new(Semaphore::new(12)),
            account_limits: Arc::new(account_limits),
        })
    }

    pub async fn call<T: Send + 'static>(
        &self,
        action: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let permit = Arc::clone(&self.waiting).acquire_owned().await?;
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut conn = inner
                .lock()
                .map_err(|_| anyhow::anyhow!("Database lock poisoned"))?;
            action(&mut conn)
        })
        .await?
    }

    pub async fn recover(&self) -> Result<()> {
        self.call(|conn| {
            let tx = conn.transaction()?;
            tx.execute("UPDATE jobs SET status='queued' WHERE status='running' AND attempt < 2 AND deadline > ?1", [now()])?;
            tx.execute("UPDATE jobs SET status='failed', error='worker_interrupted', finished=?1 WHERE status='running'", [now()])?;
            tx.execute("UPDATE jobs SET status='canceled', finished=?1 WHERE status='cancel_requested'", [now()])?;
            tx.commit()?;
            Ok(())
        }).await
    }

    pub async fn register(&self, id: String, name: String, password: String) -> Result<()> {
        self.call(move |conn| {
            let inserted = conn.execute("INSERT INTO credentials(id,name,password) VALUES (?1,?2,?3) ON CONFLICT(name) DO NOTHING", params![id, name, password])?;
            ensure!(inserted == 1, Reject::NameTaken);
            Ok(())
        }).await
    }

    pub async fn credentials(
        &self,
        field: &'static str,
        value: String,
    ) -> Result<Option<(String, String)>> {
        self.call(move |conn| {
            let sql = match field {
                "name" => "SELECT id,password FROM credentials WHERE name=?1",
                _ => "SELECT id,password FROM credentials WHERE id=?1",
            };
            Ok(conn
                .query_row(sql, [value], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()?)
        })
        .await
    }

    pub async fn issue(
        &self,
        owner: String,
        password_hash: String,
        digest: String,
        expires: i64,
    ) -> Result<()> {
        self.call(move |conn| {
            let inserted = conn.execute(
                "INSERT INTO tokens SELECT ?1,id,?4 FROM credentials WHERE id=?2 AND password=?3",
                params![digest, owner, password_hash, expires],
            )?;
            ensure!(inserted == 1, Reject::Unauthorized);
            Ok(())
        })
        .await
    }

    pub async fn owner(&self, digest: String) -> Result<Option<String>> {
        self.call(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT owner FROM tokens WHERE digest=?1 AND expires>?2",
                    params![digest, now()],
                    |r| r.get(0),
                )
                .optional()?)
        })
        .await
    }

    pub async fn rotate(&self, owner: String, previous: String, replacement: String) -> Result<()> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let updated = tx.execute(
                "UPDATE credentials SET password=?1 WHERE id=?2 AND password=?3",
                params![replacement, owner, previous],
            )?;
            ensure!(updated == 1, Reject::Unauthorized);
            tx.execute("DELETE FROM tokens WHERE owner=?1", [owner])?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn usage(&self, owner: String) -> Result<Usage> {
        self.call(move |conn| usage(conn, &owner)).await
    }

    pub fn account_limit(&self, owner: &str) -> u64 {
        account_limit(&self.account_limits, owner)
    }

    pub async fn account_usage(&self, owner: String, account_id: String) -> Result<u64> {
        self.call(move |conn| object_usage(conn, &owner, &account_id).map(|(bytes, _)| bytes))
            .await
    }

    pub async fn queue_activity(&self, window_start: i64) -> Result<QueueActivity> {
        self.call(move |conn| read_queue_activity(conn, window_start))
            .await
    }

    pub async fn public_stats(&self) -> Result<PublicStats> {
        self.call(|conn| {
            let (permanent_bytes, permanent_images, temporary_bytes, completed, timed, elapsed, queued, running): (i64,i64,i64,i64,i64,i64,i64,i64) =
                conn.query_row(
                    "SELECT
                        (SELECT COALESCE(SUM(bytes),0) FROM object_usage WHERE account_id=''),
                        (SELECT COALESCE(SUM(active),0) FROM object_usage WHERE account_id=''),
                        (SELECT COALESCE(SUM(result_bytes),0) FROM jobs WHERE result_path IS NOT NULL),
                        completed,timed,elapsed_us,
                        (SELECT COUNT(*) FROM jobs WHERE status='queued'),
                        (SELECT COUNT(*) FROM jobs WHERE status IN ('running','cancel_requested'))
                    FROM conversion_totals WHERE id=1",
                    [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?)),
                )?;
            Ok(PublicStats {
                stored_bytes: (permanent_bytes + temporary_bytes) as u64,
                permanent_bytes: permanent_bytes as u64,
                temporary_bytes: temporary_bytes as u64,
                permanent_images: permanent_images as u64,
                completed_conversions: completed as u64,
                average_conversion_ms: (timed > 0).then(|| elapsed as f64 / timed as f64 / 1000.0),
                queued: queued as u64,
                running: running as u64,
                sampled_at: crate::model::time(now()),
            })
        }).await
    }

    pub async fn submit(
        &self,
        config: Config,
        job: Job,
        idem: Option<Idempotency>,
    ) -> Result<String> {
        let account_limit = self.account_limit(&job.owner);
        self.call(move |conn| {
            let tx = conn.transaction()?;
            if let Some(id) = replay(&tx, &job.owner, "jobs", idem.as_ref())? {
                return Ok(id);
            }
            if let Some(id) = &job.source_object {
                ensure!(object(&tx, id)?.is_some_and(|value| value.owner == job.owner && value.deleted.is_none()), Reject::Missing);
            }
            let used = usage(&tx, &job.owner)?;
            ensure!(used.queued + used.running < config.per_credential_jobs, Reject::CredentialLimit);
            let (queued, same_class): (i64, i64) = tx.query_row(
                "SELECT COUNT(*),COUNT(CASE WHEN heavy=?1 THEN 1 END) FROM jobs WHERE status='queued'",
                [job.heavy], |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let other_reserve = if job.heavy { config.ordinary_reserve } else { config.heavy_reserve };
            ensure!(queued < config.queue as i64 && same_class < (config.queue - other_reserve) as i64, Reject::Busy);
            let reserve = job.options.compression.max_bytes.unwrap_or(config.max_output);
            let permanent = matches!(job.options.destination, Destination::Object { .. });
            if permanent {
                if let Destination::Object { quota_account_id: Some(account_id), .. } = &job.options.destination {
                    ensure!(account_has_room(&tx, &job.owner, account_id, 1, account_limit)?, Reject::AccountQuota);
                }
                object_room(&tx, &config, &job.owner, &used, reserve)?;
            } else {
                let global: i64 = tx.query_row(
                    &format!("SELECT COALESCE(SUM(CASE WHEN status IN {LIVE} THEN reserve ELSE COALESCE(result_bytes,0) END),0) FROM jobs WHERE permanent=0"),
                    [], |row| row.get(0),
                )?;
                ensure!(used.temporary_bytes.saturating_add(used.temporary_bytes_reserved).saturating_add(reserve) <= config.credential_temporary_bytes, Reject::CredentialLimit);
                ensure!((global as u64).saturating_add(reserve) <= config.temporary_bytes, Reject::Busy);
            }
            tx.execute(
                "INSERT INTO jobs(id,owner,source_object,source,source_path,options,status,heavy,queued,deadline,reserve,permanent)
                 VALUES (?1,?2,?3,?4,?5,?6,'queued',?7,?8,?9,?10,?11)",
                params![job.id, job.owner, job.source_object, serde_json::to_string(&job.source)?, job.source.relative,
                    serde_json::to_string(&job.options)?, job.heavy, job.queued, job.deadline, reserve as i64, permanent],
            )?;
            remember(&tx, &job.owner, "jobs", idem.as_ref(), &job.id)?;
            tx.commit()?;
            Ok(job.id)
        }).await
    }

    pub async fn jobs(&self) -> Result<Vec<Job>> {
        self.call(|conn| {
            let stamp = now();
            conn.execute("UPDATE jobs SET status='failed',error='queue_deadline_exceeded',finished=?1 WHERE status='queued' AND deadline<=?1", [stamp])?;
            let mut statement = conn.prepare(&format!("SELECT {JOB} FROM jobs WHERE status='queued' ORDER BY queued,id"))?;
            Ok(statement.query_map([], read_job)?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }

    pub async fn job(&self, id: String) -> Result<Option<Job>> {
        self.call(move |conn| job(conn, &id)).await
    }

    pub async fn claim(&self, id: String) -> Result<bool> {
        self.call(move |conn| Ok(conn.execute(
            "UPDATE jobs SET status='running',attempt=attempt+1 WHERE id=?1 AND status='queued' AND deadline>?2",
            params![id, now()],
        )? == 1)).await
    }

    pub async fn cancel(&self, owner: String, id: String) -> Result<bool> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let job = job(&tx, &id)?
                .filter(|value| value.owner == owner)
                .ok_or(Reject::Missing)?;
            let pending = match job.status.as_str() {
                "queued" => {
                    tx.execute(
                        "UPDATE jobs SET status='canceled',finished=?1 WHERE id=?2",
                        params![now(), id],
                    )?;
                    false
                }
                "running" => {
                    tx.execute(
                        "UPDATE jobs SET status='cancel_requested' WHERE id=?1",
                        [&id],
                    )?;
                    true
                }
                "cancel_requested" => true,
                "canceled" => false,
                _ => return Err(Reject::Terminal.into()),
            };
            tx.commit()?;
            Ok(pending)
        })
        .await
    }

    pub async fn retry(&self, id: String, attempt: u32) -> Result<bool> {
        self.call(move |conn| Ok(conn.execute(
            "UPDATE jobs SET status='queued' WHERE id=?1 AND attempt=?2 AND attempt<2 AND status='running' AND deadline>?3",
            params![id, attempt, now()],
        )? == 1)).await
    }

    pub async fn finish(&self, id: String, attempt: u32, outcome: Outcome) -> Result<Finalized> {
        let account_limits = Arc::clone(&self.account_limits);
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let Some(job) = job(&tx, &id)? else { return Ok(Finalized::Stale); };
            if attempt != job.attempt || !matches!(job.status.as_str(), "running" | "cancel_requested") {
                return Ok(Finalized::Stale);
            }
            let stamp = now();
            let result = if job.status == "cancel_requested" {
                tx.execute("UPDATE jobs SET status='canceled',finished=?1 WHERE id=?2", params![stamp, id])?;
                Finalized::Terminal
            } else {
                match outcome {
                    Outcome::Temporary(blob, elapsed) => {
                        tx.execute(
                            "UPDATE jobs SET status='succeeded',finished=?1,expires=?2,result=?3,result_path=?4,result_bytes=?5 WHERE id=?6",
                            params![stamp, stamp + RESULT_TTL, serde_json::to_string(&blob)?, blob.relative, blob.bytes as i64, id],
                        )?;
                        tx.execute("UPDATE conversion_totals SET completed=completed+1,timed=timed+1,elapsed_us=elapsed_us+?1 WHERE id=1", [elapsed])?;
                        Finalized::Published
                    }
                    Outcome::Permanent(object, elapsed) => {
                        if let Some(account_id) = &object.quota_account_id
                            && !account_has_room(&tx, &object.owner, account_id, object.blob.bytes, account_limit(&account_limits, &object.owner))?
                        {
                            tx.execute("UPDATE jobs SET status='failed',finished=?1,error='account_storage_quota_exceeded' WHERE id=?2", params![stamp, id])?;
                            tx.commit()?;
                            return Ok(Finalized::Terminal);
                        }
                        insert_object(&tx, &object)?;
                        tx.execute("UPDATE jobs SET status='succeeded',finished=?1,object_id=?2 WHERE id=?3", params![stamp, object.id, id])?;
                        tx.execute("UPDATE conversion_totals SET completed=completed+1,timed=timed+1,elapsed_us=elapsed_us+?1 WHERE id=1", [elapsed])?;
                        Finalized::Published
                    }
                    Outcome::Failed(code) => {
                        tx.execute("UPDATE jobs SET status='failed',finished=?1,error=?2 WHERE id=?3", params![stamp, code, id])?;
                        Finalized::Terminal
                    }
                }
            };
            tx.commit()?;
            Ok(result)
        }).await
    }

    pub async fn put_object(
        &self,
        config: Config,
        value: Object,
        idem: Option<Idempotency>,
    ) -> Result<String> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            if let Some(id) = replay(&tx, &value.owner, "objects", idem.as_ref())? {
                return Ok(id);
            }
            let used = usage(&tx, &value.owner)?;
            object_room(&tx, &config, &value.owner, &used, value.blob.bytes)?;
            insert_object(&tx, &value)?;
            remember(&tx, &value.owner, "objects", idem.as_ref(), &value.id)?;
            tx.commit()?;
            Ok(value.id)
        })
        .await
    }

    pub async fn object(&self, id: String) -> Result<Option<Object>> {
        self.call(move |conn| object(conn, &id)).await
    }

    pub async fn objects(
        &self,
        owner: String,
        cursor: Option<(i64, String)>,
        limit: usize,
    ) -> Result<Vec<Object>> {
        self.call(move |conn| {
            let (before, id) = cursor.unwrap_or((i64::MAX, String::new()));
            let sql = format!("SELECT {OBJECT} FROM objects WHERE owner=?1 AND deleted IS NULL AND (created,id)<(?2,?3) ORDER BY created DESC,id DESC LIMIT ?4");
            let mut statement = conn.prepare(&sql)?;
            Ok(statement.query_map(params![owner, before, id, limit as i64], read_object)?.collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }

    pub async fn patch(
        &self,
        owner: String,
        id: String,
        visibility: Option<Visibility>,
        name: Option<Option<String>>,
    ) -> Result<Object> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            let mut item = object(&tx, &id)?
                .filter(|value| value.owner == owner && value.deleted.is_none())
                .ok_or(Reject::Missing)?;
            if let Some(value) = visibility {
                item.visibility = value;
            }
            if let Some(value) = name {
                item.display_name = value;
            }
            tx.execute(
                "UPDATE objects SET visibility=?1,display_name=?2 WHERE id=?3",
                params![item.visibility == Visibility::Public, item.display_name, id],
            )?;
            tx.commit()?;
            Ok(item)
        })
        .await
    }

    pub async fn delete(&self, owner: String, id: String) -> Result<()> {
        self.call(move |conn| {
            let updated = conn.execute(
                "UPDATE objects SET deleted=COALESCE(deleted,?1) WHERE id=?2 AND owner=?3",
                params![now(), id, owner],
            )?;
            ensure!(updated == 1, Reject::Missing);
            Ok(())
        })
        .await
    }

    pub async fn cleanup(&self) -> Result<Vec<Removal>> {
        self.call(|conn| {
            let stamp = now();
            let tx = conn.transaction()?;
            tx.execute("UPDATE jobs SET status='expired' WHERE result_path IS NOT NULL AND expires<=?1 AND status='succeeded'", [stamp])?;
            tx.execute("DELETE FROM tokens WHERE expires<=?1", [stamp])?;
            tx.execute("DELETE FROM queue_activity WHERE left_ms < ?1", [(stamp - RECORD_TTL) * 1000])?;
            tx.execute("DELETE FROM idempotency WHERE expires<=?1", [stamp])?;
            tx.execute("DELETE FROM jobs WHERE finished<=?1 AND result_path IS NULL AND (source_object IS NOT NULL OR source_removed=1)", [stamp - RECORD_TTL])?;
            tx.execute("DELETE FROM objects WHERE removed=1 AND deleted<=?1", [stamp - RECORD_TTL])?;
            let mut removed = Vec::new();
            {
                let mut statement = tx.prepare("SELECT id,result_path FROM jobs WHERE status='expired' AND result_path IS NOT NULL ORDER BY expires LIMIT 512")?;
                for row in statement.query_map([], |r| Ok(Removal { id: r.get(0)?, path: r.get(1)?, kind: RemovalKind::Result }))? {
                    removed.push(row?);
                }
            }
            {
                let sql = format!("SELECT id,path FROM objects o WHERE deleted IS NOT NULL AND removed=0
                    AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.source_object=o.id AND j.status IN {LIVE}) ORDER BY deleted LIMIT 512");
                let mut statement = tx.prepare(&sql)?;
                for row in statement.query_map([], |r| Ok(Removal { id: r.get(0)?, path: r.get(1)?, kind: RemovalKind::Object }))? {
                    removed.push(row?);
                }
            }
            {
                let sql = "SELECT id,source_path FROM jobs WHERE source_object IS NULL AND source_removed=0 AND finished IS NOT NULL ORDER BY finished LIMIT 512";
                let mut statement = tx.prepare(sql)?;
                for row in statement.query_map([], |r| Ok(Removal { id: r.get(0)?, path: r.get(1)?, kind: RemovalKind::Source }))? {
                    removed.push(row?);
                }
            }
            tx.commit()?;
            Ok(removed)
        }).await
    }

    pub async fn removed(&self, values: Vec<Removal>) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        self.call(move |conn| {
            let tx = conn.transaction()?;
            for value in values {
                let sql = match value.kind {
                    RemovalKind::Object => "UPDATE objects SET removed=1 WHERE id=?1 AND deleted IS NOT NULL",
                    RemovalKind::Result => "UPDATE jobs SET result_path=NULL,result_bytes=NULL,result=NULL WHERE id=?1 AND status='expired'",
                    RemovalKind::Source => "UPDATE jobs SET source_removed=1 WHERE id=?1",
                };
                tx.prepare_cached(sql)?.execute([&value.id])?;
            }
            tx.commit()?;
            Ok(())
        }).await
    }

    pub async fn paths(&self) -> Result<HashSet<String>> {
        self.call(|conn| {
            let sql = format!(
                "SELECT source_path FROM jobs WHERE status IN {LIVE} AND source_object IS NULL
                UNION SELECT result_path FROM jobs WHERE result_path IS NOT NULL
                UNION SELECT path FROM objects WHERE removed=0"
            );
            let mut stmt = conn.prepare(&sql)?;
            Ok(stmt
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<HashSet<_>>>()?)
        })
        .await
    }
}

fn migrate_object_usage(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let migrated: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('objects') WHERE name='quota_account_id')",
        [],
        |row| row.get(0),
    )?;
    if !migrated {
        tx.execute_batch(OBJECT_USAGE_MIGRATION)?;
    }
    tx.commit()?;
    Ok(())
}

fn object_usage(conn: &Connection, owner: &str, account_id: &str) -> Result<(u64, usize)> {
    let row = conn
        .prepare_cached("SELECT bytes,objects FROM object_usage WHERE owner=?1 AND account_id=?2")?
        .query_row(params![owner, account_id], |row| {
            Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as usize))
        })
        .optional()?;
    Ok(row.unwrap_or_default())
}

fn account_limit(overrides: &HashMap<String, u64>, owner: &str) -> u64 {
    overrides
        .get(owner)
        .copied()
        .unwrap_or(ACCOUNT_OBJECT_BYTES)
}

fn account_has_room(
    conn: &Connection,
    owner: &str,
    account_id: &str,
    bytes: u64,
    limit: u64,
) -> Result<bool> {
    let (used, _) = object_usage(conn, owner, account_id)?;
    Ok(used.saturating_add(bytes) <= limit)
}

fn object_room(
    conn: &Connection,
    config: &Config,
    owner: &str,
    used: &Usage,
    bytes: u64,
) -> Result<()> {
    let pending: i64 = conn.query_row(
        &format!("SELECT COUNT(*) FROM jobs WHERE owner=?1 AND permanent=1 AND status IN {LIVE}"),
        [owner],
        |r| r.get(0),
    )?;
    ensure!(
        used.object_count.saturating_add(pending as usize) < config.object_count,
        Reject::Quota
    );
    ensure!(
        used.object_bytes
            .saturating_add(used.object_bytes_reserved)
            .saturating_add(bytes)
            <= config.object_bytes,
        Reject::Quota
    );
    Ok(())
}

fn usage(conn: &Connection, owner: &str) -> Result<Usage> {
    let (object_bytes, object_count) = object_usage(conn, owner, "")?;
    let sql = format!(
        "SELECT
        COALESCE(SUM(CASE WHEN permanent=1 AND status IN {LIVE} THEN reserve END),0),
        (SELECT COALESCE(SUM(result_bytes),0) FROM jobs WHERE owner=?1 AND result_path IS NOT NULL),
        COALESCE(SUM(CASE WHEN permanent=0 AND status IN {LIVE} THEN reserve END),0),
        COUNT(CASE WHEN status='queued' THEN 1 END),
        COUNT(CASE WHEN status IN ('running','cancel_requested') THEN 1 END)
        FROM jobs WHERE owner=?1 AND status IN {LIVE}"
    );
    Ok(conn.query_row(&sql, [owner], |r| {
        Ok(Usage {
            object_bytes,
            object_count,
            object_bytes_reserved: r.get::<_, i64>(0)? as u64,
            temporary_bytes: r.get::<_, i64>(1)? as u64,
            temporary_bytes_reserved: r.get::<_, i64>(2)? as u64,
            queued: r.get::<_, i64>(3)? as usize,
            running: r.get::<_, i64>(4)? as usize,
        })
    })?)
}

fn replay(
    tx: &Transaction<'_>,
    owner: &str,
    endpoint: &str,
    key: Option<&Idempotency>,
) -> Result<Option<String>> {
    let Some(key) = key else {
        return Ok(None);
    };
    let row: Option<(String, String)> = tx.query_row(
        "SELECT fingerprint,resource FROM idempotency WHERE owner=?1 AND endpoint=?2 AND key=?3 AND expires>?4",
        params![owner, endpoint, key.key, now()], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    match row {
        Some((fingerprint, resource)) if fingerprint == key.fingerprint => Ok(Some(resource)),
        Some(_) => Err(Reject::Conflict.into()),
        None => Ok(None),
    }
}

fn remember(
    tx: &Transaction<'_>,
    owner: &str,
    endpoint: &str,
    key: Option<&Idempotency>,
    resource: &str,
) -> Result<()> {
    if let Some(key) = key {
        tx.execute(
            "INSERT INTO idempotency VALUES (?1,?2,?3,?4,?5,?6)
             ON CONFLICT(owner,endpoint,key) DO UPDATE SET fingerprint=excluded.fingerprint,resource=excluded.resource,expires=excluded.expires",
            params![owner, endpoint, key.key, key.fingerprint, resource, now() + RECORD_TTL],
        )?;
    }
    Ok(())
}

fn insert_object(tx: &Transaction<'_>, item: &Object) -> Result<()> {
    tx.execute("INSERT INTO objects(id,owner,blob,path,bytes,visibility,display_name,created,quota_account_id) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![item.id, item.owner, serde_json::to_string(&item.blob)?, item.blob.relative, item.blob.bytes as i64,
            item.visibility == Visibility::Public, item.display_name, item.created, item.quota_account_id])?;
    Ok(())
}

fn job(conn: &Connection, id: &str) -> Result<Option<Job>> {
    Ok(conn
        .query_row(
            &format!("SELECT {JOB} FROM jobs WHERE id=?1"),
            [id],
            read_job,
        )
        .optional()?)
}

fn object(conn: &Connection, id: &str) -> Result<Option<Object>> {
    Ok(conn
        .query_row(
            &format!("SELECT {OBJECT} FROM objects WHERE id=?1"),
            [id],
            read_object,
        )
        .optional()?)
}

fn read_job(r: &Row<'_>) -> rusqlite::Result<Job> {
    Ok(Job {
        id: r.get(0)?,
        owner: r.get(1)?,
        source_object: r.get(2)?,
        source: json(r, 3)?,
        options: json(r, 4)?,
        status: r.get(5)?,
        heavy: r.get(6)?,
        queued: r.get(7)?,
        deadline: r.get(8)?,
        attempt: r.get(9)?,
        finished: r.get(10)?,
        expires: r.get(11)?,
        result: r
            .get::<_, Option<String>>(12)?
            .map(|value| decode(12, &value))
            .transpose()?,
        object_id: r.get(13)?,
        error: r.get(14)?,
    })
}

fn read_object(r: &Row<'_>) -> rusqlite::Result<Object> {
    Ok(Object {
        id: r.get(0)?,
        owner: r.get(1)?,
        blob: json(r, 2)?,
        visibility: if r.get(3)? {
            Visibility::Public
        } else {
            Visibility::Private
        },
        display_name: r.get(4)?,
        created: r.get(5)?,
        deleted: r.get(6)?,
        quota_account_id: r.get(7)?,
    })
}

fn json<T: DeserializeOwned>(r: &Row<'_>, i: usize) -> rusqlite::Result<T> {
    decode(i, &r.get::<_, String>(i)?)
}

fn decode<T: DeserializeOwned>(i: usize, value: &str) -> rusqlite::Result<T> {
    serde_json::from_str(value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(i, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn read_queue_activity(conn: &Connection, window_start: i64) -> Result<QueueActivity> {
    // A job can move through the same stage more than once if it is retried.
    // UNION keeps each job/stage pair unique within the sampled second.
    let (queued, running): (i64, i64) = conn.query_row(
        "WITH seen AS (
            SELECT job_id,stage FROM queue_activity WHERE left_ms IS NULL AND entered_ms < ?2
            UNION
            SELECT job_id,stage FROM queue_activity WHERE left_ms >= ?1 AND entered_ms < ?2
        )
        SELECT COALESCE(SUM(stage='queued'),0), COALESCE(SUM(stage='running'),0) FROM seen",
        params![window_start * 1000, (window_start + 1) * 1000],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(QueueActivity {
        window_start,
        queued: queued as u64,
        running: running as u64,
    })
}

#[cfg(test)]
mod object_usage_tests {
    use super::*;
    use crate::model::{Format, Image};

    #[test]
    fn migrates_legacy_totals_once_and_releases_space_on_reclaim() -> Result<()> {
        let mut db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(
            "INSERT INTO credentials VALUES('project','project','hash');
             INSERT INTO objects(id,owner,blob,path,bytes,visibility,created,deleted,removed) VALUES
               ('live','project','{}','live',100,1,0,NULL,0),
               ('deleted','project','{}','deleted',200,1,0,1,0),
               ('reclaimed','project','{}','reclaimed',300,1,0,1,1);",
        )?;
        migrate_object_usage(&mut db)?;
        migrate_object_usage(&mut db)?;
        assert_eq!(object_usage(&db, "project", "")?, (300, 2));
        assert_eq!(object_usage(&db, "project", "account")?, (0, 0));
        db.execute_batch(
            "INSERT INTO objects(id,owner,blob,path,bytes,visibility,created,quota_account_id)
               VALUES('new','project','{}','new',400,1,0,'account');
             UPDATE objects SET deleted=1 WHERE id='new';
             UPDATE objects SET deleted=COALESCE(deleted,2) WHERE id='new';",
        )?;
        assert_eq!(object_usage(&db, "project", "account")?, (400, 1));
        db.execute_batch(
            "UPDATE objects SET removed=1 WHERE id IN ('deleted','new');
             UPDATE objects SET removed=1 WHERE id='new';
             DELETE FROM objects WHERE removed=1;",
        )?;
        assert_eq!(object_usage(&db, "project", "account")?, (0, 0));
        assert_eq!(object_usage(&db, "project", "")?, (100, 1));
        Ok(())
    }

    #[tokio::test]
    async fn only_one_concurrent_publication_can_fill_the_account() -> Result<()> {
        let override_bytes = 7_464_800_000_u64;
        let mut conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        migrate_object_usage(&mut conn)?;
        conn.execute_batch("INSERT INTO credentials VALUES('project','project','hash');")?;
        conn.execute(
            "INSERT INTO objects(id,owner,blob,path,bytes,visibility,created,quota_account_id)
             VALUES('existing','project','{}','existing',?1,1,0,'account')",
            [override_bytes as i64 - 75],
        )?;
        let blob = Blob {
            relative: String::new(),
            bytes: 75,
            digest: String::new(),
            image: Image {
                format: Format::Webp,
                width: 1,
                height: 1,
                bands: 3,
                bytes_per_sample: 1,
            },
        };
        for id in ["one", "two"] {
            conn.execute(
                "INSERT INTO jobs(id,owner,source,source_path,options,status,heavy,queued,deadline,reserve,permanent,attempt)
                 VALUES(?1,'project',?2,?1,?3,'running',0,0,0,100,1,1)",
                params![id, serde_json::to_string(&blob)?, r#"{"format":"webp"}"#],
            )?;
        }
        let db = Db {
            inner: Arc::new(Mutex::new(conn)),
            waiting: Arc::new(Semaphore::new(2)),
            account_limits: Arc::new(HashMap::from([("project".into(), override_bytes)])),
        };
        let publication = |id: &str| {
            let mut blob = blob.clone();
            blob.relative = id.into();
            Outcome::Permanent(
                Object {
                    id: id.into(),
                    owner: "project".into(),
                    blob,
                    visibility: Visibility::Public,
                    display_name: None,
                    created: 0,
                    deleted: None,
                    quota_account_id: Some("account".into()),
                },
                1,
            )
        };
        let (one, two) = tokio::join!(
            db.finish("one".into(), 1, publication("one")),
            db.finish("two".into(), 1, publication("two"))
        );
        assert!(matches!(
            (one?, two?),
            (Finalized::Published, Finalized::Terminal)
                | (Finalized::Terminal, Finalized::Published)
        ));
        assert_eq!(
            db.account_usage("project".into(), "account".into()).await?,
            override_bytes
        );
        assert_eq!(db.account_limit("project"), override_bytes);
        assert_eq!(db.account_limit("other"), ACCOUNT_OBJECT_BYTES);
        assert_eq!(db.account_usage("project".into(), "other".into()).await?, 0);
        let mut failed = 0;
        for id in ["one", "two"] {
            let job = db.job(id.into()).await?.unwrap();
            if job.status == "failed" {
                assert_eq!(job.error.as_deref(), Some("account_storage_quota_exceeded"));
                assert!(job.object_id.is_none());
                failed += 1;
            }
        }
        assert_eq!(failed, 1);
        Ok(())
    }
}

#[cfg(test)]
mod queue_activity_tests {
    use super::*;

    #[test]
    fn samples_a_complete_second_and_deduplicates_retries() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(
            "INSERT INTO queue_activity(job_id,stage,entered_ms,left_ms) VALUES
              ('short','queued',10010,10020),
              ('short','running',10020,10080),
              ('short','running',10200,10250),
              ('older','queued',9800,10120),
              ('running','running',9900,NULL),
              ('waiting','queued',10040,NULL),
              ('future','queued',11000,NULL),
              ('past','running',9300,9999);",
        )?;
        assert_eq!(
            read_queue_activity(&db, 10)?,
            QueueActivity {
                window_start: 10,
                queued: 3,
                running: 2
            }
        );
        assert_eq!(
            read_queue_activity(&db, 11)?,
            QueueActivity {
                window_start: 11,
                queued: 2,
                running: 1
            }
        );
        Ok(())
    }

    #[test]
    fn triggers_record_short_jobs_and_keep_canceling_jobs_in_processing() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(SCHEMA)?;
        db.execute_batch(
            "INSERT INTO credentials VALUES('owner','owner','hash');
             INSERT INTO jobs(id,owner,source,source_path,options,status,heavy,queued,deadline,reserve,permanent)
               VALUES('job','owner','{}','input','{}','queued',0,0,0,0,0);
             UPDATE jobs SET status='running' WHERE id='job';
             UPDATE jobs SET status='cancel_requested' WHERE id='job';
             UPDATE jobs SET status='canceled' WHERE id='job';",
        )?;
        let periods: i64 = db.query_row(
            "SELECT COUNT(*) FROM queue_activity WHERE left_ms IS NOT NULL",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(periods, 2);
        let first: i64 =
            db.query_row("SELECT MIN(entered_ms)/1000 FROM queue_activity", [], |r| {
                r.get(0)
            })?;
        let last: i64 = db.query_row("SELECT MAX(left_ms)/1000 FROM queue_activity", [], |r| {
            r.get(0)
        })?;
        let samples = (first..=last)
            .map(|second| read_queue_activity(&db, second))
            .collect::<Result<Vec<_>>>()?;
        assert!(samples.iter().any(|sample| sample.queued == 1));
        assert!(samples.iter().any(|sample| sample.running == 1));
        Ok(())
    }
}
