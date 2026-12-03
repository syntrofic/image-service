use crate::model::{Blob, Config, Job, Options, Origin, RECORD_TTL, now};
use anyhow::{Result, bail, ensure};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::HashSet,
    fmt,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Semaphore;

const LIVE: &str = "('fetching','queued','running','cancel_requested')";
const JOB: &str = "id, owner, source, origin, options, status, heavy, queued, deadline, attempt, finished, expires, result, error";
const SCHEMA_VERSION: i64 = 1;
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS credentials (
    id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, password TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tokens (
    digest TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES credentials(id), expires INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS tokens_owner ON tokens(owner);
CREATE INDEX IF NOT EXISTS tokens_expiry ON tokens(expires);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES credentials(id),
    source TEXT NOT NULL, source_path TEXT NOT NULL, options TEXT NOT NULL,
    status TEXT NOT NULL, heavy INTEGER NOT NULL, queued INTEGER NOT NULL, deadline INTEGER NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0, finished INTEGER, expires INTEGER, result TEXT,
    result_path TEXT, result_bytes INTEGER, error TEXT,
    reserve INTEGER NOT NULL, source_removed INTEGER NOT NULL DEFAULT 0,
    origin TEXT, cache_key TEXT
);
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, heavy, queued, id);
CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(owner, status);
CREATE INDEX IF NOT EXISTS jobs_expiry ON jobs(expires) WHERE result_path IS NOT NULL;
CREATE INDEX IF NOT EXISTS jobs_owner_results ON jobs(owner) WHERE result_path IS NOT NULL;
CREATE INDEX IF NOT EXISTS jobs_source_cleanup ON jobs(finished) WHERE source_removed=0 AND finished IS NOT NULL;
CREATE INDEX IF NOT EXISTS jobs_cache ON jobs(owner, cache_key) WHERE cache_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS queue_activity (
    job_id TEXT NOT NULL,
    stage TEXT NOT NULL CHECK(stage IN ('queued','running')),
    entered_ms INTEGER NOT NULL,
    left_ms INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS queue_activity_open ON queue_activity(job_id) WHERE left_ms IS NULL;
CREATE INDEX IF NOT EXISTS queue_activity_recent ON queue_activity(left_ms) WHERE left_ms IS NOT NULL;
CREATE TRIGGER IF NOT EXISTS record_queue_entry AFTER INSERT ON jobs
WHEN NEW.status IN ('fetching','queued','running','cancel_requested')
BEGIN
    INSERT INTO queue_activity(job_id,stage,entered_ms)
    VALUES (NEW.id, CASE WHEN NEW.status IN ('fetching','queued') THEN 'queued' ELSE 'running' END,
            CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER));
END;
CREATE TRIGGER IF NOT EXISTS record_queue_change AFTER UPDATE OF status ON jobs
WHEN (CASE OLD.status WHEN 'cancel_requested' THEN 'running' WHEN 'fetching' THEN 'queued' ELSE OLD.status END)
  <> (CASE NEW.status WHEN 'cancel_requested' THEN 'running' WHEN 'fetching' THEN 'queued' ELSE NEW.status END)
AND (OLD.status IN ('fetching','queued','running','cancel_requested') OR NEW.status IN ('fetching','queued','running','cancel_requested'))
BEGIN
    UPDATE queue_activity
    SET left_ms=CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER)
    WHERE job_id=NEW.id AND left_ms IS NULL;
    INSERT INTO queue_activity(job_id,stage,entered_ms)
    SELECT NEW.id, CASE WHEN NEW.status IN ('fetching','queued') THEN 'queued' ELSE 'running' END,
           CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER)
    WHERE NEW.status IN ('fetching','queued','running','cancel_requested');
END;
INSERT OR IGNORE INTO queue_activity(job_id,stage,entered_ms)
    SELECT id, CASE WHEN status IN ('fetching','queued') THEN 'queued' ELSE 'running' END,
           CAST(ROUND(unixepoch('subsec') * 1000) AS INTEGER)
    FROM jobs WHERE status IN ('fetching','queued','running','cancel_requested');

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

/// Databases written before the storage split carry an `objects` table, object
/// quota bookkeeping and per-job object columns. The objects themselves are not
/// migrated: the service refuses to start while live objects remain, so they
/// are exported first (see `scripts/export_objects.py`) or dropped on purpose.
const LEGACY_MIGRATION: &str = "
-- Fail while the old queue triggers still close the activity periods.
UPDATE jobs SET status='failed', error='storage_removed', finished=unixepoch()
    WHERE (permanent=1 OR source_object IS NOT NULL)
      AND status IN ('queued','running','cancel_requested');
DROP TRIGGER IF EXISTS object_usage_add;
DROP TRIGGER IF EXISTS object_usage_release;
DROP TRIGGER IF EXISTS record_queue_entry;
DROP TRIGGER IF EXISTS record_queue_change;
DROP TABLE IF EXISTS object_usage;
DROP INDEX IF EXISTS objects_owner;
DROP INDEX IF EXISTS objects_cleanup;
DROP INDEX IF EXISTS jobs_source_object;
DROP INDEX IF EXISTS jobs_source_cleanup;
-- A job that read a stored object never owned its source file.
UPDATE jobs SET source_removed=1 WHERE source_object IS NOT NULL;
ALTER TABLE jobs DROP COLUMN source_object;
ALTER TABLE jobs DROP COLUMN object_id;
ALTER TABLE jobs DROP COLUMN permanent;
ALTER TABLE jobs ADD COLUMN origin TEXT;
ALTER TABLE jobs ADD COLUMN cache_key TEXT;
DROP TABLE IF EXISTS objects;
";

#[derive(Clone)]
pub struct Db {
    inner: Arc<Mutex<Connection>>,
    waiting: Arc<Semaphore>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reject {
    CredentialLimit,
    Busy,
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
    pub temporary_bytes: u64,
    pub temporary_bytes_reserved: u64,
    pub fetching: usize,
    pub queued: usize,
    pub running: usize,
}

pub enum Outcome {
    Temporary(Blob, i64),
    Failed(&'static str),
}

pub enum Finalized {
    Published,
    Terminal,
    Stale,
}

/// How `submit` resolved a request.
#[derive(Debug, PartialEq, Eq)]
pub enum Submitted {
    /// A new job was queued; the caller's upload, if any, now belongs to it.
    New(String),
    /// An idempotent retry of an earlier request.
    Replayed(String),
    /// A live or still-cached job for the same input and options.
    Cached(String),
}

impl Submitted {
    pub fn id(&self) -> &str {
        match self {
            Self::New(id) | Self::Replayed(id) | Self::Cached(id) => id,
        }
    }
}

/// A job whose original still has to be fetched from S3.
pub struct Fetch {
    pub id: String,
    pub origin: Origin,
    pub options: Options,
    pub source_path: String,
}

#[derive(Serialize)]
pub struct PublicStats {
    pub stored_bytes: u64,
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
    Result,
    Source,
}

impl Db {
    pub fn open(path: PathBuf, drop_legacy_objects: bool) -> Result<Self> {
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(3))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        migrate(&mut conn, drop_legacy_objects)?;
        Ok(Self {
            inner: Arc::new(Mutex::new(conn)),
            waiting: Arc::new(Semaphore::new(12)),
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

    pub async fn queue_activity(&self, window_start: i64) -> Result<QueueActivity> {
        self.call(move |conn| read_queue_activity(conn, window_start))
            .await
    }

    pub async fn public_stats(&self) -> Result<PublicStats> {
        self.call(|conn| {
            let (cached_bytes, completed, timed, elapsed, queued, running): (i64,i64,i64,i64,i64,i64) =
                conn.query_row(
                    "SELECT
                        (SELECT COALESCE(SUM(result_bytes),0) FROM jobs WHERE result_path IS NOT NULL),
                        completed,timed,elapsed_us,
                        (SELECT COUNT(*) FROM jobs WHERE status IN ('fetching','queued')),
                        (SELECT COUNT(*) FROM jobs WHERE status IN ('running','cancel_requested'))
                    FROM conversion_totals WHERE id=1",
                    [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)),
                )?;
            Ok(PublicStats {
                stored_bytes: cached_bytes as u64,
                completed_conversions: completed as u64,
                average_conversion_ms: (timed > 0).then(|| elapsed as f64 / timed as f64 / 1000.0),
                queued: queued as u64,
                running: running as u64,
                sampled_at: crate::model::time(now()),
            })
        }).await
    }

    /// Queue `job`, unless an idempotent replay or a cached result answers it.
    ///
    /// `cache_key` identifies the input bytes plus the conversion options.
    /// Jobs that are still in flight or whose result has not expired yet are
    /// reused for the same credential instead of converting again.
    pub async fn submit(
        &self,
        config: Config,
        job: Job,
        cache_key: String,
        idem: Option<Idempotency>,
    ) -> Result<Submitted> {
        self.call(move |conn| {
            let tx = conn.transaction()?;
            if let Some(id) = replay(&tx, &job.owner, "jobs", idem.as_ref())? {
                return Ok(Submitted::Replayed(id));
            }
            if let Some(id) = cached(&tx, &job.owner, &cache_key)? {
                remember(&tx, &job.owner, "jobs", idem.as_ref(), &id)?;
                tx.commit()?;
                return Ok(Submitted::Cached(id));
            }
            let used = usage(&tx, &job.owner)?;
            ensure!(used.fetching + used.queued + used.running < config.per_credential_jobs, Reject::CredentialLimit);
            let (waiting, same_class): (i64, i64) = tx.query_row(
                "SELECT COUNT(*),COUNT(CASE WHEN status='queued' AND heavy=?1 THEN 1 END) FROM jobs WHERE status IN ('fetching','queued')",
                [job.heavy], |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let other_reserve = if job.heavy { config.ordinary_reserve } else { config.heavy_reserve };
            ensure!(waiting < config.queue as i64 && same_class < (config.queue - other_reserve) as i64, Reject::Busy);
            let reserve = job.options.compression.max_bytes.unwrap_or(config.max_output);
            let global: i64 = tx.query_row(
                &format!("SELECT COALESCE(SUM(CASE WHEN status IN {LIVE} THEN reserve ELSE COALESCE(result_bytes,0) END),0) FROM jobs"),
                [], |row| row.get(0),
            )?;
            ensure!(used.temporary_bytes.saturating_add(used.temporary_bytes_reserved).saturating_add(reserve) <= config.credential_temporary_bytes, Reject::CredentialLimit);
            ensure!((global as u64).saturating_add(reserve) <= config.temporary_bytes, Reject::Busy);
            let status = if job.source.is_some() { "queued" } else { "fetching" };
            let source_path = job.source.as_ref().map_or_else(|| upload_relative(&job.id), |blob| blob.relative.clone());
            tx.execute(
                "INSERT INTO jobs(id,owner,source,origin,source_path,options,status,heavy,queued,deadline,reserve,cache_key)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![job.id, job.owner, serde_json::to_string(&job.source)?,
                    job.origin.as_ref().map(serde_json::to_string).transpose()?, source_path,
                    serde_json::to_string(&job.options)?, status, job.heavy, job.queued, job.deadline,
                    reserve as i64, cache_key],
            )?;
            remember(&tx, &job.owner, "jobs", idem.as_ref(), &job.id)?;
            tx.commit()?;
            Ok(Submitted::New(job.id))
        }).await
    }

    /// Jobs waiting for their S3 original. Expired ones are failed first.
    pub async fn fetches(&self) -> Result<Vec<Fetch>> {
        self.call(|conn| {
            conn.execute("UPDATE jobs SET status='failed',error='queue_deadline_exceeded',finished=?1 WHERE status='fetching' AND deadline<=?1", [now()])?;
            let mut statement = conn.prepare("SELECT id,origin,source_path,options FROM jobs WHERE status='fetching' ORDER BY queued,id")?;
            Ok(statement
                .query_map([], |r| Ok(Fetch { id: r.get(0)?, origin: json(r, 1)?, source_path: r.get(2)?, options: json(r, 3)? }))?
                .collect::<rusqlite::Result<Vec<_>>>()?)
        }).await
    }

    /// Hand a fetched original to the conversion queue. False if the job was
    /// canceled or timed out meanwhile; the caller then owns the file.
    pub async fn fetched(&self, id: String, source: Blob, heavy: bool) -> Result<bool> {
        self.call(move |conn| Ok(conn.execute(
            "UPDATE jobs SET status='queued',source=?1,heavy=?2 WHERE id=?3 AND status='fetching' AND deadline>?4",
            params![serde_json::to_string(&source)?, heavy, id, now()],
        )? == 1)).await
    }

    pub async fn fetch_failed(&self, id: String, code: &'static str) -> Result<bool> {
        self.call(move |conn| Ok(conn.execute(
            "UPDATE jobs SET status='failed',error=?1,finished=?2 WHERE id=?3 AND status='fetching'",
            params![code, now(), id],
        )? == 1)).await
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
                "fetching" | "queued" => {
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

    pub async fn finish(
        &self,
        id: String,
        attempt: u32,
        result_ttl: i64,
        outcome: Outcome,
    ) -> Result<Finalized> {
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
                            params![stamp, stamp + result_ttl, serde_json::to_string(&blob)?, blob.relative, blob.bytes as i64, id],
                        )?;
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

    pub async fn cleanup(&self) -> Result<Vec<Removal>> {
        self.call(|conn| {
            let stamp = now();
            let tx = conn.transaction()?;
            tx.execute("UPDATE jobs SET status='expired' WHERE result_path IS NOT NULL AND expires<=?1 AND status='succeeded'", [stamp])?;
            tx.execute("DELETE FROM tokens WHERE expires<=?1", [stamp])?;
            tx.execute("DELETE FROM queue_activity WHERE left_ms < ?1", [(stamp - RECORD_TTL) * 1000])?;
            tx.execute("DELETE FROM idempotency WHERE expires<=?1", [stamp])?;
            tx.execute("DELETE FROM jobs WHERE finished<=?1 AND result_path IS NULL AND source_removed=1", [stamp - RECORD_TTL])?;
            let mut removed = Vec::new();
            {
                let mut statement = tx.prepare("SELECT id,result_path FROM jobs WHERE status='expired' AND result_path IS NOT NULL ORDER BY expires LIMIT 512")?;
                for row in statement.query_map([], |r| Ok(Removal { id: r.get(0)?, path: r.get(1)?, kind: RemovalKind::Result }))? {
                    removed.push(row?);
                }
            }
            {
                let sql = "SELECT id,source_path FROM jobs WHERE source_removed=0 AND finished IS NOT NULL ORDER BY finished LIMIT 512";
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
                "SELECT source_path FROM jobs WHERE status IN {LIVE}
                UNION SELECT result_path FROM jobs WHERE result_path IS NOT NULL"
            );
            let mut stmt = conn.prepare(&sql)?;
            Ok(stmt
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<HashSet<_>>>()?)
        })
        .await
    }
}

pub fn upload_relative(id: &str) -> String {
    format!("uploads/{id}.upload")
}

fn migrate(conn: &mut Connection, drop_legacy_objects: bool) -> Result<()> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    ensure!(
        version <= SCHEMA_VERSION,
        "Database schema {version} is newer than this build"
    );
    let legacy: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name='permanent')",
        [],
        |r| r.get(0),
    )?;
    if legacy {
        let has_objects: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='objects')",
            [],
            |r| r.get(0),
        )?;
        let live: i64 = if has_objects {
            tx.query_row(
                "SELECT COUNT(*) FROM objects WHERE deleted IS NULL AND removed=0",
                [],
                |r| r.get(0),
            )?
        } else {
            0
        };
        if live > 0 && !drop_legacy_objects {
            bail!(
                "The database still holds {live} stored image objects, which this version no longer serves. \
                 Export them with scripts/export_objects.py while the old version is stopped, then restart with \
                 IMAGE_DROP_LEGACY_OBJECTS=1. Files under objects/ are never deleted automatically."
            );
        }
        tx.execute_batch(LEGACY_MIGRATION)?;
    }
    tx.execute_batch(SCHEMA)?;
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    tx.commit()?;
    Ok(())
}

fn cached(tx: &Transaction<'_>, owner: &str, cache_key: &str) -> Result<Option<String>> {
    Ok(tx
        .prepare_cached(
            "SELECT id FROM jobs WHERE owner=?1 AND cache_key=?2
               AND (status IN ('fetching','queued','running') OR (status='succeeded' AND expires>?3))
             ORDER BY queued DESC, id LIMIT 1",
        )?
        .query_row(params![owner, cache_key, now()], |r| r.get(0))
        .optional()?)
}

fn usage(conn: &Connection, owner: &str) -> Result<Usage> {
    let sql = format!(
        "SELECT
        (SELECT COALESCE(SUM(result_bytes),0) FROM jobs WHERE owner=?1 AND result_path IS NOT NULL),
        COALESCE(SUM(reserve),0),
        COUNT(CASE WHEN status='fetching' THEN 1 END),
        COUNT(CASE WHEN status='queued' THEN 1 END),
        COUNT(CASE WHEN status IN ('running','cancel_requested') THEN 1 END)
        FROM jobs WHERE owner=?1 AND status IN {LIVE}"
    );
    Ok(conn.query_row(&sql, [owner], |r| {
        Ok(Usage {
            temporary_bytes: r.get::<_, i64>(0)? as u64,
            temporary_bytes_reserved: r.get::<_, i64>(1)? as u64,
            fetching: r.get::<_, i64>(2)? as usize,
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

fn job(conn: &Connection, id: &str) -> Result<Option<Job>> {
    Ok(conn
        .query_row(
            &format!("SELECT {JOB} FROM jobs WHERE id=?1"),
            [id],
            read_job,
        )
        .optional()?)
}

fn read_job(r: &Row<'_>) -> rusqlite::Result<Job> {
    Ok(Job {
        id: r.get(0)?,
        owner: r.get(1)?,
        source: json(r, 2)?,
        origin: r
            .get::<_, Option<String>>(3)?
            .map(|value| decode(3, &value))
            .transpose()?,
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
        error: r.get(13)?,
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
             INSERT INTO jobs(id,owner,source,source_path,options,status,heavy,queued,deadline,reserve)
               VALUES('job','owner','{}','input','{}','fetching',0,0,0,0);
             UPDATE jobs SET status='queued' WHERE id='job';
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

#[cfg(test)]
mod cache_tests {
    use super::*;
    use crate::model::{Compression, Format, Image};

    fn config() -> Config {
        // SAFETY: tests in this module do not read other environment variables.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/test-data");
        unsafe { std::env::set_var("IMAGE_DATA", &dir) };
        Config::load().expect("Default configuration")
    }

    fn options() -> Options {
        Options {
            format: Format::Webp,
            compression: Compression::default(),
            source: None,
        }
    }

    fn s3_job(owner: &str) -> Job {
        Job {
            id: crate::model::id(),
            owner: owner.into(),
            source: None,
            origin: Some(Origin {
                bucket: "originals".into(),
                key: "a/b.png".into(),
                etag: "\"etag\"".into(),
                bytes: 10,
            }),
            options: options(),
            status: "queued".into(),
            heavy: false,
            queued: now(),
            deadline: now() + 60,
            attempt: 0,
            finished: None,
            expires: None,
            result: None,
            error: None,
        }
    }

    fn blob(relative: &str) -> Blob {
        Blob {
            relative: relative.into(),
            bytes: 10,
            digest: "digest".into(),
            image: Image {
                format: Format::Png,
                width: 4,
                height: 4,
                bands: 3,
                bytes_per_sample: 1,
            },
        }
    }

    async fn database() -> Result<Db> {
        let db = Db::open(":memory:".into(), false)?;
        db.call(|conn| {
            conn.execute(
                "INSERT INTO credentials VALUES('owner','owner','hash'),('other','other','hash')",
                [],
            )?;
            Ok(())
        })
        .await?;
        Ok(db)
    }

    #[tokio::test]
    async fn reuses_live_and_unexpired_results_until_they_expire() -> Result<()> {
        let db = database().await?;
        let config = config();
        let first = s3_job("owner");
        let id = first.id.clone();
        assert_eq!(
            db.submit(config.clone(), first, "k".into(), None).await?,
            Submitted::New(id.clone())
        );
        assert_eq!(db.job(id.clone()).await?.unwrap().status, "fetching");
        // In flight: the same input and options attach to the running job.
        assert_eq!(
            db.submit(config.clone(), s3_job("owner"), "k".into(), None)
                .await?,
            Submitted::Cached(id.clone())
        );
        // The cache is per credential.
        assert!(matches!(
            db.submit(config.clone(), s3_job("other"), "k".into(), None)
                .await?,
            Submitted::New(_)
        ));

        let pending = db.fetches().await?;
        assert_eq!(pending.iter().filter(|item| item.id == id).count(), 1);
        assert_eq!(pending[0].source_path, upload_relative(&pending[0].id));
        assert!(
            db.fetched(id.clone(), blob(&upload_relative(&id)), false)
                .await?
        );
        assert!(
            !db.fetched(id.clone(), blob(&upload_relative(&id)), false)
                .await?
        );
        assert!(db.claim(id.clone()).await?);
        let result = blob("results/out.webp");
        assert!(matches!(
            db.finish(id.clone(), 1, 600, Outcome::Temporary(result, 1))
                .await?,
            Finalized::Published
        ));
        let done = db.job(id.clone()).await?.unwrap();
        assert_eq!(done.status, "succeeded");
        assert_eq!(done.expires, done.finished.map(|at| at + 600));
        assert_eq!(
            db.submit(config.clone(), s3_job("owner"), "k".into(), None)
                .await?,
            Submitted::Cached(id.clone())
        );

        let moved = id.clone();
        db.call(move |conn| {
            Ok(conn.execute(
                "UPDATE jobs SET expires=?1 WHERE id=?2",
                params![now() - 1, moved],
            )?)
        })
        .await?;
        assert!(
            matches!(db.submit(config.clone(), s3_job("owner"), "k".into(), None).await?, Submitted::New(other) if other != id)
        );
        let removals = db.cleanup().await?;
        assert!(
            removals
                .iter()
                .any(|item| item.id == id && item.path == "results/out.webp")
        );
        assert_eq!(db.job(id).await?.unwrap().status, "expired");
        Ok(())
    }

    #[tokio::test]
    async fn fetching_jobs_cancel_and_fail_without_reaching_the_queue() -> Result<()> {
        let db = database().await?;
        let config = config();
        let job = s3_job("owner");
        let id = job.id.clone();
        db.submit(config.clone(), job, "a".into(), None).await?;
        assert!(!db.cancel("owner".into(), id.clone()).await?);
        assert_eq!(db.job(id.clone()).await?.unwrap().status, "canceled");
        assert!(!db.fetched(id.clone(), blob("uploads/x"), false).await?);
        // A canceled job is never a cache hit.
        assert!(
            matches!(db.submit(config.clone(), s3_job("owner"), "a".into(), None).await?, Submitted::New(other) if other != id)
        );

        let job = s3_job("owner");
        let failed = job.id.clone();
        db.submit(config, job, "b".into(), None).await?;
        assert!(db.fetch_failed(failed.clone(), "source_changed").await?);
        let job = db.job(failed).await?.unwrap();
        assert_eq!(
            (job.status.as_str(), job.error.as_deref()),
            ("failed", Some("source_changed"))
        );
        assert!(db.jobs().await?.is_empty());
        Ok(())
    }
}

#[cfg(test)]
mod legacy_tests {
    use super::*;

    const LEGACY: &str = "
    CREATE TABLE credentials (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, password TEXT NOT NULL);
    CREATE TABLE objects (
        id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES credentials(id), blob TEXT NOT NULL,
        path TEXT NOT NULL UNIQUE, bytes INTEGER NOT NULL, visibility INTEGER NOT NULL, display_name TEXT,
        created INTEGER NOT NULL, deleted INTEGER, removed INTEGER NOT NULL DEFAULT 0, quota_account_id TEXT
    );
    CREATE INDEX objects_owner ON objects(owner, deleted, created DESC, id DESC);
    CREATE TABLE object_usage (owner TEXT NOT NULL, account_id TEXT NOT NULL, bytes INTEGER NOT NULL,
        objects INTEGER NOT NULL, active INTEGER NOT NULL, PRIMARY KEY(owner, account_id)) WITHOUT ROWID;
    CREATE TABLE jobs (
        id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES credentials(id), source_object TEXT,
        source TEXT NOT NULL, source_path TEXT NOT NULL, options TEXT NOT NULL,
        status TEXT NOT NULL, heavy INTEGER NOT NULL, queued INTEGER NOT NULL, deadline INTEGER NOT NULL,
        attempt INTEGER NOT NULL DEFAULT 0, finished INTEGER, expires INTEGER, result TEXT,
        result_path TEXT, result_bytes INTEGER, object_id TEXT, error TEXT,
        reserve INTEGER NOT NULL, permanent INTEGER NOT NULL, source_removed INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX jobs_source_object ON jobs(source_object, status);
    CREATE INDEX jobs_source_cleanup ON jobs(finished) WHERE source_object IS NULL AND source_removed=0 AND finished IS NOT NULL;
    INSERT INTO credentials VALUES('owner','owner','hash');
    INSERT INTO jobs(id,owner,source_object,source,source_path,options,status,heavy,queued,deadline,finished,reserve,permanent) VALUES
        ('upload','owner',NULL,'{\"relative\":\"uploads/u.upload\",\"bytes\":1,\"digest\":\"d\",\"image\":{\"format\":\"png\",\"width\":1,\"height\":1,\"bands\":3,\"bytes_per_sample\":1}}',
         'uploads/u.upload','{\"format\":\"webp\"}','queued',0,0,9999999999,NULL,0,0),
        ('stored','owner',NULL,'{\"relative\":\"uploads/s.upload\",\"bytes\":1,\"digest\":\"d\",\"image\":{\"format\":\"png\",\"width\":1,\"height\":1,\"bands\":3,\"bytes_per_sample\":1}}','uploads/s.upload','{\"format\":\"webp\"}','queued',0,0,9999999999,NULL,0,1),
        ('from-object','owner','obj','{\"relative\":\"objects/ob/obj.png\",\"bytes\":1,\"digest\":\"d\",\"image\":{\"format\":\"png\",\"width\":1,\"height\":1,\"bands\":3,\"bytes_per_sample\":1}}','objects/ob/obj.png','{\"format\":\"webp\"}','succeeded',0,0,0,1,0,0);
    ";

    fn legacy(name: &str, objects: &str) -> Result<PathBuf> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("legacy-{name}-{}.sqlite", crate::model::id()));
        let conn = Connection::open(&path)?;
        conn.execute_batch(LEGACY)?;
        conn.execute_batch(objects)?;
        Ok(path)
    }

    #[tokio::test]
    async fn refuses_to_drop_live_objects_unless_asked() -> Result<()> {
        let path = legacy(
            "live",
            "INSERT INTO objects(id,owner,blob,path,bytes,visibility,created) VALUES('obj','owner','{}','objects/ob/obj.png',1,1,0);",
        )?;
        let refused = Db::open(path.clone(), false)
            .err()
            .expect("Live objects block the upgrade");
        assert!(refused.to_string().contains("export_objects.py"));
        let db = Db::open(path.clone(), true)?;
        let tables: i64 = db
            .call(|conn| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name IN ('objects','object_usage')",
                    [],
                    |r| r.get(0),
                )?)
            })
            .await?;
        assert_eq!(tables, 0);
        std::fs::remove_file(path)?;
        Ok(())
    }

    #[tokio::test]
    async fn keeps_upload_jobs_and_retires_object_jobs() -> Result<()> {
        let path = legacy(
            "migrate",
            "INSERT INTO objects(id,owner,blob,path,bytes,visibility,created,deleted) VALUES('obj','owner','{}','objects/ob/obj.png',1,1,0,5);",
        )?;
        let db = Db::open(path.clone(), false)?;
        let upload = db.job("upload".into()).await?.unwrap();
        assert_eq!(upload.status, "queued");
        assert_eq!(upload.input().relative, "uploads/u.upload");
        let stored = db.job("stored".into()).await?.unwrap();
        assert_eq!(
            (stored.status.as_str(), stored.error.as_deref()),
            ("failed", Some("storage_removed"))
        );
        // The object file belonged to the object, so source cleanup must leave it alone.
        let removals = db.cleanup().await?;
        assert!(
            removals
                .iter()
                .all(|item| !item.path.starts_with("objects/"))
        );
        drop(db);
        // Opening again is a no-op.
        Db::open(path.clone(), false)?;
        std::fs::remove_file(path)?;
        Ok(())
    }
}
