use crate::{
    api::App,
    db::{Finalized, Outcome},
    engine::{Failure, Staged, persist},
    model::{Config, Destination, Job, Object, id, now, object_relative},
};
use futures_util::FutureExt;
use std::{
    collections::{HashMap, HashSet},
    panic::AssertUnwindSafe,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    task::JoinSet,
    time::{MissedTickBehavior, interval, timeout},
};

struct Running {
    owner: String,
    heavy: bool,
    memory: u64,
}

#[derive(Default)]
struct Fair {
    ordinary: Lane,
    heavy: Lane,
}

#[derive(Default)]
struct Lane {
    score: HashMap<String, u64>,
    floor: u64,
}

impl Lane {
    fn choose<'a>(
        &mut self,
        queued: impl Iterator<Item = &'a Job>,
        allowance: u64,
    ) -> Option<&'a Job> {
        let mut seen = HashSet::new();
        let first: Vec<_> = queued
            .filter(|job| job.source.image.estimated_memory() <= allowance)
            .filter(|job| seen.insert(job.owner.as_str()))
            .collect();
        self.score.retain(|owner, _| seen.contains(owner.as_str()));
        for job in &first {
            self.score.entry(job.owner.clone()).or_insert(self.floor);
        }
        let best = first
            .iter()
            .min_by_key(|job| (self.score[&job.owner], job.queued, &job.id))
            .copied();
        if let Some(job) = best {
            let cost = 1 + job.source.image.pixels() / 8_000_000 + u64::from(job.heavy) * 2;
            *self
                .score
                .get_mut(&job.owner)
                .expect("Score set for every candidate") += cost;
        }
        if let Some(floor) = self.score.values().copied().min() {
            self.floor = floor;
        }
        best
    }
}

impl Fair {
    fn choose<'a>(
        &mut self,
        config: &Config,
        running: &HashMap<String, Running>,
        queued: &'a [Job],
    ) -> Option<&'a Job> {
        if running.len() >= config.workers {
            return None;
        }
        let mut by_owner = HashMap::<&str, usize>::new();
        let mut in_use: u64 = 0;
        let mut heavy = 0;
        let mut heavy_memory: u64 = 0;
        for task in running.values() {
            *by_owner.entry(&task.owner).or_default() += 1;
            in_use = in_use.saturating_add(task.memory);
            if task.heavy {
                heavy += 1;
                heavy_memory = heavy_memory.saturating_add(task.memory);
            }
        }
        let allowance = config.working_memory.saturating_sub(in_use);
        let jobs = || {
            queued.iter().filter(|job| {
                by_owner.get(job.owner.as_str()).copied().unwrap_or(0)
                    < config.per_credential_running
            })
        };
        let slots = |job: &&Job| !job.heavy || heavy < config.heavy_workers;
        let aging = jobs()
            .filter(slots)
            .filter(|job| now().saturating_sub(job.queued) >= 8)
            .min_by_key(|job| (job.queued, &job.id));
        if let Some(job) = aging {
            // Drain capacity for old jobs that would otherwise keep losing to small work.
            return (job.source.image.estimated_memory() <= allowance).then_some(job);
        }
        if heavy < config.heavy_workers {
            let reserve = if config.workers > 1 {
                config.working_memory / 5
            } else {
                0
            };
            let heavy_allowance = allowance.min(
                config
                    .working_memory
                    .saturating_sub(reserve)
                    .saturating_sub(heavy_memory),
            );
            if let Some(job) = self
                .heavy
                .choose(jobs().filter(|job| job.heavy), heavy_allowance)
            {
                return Some(job);
            }
        }
        if let Some(job) = self
            .ordinary
            .choose(jobs().filter(|job| !job.heavy), allowance)
        {
            return Some(job);
        }
        if heavy < config.heavy_workers && running.is_empty() {
            return self.heavy.choose(jobs().filter(|job| job.heavy), allowance);
        }
        None
    }
}

pub async fn run(state: Arc<App>) {
    let mut tasks = JoinSet::new();
    let mut running = HashMap::<String, Running>::new();
    let mut fair = Fair::default();
    let mut tick = interval(Duration::from_millis(500));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => break,
            _ = state.wake.notified() => {},
            _ = tick.tick() => {},
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                match joined {
                    Ok(id) => { running.remove(&id); }
                    Err(problem) => tracing::error!(error = %problem, "Worker join failed"),
                }
            }
        }
        let mut queued = match state.db.jobs().await {
            Ok(queued) => queued,
            Err(problem) => {
                tracing::error!(error = %problem, "Could not fetch queued jobs");
                continue;
            }
        };
        while !state.shutdown.is_cancelled() {
            let Some(job) = fair.choose(&state.config, &running, &queued) else {
                break;
            };
            let position = queued
                .iter()
                .position(|candidate| candidate.id == job.id)
                .expect("Chosen job was queued");
            let mut job = queued.remove(position);
            match state.db.claim(job.id.clone()).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(problem) => {
                    tracing::error!(error = %problem, "Could not claim job");
                    break;
                }
            };
            job.attempt += 1;
            running.insert(
                job.id.clone(),
                Running {
                    owner: job.owner.clone(),
                    heavy: job.heavy,
                    memory: job.source.image.estimated_memory(),
                },
            );
            let app = Arc::clone(&state);
            tasks.spawn(async move {
                if AssertUnwindSafe(execute(&app, &job))
                    .catch_unwind()
                    .await
                    .is_err()
                {
                    tracing::error!(job_id = %job.id, "Worker panicked");
                    app.cancellations
                        .lock()
                        .expect("Cancellation lock")
                        .remove(&job.id);
                    let _ = app
                        .db
                        .finish(
                            job.id.clone(),
                            job.attempt,
                            Outcome::Failed("worker_interrupted"),
                        )
                        .await;
                }
                job.id
            });
        }
    }
    while tasks.join_next().await.is_some() {}
}

async fn execute(state: &App, job: &Job) {
    let token = state.shutdown.child_token();
    state
        .cancellations
        .lock()
        .expect("Cancellation lock")
        .insert(job.id.clone(), token.clone());
    match state.db.job(job.id.clone()).await {
        Ok(Some(value)) if value.status == "cancel_requested" => token.cancel(),
        Err(problem) => {
            tracing::error!(job_id = %job.id, error = %problem, "Could not check cancellation")
        }
        _ => {}
    }
    let relative = format!("scratch/{}.{}", id(), job.options.format.extension());
    let _stage = Staged::new(state.config.data.join(&relative));
    let start = std::time::Instant::now();
    let result = tokio::select! {
        biased;
        _ = token.cancelled() => Err(Failure("canceled")),
        out = timeout(Duration::from_secs(state.config.run_seconds), state.engine.convert(job, &relative)) => {
            out.unwrap_or(Err(Failure("processing_timeout")))
        },
    };
    state
        .cancellations
        .lock()
        .expect("Cancellation lock")
        .remove(&job.id);
    if state.shutdown.is_cancelled() {
        return;
    }

    if matches!(result, Err(Failure("worker_interrupted"))) {
        match state.db.retry(job.id.clone(), job.attempt).await {
            Ok(true) => {
                tracing::warn!(job_id = %job.id, "Retry interrupted codec");
                return;
            }
            Ok(false) => {}
            Err(problem) => {
                tracing::error!(job_id = %job.id, error = %problem, "Could not requeue interrupted job")
            }
        }
    }
    let mut published = None;
    let outcome = match result {
        Ok(mut blob) => {
            let elapsed_us = start.elapsed().as_micros().min(i64::MAX as u128) as i64;
            let result_id = id();
            let next = match job.options.destination {
                Destination::Temporary => {
                    format!("results/{result_id}.{}", blob.image.format.extension())
                }
                Destination::Object { .. } => object_relative(&result_id, blob.image.format),
            };
            match persist(&state.config.data, &relative, &next).await {
                Ok(()) => {
                    blob.relative = next.clone();
                    published = Some(next);
                    match job.options.destination {
                        Destination::Temporary => Outcome::Temporary(blob, elapsed_us),
                        Destination::Object {
                            visibility,
                            ref quota_account_id,
                        } => Outcome::Permanent(
                            Object {
                                id: result_id,
                                owner: job.owner.clone(),
                                blob,
                                visibility,
                                display_name: None,
                                created: now(),
                                deleted: None,
                                quota_account_id: quota_account_id.clone(),
                            },
                            elapsed_us,
                        ),
                    }
                }
                Err(problem) => {
                    tracing::error!(job_id = %job.id, error = %problem, "Could not persist result");
                    Outcome::Failed("storage_unavailable")
                }
            }
        }
        Err(failure) => Outcome::Failed(failure.0),
    };
    let outcome = state.db.finish(job.id.clone(), job.attempt, outcome).await;
    match outcome {
        Ok(Finalized::Published) => {
            tracing::info!(job_id = %job.id, seconds = start.elapsed().as_secs_f64(), "Image processed")
        }
        Ok(Finalized::Terminal) => {
            if let Some(relative) = published {
                let _ = tokio::fs::remove_file(state.config.data.join(relative)).await;
            }
        }
        Ok(Finalized::Stale) => {}
        Err(problem) => {
            tracing::error!(job_id = %job.id, error = %problem, "Could not finalize job");
            let _ = state
                .db
                .finish(
                    job.id.clone(),
                    job.attempt,
                    Outcome::Failed("storage_unavailable"),
                )
                .await;
        }
    }
    let _ = state.completed.send(job.id.clone());
}

pub async fn cleanup(state: Arc<App>) {
    let mut check = interval(Duration::from_secs(15));
    check.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut orphan_scan = interval(Duration::from_secs(30 * 60));
    orphan_scan.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => return,
            _ = check.tick() => {
                if let Err(problem) = reclaim(&state).await {
                    tracing::error!(error = %problem, "Could not reclaim expired files");
                }
            },
            _ = orphan_scan.tick() => {
                if let Err(problem) = sweep(&state).await {
                    tracing::error!(error = %problem, "Could not scan for orphaned files");
                }
            },
        }
    }
}

async fn reclaim(state: &App) -> anyhow::Result<()> {
    let mut reclaimed = Vec::new();
    for item in state.db.cleanup().await? {
        match tokio::fs::remove_file(state.config.data.join(&item.path)).await {
            Ok(_) => reclaimed.push(item),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => reclaimed.push(item),
            Err(error) => tracing::warn!(error = %error, "File cleanup will be retried"),
        }
    }
    state.db.removed(reclaimed).await
}

async fn sweep(state: &App) -> anyhow::Result<()> {
    let protected = state.db.paths().await?;
    let data = state.config.data.clone();
    let cutoff = SystemTime::now() - Duration::from_secs(60 * 60);
    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        for directory in ["uploads", "objects", "results", "scratch"] {
            sweep_dir(&data, &data.join(directory), &protected, cutoff, 2)?;
        }
        Ok(())
    })
    .await?
}

fn sweep_dir(
    root: &Path,
    dir: &Path,
    protected: &HashSet<String>,
    cutoff: SystemTime,
    depth: u8,
) -> anyhow::Result<()> {
    for result in std::fs::read_dir(dir)? {
        let entry = result?;
        let path = entry.path();
        let kind = entry.file_type()?;
        if kind.is_dir() && depth > 0 {
            sweep_dir(root, &path, protected, cutoff, depth - 1)?;
            continue;
        }
        if !kind.is_file() {
            continue;
        }
        let relative = path.strip_prefix(root)?.to_string_lossy();
        if !protected.contains(relative.as_ref())
            && entry.metadata()?.modified()? < cutoff
            && let Err(problem) = std::fs::remove_file(&path)
            && problem.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(error = %problem, "Orphan cleanup will be retried");
        }
    }
    Ok(())
}
