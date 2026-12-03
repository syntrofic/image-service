//! Pulls S3 originals for jobs in the `fetching` state into `uploads/`.

use crate::{
    api::App,
    db::Fetch,
    engine::{Failure, Staged},
    model::{Blob, MAX_INPUT},
    s3,
};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    task::JoinSet,
    time::{MissedTickBehavior, interval, sleep, timeout},
};

pub async fn run(state: Arc<App>) {
    let mut tasks = JoinSet::new();
    let mut active = HashSet::<String>::new();
    let mut tick = interval(Duration::from_millis(500));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = state.shutdown.cancelled() => break,
            _ = state.fetch_wake.notified() => {},
            _ = tick.tick() => {},
            Some(joined) = tasks.join_next(), if !tasks.is_empty() => {
                match joined {
                    Ok(id) => { active.remove(&id); }
                    Err(problem) => tracing::error!(error = %problem, "Fetch task join failed"),
                }
            }
        }
        let pending = match state.db.fetches().await {
            Ok(pending) => pending,
            Err(problem) => {
                tracing::error!(error = %problem, "Could not list pending fetches");
                continue;
            }
        };
        for item in pending {
            if active.len() >= state.config.fetch_workers {
                break;
            }
            if !active.insert(item.id.clone()) {
                continue;
            }
            let app = Arc::clone(&state);
            tasks.spawn(async move {
                let id = item.id.clone();
                fetch(&app, item).await;
                id
            });
        }
    }
    tasks.shutdown().await;
}

async fn fetch(state: &App, item: Fetch) {
    let budget = Duration::from_secs(state.config.fetch_seconds);
    let mut outcome = Err(Failure("source_unavailable"));
    for attempt in 0..3 {
        if attempt > 0 {
            sleep(Duration::from_millis(500 * attempt)).await;
        }
        outcome = match timeout(budget, download(state, &item)).await {
            Ok(result) => result,
            Err(_) => Err(Failure("source_timeout")),
        };
        // Only transport trouble is worth another round trip.
        if !matches!(
            outcome,
            Err(Failure("source_unavailable" | "source_timeout"))
        ) {
            break;
        }
    }
    let path = state.config.data.join(&item.source_path);
    match outcome {
        Ok(blob) => {
            let heavy = item.options.heavy(&blob.image);
            match state.db.fetched(item.id.clone(), blob, heavy).await {
                Ok(true) => {
                    tracing::info!(job_id = %item.id, "Source fetched");
                    state.wake.notify_one();
                    return;
                }
                Ok(false) => {}
                Err(problem) => {
                    tracing::error!(job_id = %item.id, error = %problem, "Could not queue fetched job")
                }
            }
            let _ = tokio::fs::remove_file(&path).await;
        }
        Err(Failure(code)) => {
            tracing::warn!(job_id = %item.id, code, "Source fetch failed");
            let _ = tokio::fs::remove_file(&path).await;
            if let Err(problem) = state.db.fetch_failed(item.id.clone(), code).await {
                tracing::error!(job_id = %item.id, error = %problem, "Could not record fetch failure");
            }
        }
    }
    let _ = state.completed.send(item.id);
}

async fn download(state: &App, item: &Fetch) -> Result<Blob, Failure> {
    let client = state.s3.as_ref().ok_or(Failure("source_unavailable"))?;
    let origin = &item.origin;
    if origin.bytes > MAX_INPUT {
        return Err(Failure("input_too_large"));
    }
    let response = client
        .get(&origin.bucket, &origin.key, &origin.etag)
        .await
        .map_err(|problem| Failure(problem.code()))?;
    let path = state.config.data.join(&item.source_path);
    let mut file = tokio::fs::File::create(&path)
        .await
        .map_err(|_| Failure("storage_unavailable"))?;
    let mut stage = Staged::new(path.clone());
    let mut stream = response.bytes_stream();
    let mut bytes = 0;
    let mut hash = Sha256::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| Failure(s3::Error::Unavailable.code()))?;
        bytes += chunk.len() as u64;
        if bytes > MAX_INPUT {
            return Err(Failure("input_too_large"));
        }
        hash.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|_| Failure("storage_unavailable"))?;
    }
    file.flush()
        .await
        .map_err(|_| Failure("storage_unavailable"))?;
    file.sync_all()
        .await
        .map_err(|_| Failure("storage_unavailable"))?;
    drop(file);
    let image = {
        let _probe = state
            .probe_permit()
            .await
            .map_err(|_| Failure("input_probe_failed"))?;
        state.engine.probe(&item.source_path, true).await?
    };
    stage.committed();
    Ok(Blob {
        relative: item.source_path.clone(),
        bytes,
        digest: format!("{:x}", hash.finalize()),
        image,
    })
}
