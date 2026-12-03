mod api;
mod db;
mod engine;
mod fetch;
mod model;
mod s3;
mod worker;

use anyhow::{Context, Result, ensure};
use axum::serve::ListenerExt;
use std::{future::IntoFuture, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_target(false).init();
    let config = model::Config::load()?;
    fs2::available_space(&config.data).context("Read free space on the data volume")?;
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(config.data.join("service.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock)
        .context("Another service is using this data directory")?;

    let engine = engine::Engine::start(&config).await?;
    ensure!(
        engine.can_write(model::Format::Webp),
        "libvips must support WebP output"
    );
    let db = db::Db::open(
        config.data.join("metadata.sqlite"),
        std::env::var("IMAGE_DROP_LEGACY_OBJECTS").is_ok_and(|value| value == "1"),
    )?;
    db.recover().await?;
    let shutdown = CancellationToken::new();
    let state = Arc::new(api::App::new(config, db, engine, shutdown.clone())?);
    let device = tokio::net::TcpListener::bind(state.config.listen).await?;
    let scheduler = tokio::spawn(worker::run(Arc::clone(&state)));
    let cleanup = tokio::spawn(worker::cleanup(Arc::clone(&state)));
    let fetcher = tokio::spawn(fetch::run(Arc::clone(&state)));
    tracing::info!(address = %device.local_addr()?, "Image service ready");
    let signal = shutdown.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal as unix_signal};
            let mut terminate = unix_signal(SignalKind::terminate()).expect("Register SIGTERM");
            tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        signal.cancel();
    });
    let listener = device.tap_io(|stream| {
        if let Err(error) = stream.set_nodelay(true) {
            tracing::warn!(%error, "Could not set TCP_NODELAY");
        }
    });
    let server = axum::serve(listener, api::router(Arc::clone(&state)))
        .with_graceful_shutdown(shutdown.clone().cancelled_owned())
        .into_future();
    tokio::pin!(server);
    let result = tokio::select! {
        result = &mut server => result,
        _ = shutdown.cancelled() => {
            tokio::time::timeout(Duration::from_secs(15), &mut server).await.unwrap_or(Ok(()))
        }
    };
    shutdown.cancel();
    let _ = tokio::join!(scheduler, cleanup, fetcher);
    result?;
    Ok(())
}
