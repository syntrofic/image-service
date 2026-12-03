use crate::{
    db::{Db, Idempotency, PublicStats, QueueActivity, Reject, Submitted, upload_relative},
    engine::{Engine, Failure, Staged},
    model::{
        Blob, Config, Format, Job, MAX_INPUT, MIN_PREVIEW_BYTES, MIN_TARGET, Options, Origin,
        SourceRef, TOKEN_TTL, id, now, time, valid_bucket, valid_id, valid_key,
    },
    s3,
};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{DefaultBodyLimit, FromRequest, Multipart, Path, Request, State, multipart::Field},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{
    io::AsyncWriteExt,
    sync::{AcquireError, Notify, OwnedSemaphorePermit, Semaphore, SemaphorePermit, mpsc},
    time::timeout,
};
use tokio_util::{io::ReaderStream, sync::CancellationToken};
use uuid::Uuid;

const MAX_OPTIONS: usize = 16 * 1024;
const JSON_CACHE: &str = "private, no-store";

pub struct App {
    pub config: Config,
    pub db: Db,
    pub engine: Engine,
    pub wake: Notify,
    pub fetch_wake: Notify,
    pub s3: Option<s3::Client>,
    pub completed: tokio::sync::broadcast::Sender<String>,
    waiting: Semaphore,
    pub shutdown: CancellationToken,
    pub cancellations: Mutex<HashMap<String, CancellationToken>>,
    uploads: Limits,
    downloads: Limits,
    probes: Semaphore,
    credentials: Arc<Semaphore>,
    auth_rate: Mutex<(Instant, u32)>,
    dummy_password: String,
    stats: tokio::sync::Mutex<Option<(Instant, Arc<PublicStats>)>>,
    queue_activity: tokio::sync::Mutex<Option<QueueActivity>>,
}

impl App {
    pub fn new(
        config: Config,
        db: Db,
        engine: Engine,
        shutdown: CancellationToken,
    ) -> anyhow::Result<Self> {
        let s3 = config.s3.clone().map(s3::Client::new).transpose()?;
        Ok(Self {
            s3,
            fetch_wake: Notify::new(),
            uploads: Limits::new(config.upload_slots, config.per_credential_uploads),
            downloads: Limits::new(config.download_slots, config.per_credential_downloads),
            probes: Semaphore::new(config.probe_workers),
            credentials: Arc::new(Semaphore::new(2)),
            auth_rate: Mutex::new((Instant::now(), 0)),
            dummy_password: hash_password(&id())?,
            stats: tokio::sync::Mutex::new(None),
            queue_activity: tokio::sync::Mutex::new(None),
            config,
            db,
            engine,
            wake: Notify::new(),
            completed: tokio::sync::broadcast::channel(256).0,
            waiting: Semaphore::new(192),
            shutdown,
            cancellations: Mutex::new(HashMap::new()),
        })
    }

    pub async fn enough_disk(&self) -> Result<()> {
        let path = self.config.data.clone();
        let free = tokio::task::spawn_blocking(move || fs2::available_space(path))
            .await
            .map_err(internal)?
            .map_err(internal)?;
        let concurrent = self
            .config
            .max_output
            .saturating_mul(self.config.workers as u64)
            .saturating_add(
                MAX_INPUT
                    .saturating_mul((self.config.upload_slots + self.config.fetch_workers) as u64),
            );
        if free <= self.config.disk_headroom.saturating_add(concurrent) {
            return Err(error(503, "storage_unavailable"));
        }
        Ok(())
    }

    fn auth_budget(&self) -> Result<OwnedSemaphorePermit> {
        let mut rate = self.auth_rate.lock().expect("Credential limiter lock");
        if rate.0.elapsed() >= Duration::from_secs(60) {
            *rate = (Instant::now(), 0);
        }
        if rate.1 >= 120 {
            return Err(error(429, "authentication_limit"));
        }
        let permit = Arc::clone(&self.credentials)
            .try_acquire_owned()
            .map_err(|_| error(429, "authentication_limit"))?;
        rate.1 += 1;
        Ok(permit)
    }

    pub async fn probe_permit(&self) -> std::result::Result<SemaphorePermit<'_>, AcquireError> {
        self.probes.acquire().await
    }
}

struct Limits {
    global: Arc<Semaphore>,
    owners: Arc<Mutex<HashMap<String, usize>>>,
    per_owner: usize,
}

impl Limits {
    fn new(global: usize, per_owner: usize) -> Self {
        Self {
            global: Arc::new(Semaphore::new(global)),
            owners: Arc::new(Mutex::new(HashMap::new())),
            per_owner,
        }
    }

    fn take(&self, owner: &str) -> Result<LimitGuard> {
        let mut owners = self.owners.lock().expect("Resource limiter lock");
        if owners.get(owner).copied().unwrap_or_default() >= self.per_owner {
            return Err(error(429, "credential_limit"));
        }
        let slot = Arc::clone(&self.global)
            .try_acquire_owned()
            .map_err(|_| error(503, "service_busy"))?;
        *owners.entry(owner.to_owned()).or_default() += 1;
        Ok(LimitGuard {
            _slot: slot,
            owner: owner.to_owned(),
            owners: Arc::clone(&self.owners),
        })
    }
}

struct LimitGuard {
    _slot: OwnedSemaphorePermit,
    owner: String,
    owners: Arc<Mutex<HashMap<String, usize>>>,
}

impl Drop for LimitGuard {
    fn drop(&mut self) {
        let mut owners = self.owners.lock().expect("Resource limiter lock");
        if let Some(count) = owners.get_mut(&self.owner) {
            *count -= 1;
            if *count == 0 {
                owners.remove(&self.owner);
            }
        }
    }
}

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    request_id: String,
}
type Result<T> = std::result::Result<T, ApiError>;

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let request_id = self.request_id;
        let title = self.status.canonical_reason().unwrap_or("Request failed");
        let mut response = (
            self.status,
            Json(json!({
                "type": "about:blank",
                "title": title,
                "status": self.status.as_u16(),
                "code": self.code,
                "request_id": request_id,
            })),
        )
            .into_response();
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            "application/problem+json".parse().unwrap(),
        );
        headers.insert(header::CACHE_CONTROL, JSON_CACHE.parse().unwrap());
        headers.insert("x-request-id", request_id.parse().unwrap());
        if matches!(self.status.as_u16(), 429 | 503) {
            headers.insert(header::RETRY_AFTER, "2".parse().unwrap());
        }
        if self.status == StatusCode::UNAUTHORIZED {
            headers.insert(header::WWW_AUTHENTICATE, "Bearer".parse().unwrap());
        }
        response
    }
}

fn error(status: u16, code: &'static str) -> ApiError {
    ApiError {
        status: StatusCode::from_u16(status).unwrap(),
        code,
        request_id: id(),
    }
}

fn internal(value: impl std::fmt::Display) -> ApiError {
    let failure = error(500, "internal_error");
    tracing::error!(request_id = %failure.request_id, error = %value, "Request failed internally");
    failure
}

fn database(value: anyhow::Error) -> ApiError {
    match value.downcast_ref::<Reject>() {
        Some(Reject::CredentialLimit) => error(429, "credential_limit"),
        Some(Reject::Busy) => error(503, "service_busy"),
        Some(Reject::Conflict) => error(409, "idempotency_conflict"),
        Some(Reject::Missing) => error(404, "not_found"),
        Some(Reject::NameTaken) => error(409, "credential_name_taken"),
        Some(Reject::Terminal) => error(409, "job_already_finished"),
        Some(Reject::Unauthorized) => error(401, "invalid_credentials"),
        None => internal(value),
    }
}

fn image_error(failure: Failure) -> ApiError {
    let status = match failure.0 {
        "input_too_large" => 413,
        "unsupported_input_format" => 415,
        "input_unavailable" | "input_probe_failed" => 503,
        _ => 422,
    };
    error(status, failure.0)
}

pub fn router(state: Arc<App>) -> Router {
    Router::new()
        .route("/livez", get(|| async { StatusCode::NO_CONTENT }))
        .route("/readyz", get(ready))
        .route("/stats.json", get(public_stats))
        .route("/activity.json", get(queue_activity))
        .route("/v1/credentials", post(register))
        .route("/v1/tokens", post(token))
        .route("/v1/credentials/me/password", post(rotate))
        .route("/v1/capabilities", get(capabilities))
        .route("/v1/usage", get(usage))
        .route("/v1/jobs", post(submit))
        .route("/v1/jobs/{id}", get(job_status))
        .route("/v1/jobs/{id}/cancel", post(cancel))
        .route("/v1/jobs/{id}/result", get(result))
        .layer(DefaultBodyLimit::max(MAX_INPUT as usize + 2 * MAX_OPTIONS))
        .with_state(state)
}

async fn public_stats(State(state): State<Arc<App>>) -> Result<Response> {
    let snapshot = {
        let mut cache = state.stats.lock().await;
        if let Some((when, data)) = &*cache
            && when.elapsed() < Duration::from_secs(15)
        {
            Arc::clone(data)
        } else {
            let data = Arc::new(state.db.public_stats().await.map_err(database)?);
            *cache = Some((Instant::now(), Arc::clone(&data)));
            data
        }
    };
    Ok((
        [(header::CACHE_CONTROL, "public, max-age=15")],
        Json(snapshot.as_ref()),
    )
        .into_response())
}

async fn queue_activity(State(state): State<Arc<App>>) -> Result<Response> {
    let sample = {
        let mut cache = state.queue_activity.lock().await;
        let window_start = now() - 1;
        match *cache {
            Some(sample) if sample.window_start == window_start => sample,
            _ => {
                let sample = state
                    .db
                    .queue_activity(window_start)
                    .await
                    .map_err(database)?;
                *cache = Some(sample);
                sample
            }
        }
    };
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(sample)).into_response())
}

async fn ready(State(state): State<Arc<App>>) -> Result<StatusCode> {
    if state.shutdown.is_cancelled() {
        return Err(error(503, "service_busy"));
    }
    state
        .db
        .call(|conn| {
            conn.query_row("SELECT 1", [], |row| row.get::<_, u8>(0))?;
            Ok(())
        })
        .await
        .map_err(database)?;
    Ok(StatusCode::NO_CONTENT)
}

fn json_response(status: StatusCode, payload: impl Serialize) -> Response {
    (status, [(header::CACHE_CONTROL, JSON_CACHE)], Json(payload)).into_response()
}

fn digest(value: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(value))
}

async fn authenticate(state: &App, headers: &HeaderMap) -> Result<String> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|value| value.len() == 73)
        .ok_or(error(401, "invalid_token"))?;
    state
        .db
        .owner(digest(token))
        .await
        .map_err(database)?
        .ok_or(error(401, "invalid_token"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    name: String,
    password: String,
    invite: Option<String>,
}

fn verify_password_limit(password: &str) -> Result<()> {
    if !(8..=256).contains(&password.len()) {
        return Err(error(422, "invalid_password"));
    }
    Ok(())
}

fn verify_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name != name.trim()
        || name.chars().count() > 80
        || name.chars().any(char::is_control)
    {
        return Err(error(422, "invalid_credential_name"));
    }
    Ok(())
}

fn hash_password(password: &str) -> anyhow::Result<String> {
    let salt = SaltString::encode_b64(Uuid::new_v4().as_bytes()).map_err(anyhow::Error::msg)?;
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|value| value.to_string())
        .map_err(anyhow::Error::msg)
}

fn matches_password(password: &str, stored: &str) -> bool {
    PasswordHash::new(stored).is_ok_and(|hash| {
        Argon2::default()
            .verify_password(password.as_bytes(), &hash)
            .is_ok()
    })
}

async fn new_hash(password: String, permit: OwnedSemaphorePermit) -> Result<String> {
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        hash_password(&password)
    })
    .await
    .map_err(internal)?
    .map_err(internal)
}

async fn register(State(state): State<Arc<App>>, request: Request) -> Result<Response> {
    let data: Credentials = read_json(request).await?;
    verify_name(&data.name)?;
    verify_password_limit(&data.password)?;
    if let Some(required) = &state.config.invite {
        let present = data.invite.as_deref().unwrap_or_default();
        if !bool::from(
            Sha256::digest(required)
                .as_slice()
                .ct_eq(Sha256::digest(present).as_slice()),
        ) {
            return Err(error(403, "invalid_registration_invite"));
        }
    }
    let password = new_hash(data.password, state.auth_budget()?).await?;
    let owner = id();
    state
        .db
        .register(owner.clone(), data.name.clone(), password)
        .await
        .map_err(database)?;
    Ok(json_response(
        StatusCode::CREATED,
        json!({"credential_id":owner, "name":data.name}),
    ))
}

async fn token(State(state): State<Arc<App>>, request: Request) -> Result<Response> {
    let data: Credentials = read_json(request).await?;
    verify_name(&data.name)?;
    verify_password_limit(&data.password)?;
    let permit = state.auth_budget()?;
    let credential = state
        .db
        .credentials("name", data.name)
        .await
        .map_err(database)?;
    let stored = credential
        .as_ref()
        .map(|(_, hash)| hash.clone())
        .unwrap_or_else(|| state.dummy_password.clone());
    let verified = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        matches_password(&data.password, &stored)
    })
    .await
    .map_err(internal)?;
    let (owner, hash) = credential
        .filter(|_| verified)
        .ok_or(error(401, "invalid_credentials"))?;
    let secret = format!("{}.{}", id(), id());
    let expires = now() + TOKEN_TTL;
    state
        .db
        .issue(owner, hash, digest(&secret), expires)
        .await
        .map_err(database)?;
    Ok(json_response(
        StatusCode::OK,
        json!({"access_token":secret,"token_type":"Bearer","expires_at":time(expires)}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rotation {
    current_password: String,
    new_password: String,
}

async fn rotate(State(state): State<Arc<App>>, request: Request) -> Result<StatusCode> {
    let owner = authenticate(&state, request.headers()).await?;
    let data: Rotation = read_json(request).await?;
    verify_password_limit(&data.current_password)?;
    verify_password_limit(&data.new_password)?;
    let permit = state.auth_budget()?;
    let (_, previous) = state
        .db
        .credentials("id", owner.clone())
        .await
        .map_err(database)?
        .ok_or(error(401, "invalid_token"))?;
    let expected = previous.clone();
    let replacement = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        if !matches_password(&data.current_password, &expected) {
            return Err(error(401, "invalid_credentials"));
        }
        hash_password(&data.new_password).map_err(internal)
    })
    .await
    .map_err(internal)??;
    state
        .db
        .rotate(owner, previous, replacement)
        .await
        .map_err(database)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn capabilities(State(state): State<Arc<App>>, headers: HeaderMap) -> Result<Response> {
    authenticate(&state, &headers).await?;
    let formats: Vec<_> = Format::ALL
        .into_iter()
        .map(|format| {
            json!({
                "format": format,
                "extension": format.extension(),
                "read": state.engine.can_read(format),
                "write": state.engine.can_write(format),
                "quality": state.engine.can_write(format) && format.quality(),
            })
        })
        .collect();
    Ok(json_response(
        StatusCode::OK,
        json!({
            "formats": formats, "max_input_bytes": MAX_INPUT, "min_target_bytes": MIN_TARGET, "min_webp_preview_bytes": MIN_PREVIEW_BYTES,
            "max_output_bytes": state.config.max_output, "max_pixels": state.config.max_pixels,
            "s3_source": state.s3.is_some(), "result_ttl_seconds": state.config.result_ttl,
        }),
    ))
}

async fn usage(State(state): State<Arc<App>>, headers: HeaderMap) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    let actual = state.db.usage(owner).await.map_err(database)?;
    Ok(json_response(
        StatusCode::OK,
        json!({"usage": actual, "limits": {
            "temporary_bytes": state.config.credential_temporary_bytes,
            "incomplete_jobs": state.config.per_credential_jobs,
            "running_jobs": state.config.per_credential_running,
            "uploads": state.config.per_credential_uploads,
        }}),
    ))
}

fn content_type(headers: &HeaderMap) -> &str {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
}

async fn read_json<T: DeserializeOwned>(request: Request) -> Result<T> {
    if content_type(request.headers()) != "application/json" {
        return Err(error(415, "unsupported_content_type"));
    }
    let body = timeout(
        Duration::from_secs(12),
        to_bytes(request.into_body(), MAX_OPTIONS),
    )
    .await
    .map_err(|_| error(408, "request_timeout"))?
    .map_err(|_| error(400, "invalid_json_body"))?;
    serde_json::from_slice(&body).map_err(|_| error(422, "invalid_options"))
}

fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>> {
    let Some(raw) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let value = raw
        .to_str()
        .map_err(|_| error(400, "invalid_idempotency_key"))?;
    if value.is_empty() || value.len() > 128 || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(error(400, "invalid_idempotency_key"));
    }
    Ok(Some(digest(value)))
}

fn idempotency(
    key: Option<String>,
    fields: impl Serialize,
    source: &str,
) -> Result<Option<Idempotency>> {
    key.map(|key| {
        let payload = serde_json::to_vec(&(fields, source)).map_err(internal)?;
        Ok(Idempotency {
            key,
            fingerprint: digest(payload),
        })
    })
    .transpose()
}

struct Upload {
    blob: Blob,
    stage: Staged,
}

async fn multipart<T: DeserializeOwned>(
    state: &Arc<App>,
    request: Request,
    optional_options: Option<T>,
    validate: impl Fn(&T) -> Result<()> + Send,
) -> Result<(T, Upload)> {
    let pair = async {
        let mut form = Multipart::from_request(request, state)
            .await
            .map_err(|_| error(400, "invalid_multipart"))?;
        let mut settings = optional_options;
        let mut settings_seen = false;
        let mut upload = None;
        while let Some(mut part) = form.next_field().await.map_err(multipart_error)? {
            match part.name() {
                Some("options") if !settings_seen && upload.is_none() => {
                    settings_seen = true;
                    let mut payload = Vec::new();
                    while let Some(chunk) = next_chunk(&mut part).await? {
                        if payload.len() + chunk.len() > MAX_OPTIONS {
                            return Err(error(413, "options_too_large"));
                        }
                        payload.extend_from_slice(&chunk);
                    }
                    settings = Some(
                        serde_json::from_slice(&payload)
                            .map_err(|_| error(422, "invalid_options"))?,
                    );
                }
                Some("file") if upload.is_none() && settings.is_some() => {
                    validate(settings.as_ref().expect("Form settings available"))?;
                    upload = Some(receive(state, part).await?);
                }
                _ => return Err(error(400, "invalid_multipart_field")),
            }
        }
        let options = settings.ok_or(error(422, "missing_options"))?;
        let upload = upload.ok_or(error(422, "missing_file"))?;
        Ok((options, upload))
    };
    timeout(Duration::from_secs(state.config.upload_seconds), pair)
        .await
        .map_err(|_| error(408, "upload_timeout"))?
}

fn multipart_error(error_value: axum::extract::multipart::MultipartError) -> ApiError {
    if error_value.status() == StatusCode::PAYLOAD_TOO_LARGE {
        error(413, "input_too_large")
    } else {
        error(400, "invalid_multipart")
    }
}

async fn next_chunk(field: &mut Field<'_>) -> Result<Option<axum::body::Bytes>> {
    timeout(Duration::from_secs(12), field.chunk())
        .await
        .map_err(|_| error(408, "upload_timeout"))?
        .map_err(multipart_error)
}

async fn receive(state: &App, mut field: Field<'_>) -> Result<Upload> {
    let upload_id = id();
    let relative = upload_relative(&upload_id);
    let path = state.config.data.join(&relative);
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .await
        .map_err(internal)?;
    let stage = Staged::new(path.clone());
    let mut bytes = 0;
    let mut hash = Sha256::new();
    while let Some(chunk) = next_chunk(&mut field).await? {
        bytes += chunk.len() as u64;
        if bytes > MAX_INPUT {
            return Err(error(413, "input_too_large"));
        }
        hash.update(&chunk);
        file.write_all(&chunk).await.map_err(internal)?;
    }
    file.flush().await.map_err(internal)?;
    let _probe = timeout(Duration::from_secs(8), state.probes.acquire())
        .await
        .map_err(|_| error(503, "probe_busy"))?
        .map_err(internal)?;
    let image = state
        .engine
        .probe(&relative, true)
        .await
        .map_err(image_error)?;
    file.sync_all().await.map_err(internal)?;
    tokio::task::spawn_blocking(move || {
        std::fs::File::open(path.parent().expect("Upload directory"))?.sync_all()
    })
    .await
    .map_err(internal)?
    .map_err(internal)?;
    Ok(Upload {
        blob: Blob {
            relative,
            bytes,
            digest: format!("{:x}", hash.finalize()),
            image,
        },
        stage,
    })
}

fn check_options(state: &App, options: &Options) -> Result<()> {
    if !state.engine.can_write(options.format) {
        return Err(error(422, "unsupported_output_format"));
    }
    let compression = &options.compression;
    if compression.quality.is_some_and(|q| !(1..=100).contains(&q))
        || (compression.quality.is_some() && compression.max_bytes.is_some())
    {
        return Err(error(422, "invalid_compression"));
    }
    if compression.quality.is_some() && !options.format.quality() {
        return Err(error(422, "quality_unsupported"));
    }
    if compression
        .max_edge
        .is_some_and(|edge| !(1..=16_383).contains(&edge))
        || (compression.max_edge.is_some() && options.format != Format::Webp)
        || compression.first_quality.is_some_and(|quality| {
            !(1..=100).contains(&quality)
                || options.format != Format::Webp
                || compression.max_bytes.is_none()
        })
    {
        return Err(error(422, "invalid_compression"));
    }
    let minimum = if compression.max_edge.is_some() {
        MIN_PREVIEW_BYTES
    } else {
        MIN_TARGET
    };
    if compression
        .max_bytes
        .is_some_and(|value| !(minimum..=state.config.max_output).contains(&value))
    {
        return Err(error(422, "invalid_target_size"));
    }
    if compression.max_32px_blocks == Some(0) {
        return Err(error(422, "invalid_output_block_limit"));
    }
    Ok(())
}

fn check_source(state: &App, owner: &str, source: &SourceRef) -> Result<()> {
    let config = state
        .config
        .s3
        .as_ref()
        .ok_or(error(422, "s3_source_disabled"))?;
    if !valid_bucket(&source.bucket) || !valid_key(&source.key) {
        return Err(error(422, "invalid_source"));
    }
    if !config.permits(owner, source) {
        return Err(error(403, "source_not_permitted"));
    }
    Ok(())
}

/// Identifies one conversion of one input, for the result cache.
fn cache_key(options: &Options, input: &str) -> Result<String> {
    let options = Options {
        source: None,
        ..options.clone()
    };
    let payload = serde_json::to_vec(&(options, input)).map_err(internal)?;
    Ok(digest(payload))
}

async fn submit(State(state): State<Arc<App>>, request: Request) -> Result<Response> {
    let owner = authenticate(&state, request.headers()).await?;
    let key = idempotency_key(request.headers())?;
    let _admission = state.uploads.take(&owner)?;
    state.enough_disk().await?;
    let job_id = id();
    let (options, mut uploaded, source, origin, input) = match content_type(request.headers()) {
        "multipart/form-data" => {
            let (options, upload): (Options, _) =
                multipart(&state, request, None, |options: &Options| {
                    if options.source.is_some() {
                        return Err(error(422, "multiple_sources"));
                    }
                    check_options(&state, options)
                })
                .await?;
            let blob = upload.blob.clone();
            let input = format!("sha256:{}", blob.digest);
            (options, Some(upload), Some(blob), None, input)
        }
        "application/json" => {
            let options: Options = read_json(request).await?;
            check_options(&state, &options)?;
            let source = options.source.clone().ok_or(error(422, "missing_source"))?;
            check_source(&state, &owner, &source)?;
            let client = state.s3.as_ref().ok_or(error(422, "s3_source_disabled"))?;
            let head = client
                .head(&source.bucket, &source.key)
                .await
                .map_err(|problem| match problem {
                    s3::Error::NotFound => error(404, "source_not_found"),
                    other => error(502, other.code()),
                })?;
            if head.bytes > MAX_INPUT {
                return Err(error(413, "input_too_large"));
            }
            let input = format!("s3:{}\n{}\n{}", source.bucket, source.key, head.etag);
            let origin = Origin {
                bucket: source.bucket,
                key: source.key,
                etag: head.etag,
                bytes: head.bytes,
            };
            (options, None, None, Some(origin), input)
        }
        _ => return Err(error(415, "unsupported_content_type")),
    };
    let booking = idempotency(key, &options, &input)?;
    let cache = cache_key(&options, &input)?;
    let stamp = now();
    let job = Job {
        id: job_id.clone(),
        owner: owner.clone(),
        // S3 sources are classified again once their dimensions are known.
        heavy: source
            .as_ref()
            .is_some_and(|blob| options.heavy(&blob.image)),
        options,
        source,
        origin,
        status: "queued".into(),
        queued: stamp,
        deadline: stamp + state.config.queue_seconds,
        attempt: 0,
        finished: None,
        expires: None,
        result: None,
        error: None,
    };
    // Once SQLite may commit, dropping a request leaves cleanup to the janitor.
    if let Some(upload) = &mut uploaded {
        upload.stage.committed();
    }
    let outcome = state
        .db
        .submit(state.config.clone(), job, cache, booking)
        .await;
    // Leave uncertain commits and disconnected requests to the janitor.
    let discard = outcome
        .as_ref()
        .is_ok_and(|result| !matches!(result, Submitted::New(_)))
        || outcome.as_ref().is_err_and(|value| value.is::<Reject>());
    if discard && let Some(upload) = uploaded {
        let _ = tokio::fs::remove_file(state.config.data.join(upload.blob.relative)).await;
    }
    let outcome = outcome.map_err(database)?;
    let (code, cache) = match &outcome {
        Submitted::New(_) => {
            state.wake.notify_one();
            state.fetch_wake.notify_one();
            (StatusCode::ACCEPTED, "miss")
        }
        Submitted::Replayed(_) => (StatusCode::ACCEPTED, "replay"),
        Submitted::Cached(_) => (StatusCode::OK, "hit"),
    };
    let job = owned_job(&state, &owner, outcome.id().to_owned()).await?;
    let status = if expired(&job) {
        "expired"
    } else {
        job.status.as_str()
    };
    let location = format!("/v1/jobs/{}", job.id);
    let mut data = json!({
        "job_id":job.id, "status":status, "status_url":location, "cache":cache,
    });
    if live(status) {
        data["poll_after_ms"] = json!(1000);
    }
    let mut response = json_response(code, data);
    response
        .headers_mut()
        .insert(header::LOCATION, location.parse().unwrap());
    Ok(response)
}

fn live(status: &str) -> bool {
    matches!(
        status,
        "fetching" | "queued" | "running" | "cancel_requested"
    )
}

async fn owned_job(state: &App, owner: &str, id: String) -> Result<Job> {
    if !valid_id(&id) {
        return Err(error(404, "not_found"));
    }
    state
        .db
        .job(id)
        .await
        .map_err(database)?
        .filter(|job| job.owner == owner)
        .ok_or(error(404, "not_found"))
}

fn expired(job: &Job) -> bool {
    job.expires.is_some_and(|expires| expires <= now())
}

async fn job_status(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    let mut events = state.completed.subscribe();
    let mut job = owned_job(&state, &owner, id.clone()).await?;
    let mut waited = false;
    if headers.get("prefer").is_some_and(|value| value == "wait=2")
        && live(&job.status)
        && let Ok(_permit) = state.waiting.try_acquire()
    {
        // Subscribe before reading status so a completion cannot fall between the two.
        let signal = async {
            while let Ok(completed) = events.recv().await {
                if completed == id {
                    break;
                }
            }
        };
        let _ = timeout(Duration::from_secs(2), signal).await;
        waited = true;
        job = owned_job(&state, &owner, id).await?;
    }
    let status = if expired(&job) {
        "expired"
    } else {
        job.status.as_str()
    };
    let mut data = json!({"job_id":job.id,"status":status,"queued_at":time(job.queued)});
    if let Some(finished) = job.finished {
        data["finished_at"] = json!(time(finished));
    }
    if let Some(origin) = &job.origin {
        data["source"] = json!({"bucket":origin.bucket,"key":origin.key,"etag":origin.etag});
    }
    if live(status) {
        data["poll_after_ms"] = json!(if waited { 0 } else { 1000 });
    }
    if let Some(code) = job.error {
        data["error"] = json!({"code":code});
    }
    if status == "succeeded"
        && let Some((blob, expiration)) = job.result.zip(job.expires)
    {
        let format = blob.image.format;
        let resized = job.source.as_ref().is_some_and(|source| {
            source.image.width != blob.image.width || source.image.height != blob.image.height
        });
        let file_name = blob.relative.rsplit('/').next().unwrap_or_default();
        data["result"] = json!({
            "type":"temporary", "format":format, "file_name":file_name,
            "content_type":format.content_type(),"bytes":blob.bytes,
            "width":blob.image.width,"height":blob.image.height,"resized":resized,
            "expires_at":time(expiration),"download_url":format!("/v1/jobs/{}/result",job.id),
        });
    }
    Ok(json_response(StatusCode::OK, data))
}

async fn cancel(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    if !valid_id(&id) {
        return Err(error(404, "not_found"));
    }
    let pending = state.db.cancel(owner, id.clone()).await.map_err(database)?;
    if pending
        && let Some(token) = state
            .cancellations
            .lock()
            .expect("Cancellation lock")
            .get(&id)
    {
        token.cancel();
    }
    state.wake.notify_one();
    Ok(json_response(
        if pending {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        },
        json!({"job_id":id,"status":if pending {"cancel_requested"} else {"canceled"}}),
    ))
}

async fn result(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    let job = owned_job(&state, &owner, id).await?;
    if expired(&job) || job.status == "expired" {
        return Err(error(410, "result_expired"));
    }
    if job.status != "succeeded" {
        return Err(error(409, "result_unavailable"));
    }
    let blob = job.result.ok_or(error(410, "result_expired"))?;
    serve_blob(&state, &owner, &blob).await
}

async fn serve_blob(state: &App, owner: &str, blob: &Blob) -> Result<Response> {
    let etag = format!("\"{}\"", blob.digest);
    let cache = JSON_CACHE;
    let permit = state.downloads.take(owner)?;
    let file = tokio::fs::File::open(state.config.data.join(&blob.relative))
        .await
        .map_err(|problem| {
            if problem.kind() == std::io::ErrorKind::NotFound {
                error(404, "not_found")
            } else {
                internal(problem)
            }
        })?;
    let file_name = blob.relative.rsplit('/').next().unwrap_or_default();
    let disposition = if blob.image.format.inline() {
        "inline"
    } else {
        "attachment"
    };
    let (sender, receiver) = mpsc::channel(2);
    let deadline = Duration::from_secs(state.config.download_seconds);
    tokio::spawn(async move {
        let _permit = permit;
        let transmit = async {
            let mut reader = ReaderStream::with_capacity(file, 64 * 1024);
            while let Some(part) = reader.next().await {
                let failed = part.is_err();
                if sender.send(part).await.is_err() || failed {
                    break;
                }
            }
        };
        let _ = timeout(deadline, transmit).await;
    });
    let reader = futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|part| (part, receiver))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, blob.image.format.content_type())
        .header(header::CONTENT_LENGTH, blob.bytes)
        .header(header::CACHE_CONTROL, cache)
        .header(header::ETAG, etag)
        .header(
            header::CONTENT_DISPOSITION,
            format!("{disposition}; filename=\"{file_name}\""),
        )
        .header("x-content-type-options", "nosniff")
        .body(Body::from_stream(reader))
        .map_err(internal)
}
