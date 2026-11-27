use crate::{
    db::{Db, Idempotency, PublicStats, QueueActivity, Reject},
    engine::{Engine, Failure, Staged, persist},
    model::{
        Blob, Config, Destination, Format, Job, MAX_INPUT, MIN_PREVIEW_BYTES, MIN_TARGET, Object,
        ObjectOptions, Options, TOKEN_TTL, Visibility, id, now, object_relative, time, valid_id,
    },
};
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{
        DefaultBodyLimit, FromRequest, Multipart, Path, Query, Request, State, multipart::Field,
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{
    io::AsyncWriteExt,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc},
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
        Ok(Self {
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
            .saturating_add(MAX_INPUT.saturating_mul(self.config.upload_slots as u64));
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

    fn public_url(&self, item: &Object) -> Option<String> {
        (item.visibility == Visibility::Public && item.deleted.is_none()).then(|| {
            format!(
                "{}/i/{}.{}",
                self.config.asset_base,
                item.id,
                item.blob.image.format.extension()
            )
        })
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
        Some(Reject::Quota) => error(409, "storage_quota_exceeded"),
        Some(Reject::AccountQuota) => error(409, "account_storage_quota_exceeded"),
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
        .route("/v1/usage/accounts/{id}", get(account_usage))
        .route("/v1/jobs", post(submit))
        .route("/v1/jobs/{id}", get(job_status))
        .route("/v1/jobs/{id}/cancel", post(cancel))
        .route("/v1/jobs/{id}/result", get(result))
        .route("/v1/objects", get(list).post(upload_object))
        .route(
            "/v1/objects/{id}",
            get(object_metadata).patch(patch).delete(delete),
        )
        .route("/v1/objects/{id}/content", get(object_content))
        .route("/i/{filename}", get(public_asset))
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
                "public_inline": state.engine.can_read(format) && format.public_inline(),
            })
        })
        .collect();
    Ok(json_response(
        StatusCode::OK,
        json!({
            "formats": formats, "max_input_bytes": MAX_INPUT, "min_target_bytes": MIN_TARGET, "min_webp_preview_bytes": MIN_PREVIEW_BYTES,
            "max_output_bytes": state.config.max_output, "max_pixels": state.config.max_pixels,
        }),
    ))
}

async fn usage(State(state): State<Arc<App>>, headers: HeaderMap) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    let actual = state.db.usage(owner).await.map_err(database)?;
    Ok(json_response(
        StatusCode::OK,
        json!({"usage": actual, "limits": {
            "object_bytes": state.config.object_bytes,
            "object_count": state.config.object_count,
            "temporary_bytes": state.config.credential_temporary_bytes,
            "incomplete_jobs": state.config.per_credential_jobs,
            "running_jobs": state.config.per_credential_running,
            "uploads": state.config.per_credential_uploads,
        }}),
    ))
}

async fn account_usage(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    if !valid_id(&id) {
        return Err(error(422, "invalid_quota_account_id"));
    }
    let limit = state.db.account_limit(&owner);
    let used = state.db.account_usage(owner, id).await.map_err(database)?;
    Ok(json_response(
        StatusCode::OK,
        json!({"used_bytes": used, "limit_bytes": limit}),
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
    id: String,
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
    let object_id = id();
    let relative = format!("uploads/{object_id}.upload");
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
        id: object_id,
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
    if let Destination::Object {
        visibility,
        quota_account_id,
    } = &options.destination
    {
        if *visibility == Visibility::Public && !options.format.public_inline() {
            return Err(error(422, "public_format_unsupported"));
        }
        if quota_account_id.as_deref().is_some_and(|id| !valid_id(id)) {
            return Err(error(422, "invalid_quota_account_id"));
        }
    }
    Ok(())
}

async fn submit(State(state): State<Arc<App>>, request: Request) -> Result<Response> {
    let owner = authenticate(&state, request.headers()).await?;
    let key = idempotency_key(request.headers())?;
    let _admission = state.uploads.take(&owner)?;
    state.enough_disk().await?;
    let (options, mut uploaded, source) = match content_type(request.headers()) {
        "multipart/form-data" => {
            let (options, upload): (Options, _) =
                multipart(&state, request, None, |options: &Options| {
                    if options.source_object_id.is_some() {
                        return Err(error(422, "multiple_sources"));
                    }
                    check_options(&state, options)
                })
                .await?;
            let blob = upload.blob.clone();
            (options, Some(upload), blob)
        }
        "application/json" => {
            let options: Options = read_json(request).await?;
            check_options(&state, &options)?;
            let source_id = options
                .source_object_id
                .as_ref()
                .ok_or(error(422, "missing_source"))?;
            let object = owned_object(&state, &owner, source_id.clone()).await?;
            (options, None, object.blob)
        }
        _ => return Err(error(415, "unsupported_content_type")),
    };
    let booking = idempotency(key, &options, &source.digest)?;
    let job_id = id();
    let stamp = now();
    let job = Job {
        id: job_id.clone(),
        owner,
        source_object: options.source_object_id.clone(),
        heavy: options.format.expensive()
            || source.image.format.expensive()
            || source.image.pixels() >= 12_000_000
            || (options.compression.max_bytes.is_some()
                && options.compression.first_quality.is_none()),
        options,
        source,
        status: "queued".into(),
        queued: stamp,
        deadline: stamp + state.config.queue_seconds,
        attempt: 0,
        finished: None,
        expires: None,
        result: None,
        object_id: None,
        error: None,
    };
    // Once SQLite may commit, dropping a request leaves cleanup to the janitor.
    if let Some(upload) = &mut uploaded {
        upload.stage.committed();
    }
    let outcome = state.db.submit(state.config.clone(), job, booking).await;
    // Leave uncertain commits and disconnected requests to the janitor.
    let discard = outcome.as_ref().is_ok_and(|result| *result != job_id)
        || outcome.as_ref().is_err_and(|value| value.is::<Reject>());
    if discard && let Some(upload) = uploaded {
        let _ = tokio::fs::remove_file(state.config.data.join(upload.blob.relative)).await;
    }
    let job_id = outcome.map_err(database)?;
    state.wake.notify_one();
    let location = format!("/v1/jobs/{job_id}");
    let mut response = json_response(
        StatusCode::ACCEPTED,
        json!({
            "job_id":job_id, "status":"queued", "status_url":location, "poll_after_ms":1000,
        }),
    );
    response
        .headers_mut()
        .insert(header::LOCATION, location.parse().unwrap());
    Ok(response)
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
        && matches!(
            job.status.as_str(),
            "queued" | "running" | "cancel_requested"
        )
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
    if matches!(status, "queued" | "running" | "cancel_requested") {
        data["poll_after_ms"] = json!(if waited { 0 } else { 1000 });
    }
    if let Some(code) = job.error {
        data["error"] = json!({"code":code});
    }
    if status == "succeeded" {
        if let Some((blob, expiration)) = job.result.zip(job.expires) {
            let format = blob.image.format;
            let resized = job.source.image.width != blob.image.width
                || job.source.image.height != blob.image.height;
            let file_name = blob.relative.rsplit('/').next().unwrap_or_default();
            data["result"] = json!({
                "type":"temporary", "format":format, "file_name":file_name,
                "content_type":format.content_type(),"bytes":blob.bytes,
                "width":blob.image.width,"height":blob.image.height,"resized":resized,
                "expires_at":time(expiration),"download_url":format!("/v1/jobs/{}/result",job.id),
            });
        }
        if let Some(object_id) = job.object_id {
            data["result"] = json!({"type":"object","object_id":object_id});
            if let Some(item) = state
                .db
                .object(object_id)
                .await
                .map_err(database)?
                .filter(|value| value.deleted.is_none())
            {
                data["result"] = object_json(&state, &item);
                data["result"]["type"] = json!("object");
                data["result"]["resized"] = json!(
                    job.source.image.width != item.blob.image.width
                        || job.source.image.height != item.blob.image.height
                );
            }
        }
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
    let blob = job.result.ok_or(error(409, "result_stored_as_object"))?;
    serve_blob(&state, &owner, &blob, false, &headers).await
}

fn validate_display_name(name: &Option<String>) -> Result<()> {
    if name
        .as_ref()
        .is_some_and(|name| name.len() > 1024 || name.chars().any(char::is_control))
    {
        return Err(error(422, "invalid_display_name"));
    }
    Ok(())
}

async fn upload_object(State(state): State<Arc<App>>, request: Request) -> Result<Response> {
    let owner = authenticate(&state, request.headers()).await?;
    let key = idempotency_key(request.headers())?;
    if content_type(request.headers()) != "multipart/form-data" {
        return Err(error(415, "unsupported_content_type"));
    }
    let _admission = state.uploads.take(&owner)?;
    state.enough_disk().await?;
    let (options, upload) = multipart(
        &state,
        request,
        Some(ObjectOptions::default()),
        |options: &ObjectOptions| validate_display_name(&options.display_name),
    )
    .await?;
    if options.visibility == Visibility::Public && !upload.blob.image.format.public_inline() {
        return Err(error(422, "public_format_unsupported"));
    }
    let booking = idempotency(key, &options, &upload.blob.digest)?;
    let relative = object_relative(&upload.id, upload.blob.image.format);
    persist(&state.config.data, &upload.blob.relative, &relative)
        .await
        .map_err(internal)?;
    let item = Object {
        id: upload.id,
        owner,
        blob: Blob {
            relative: relative.clone(),
            ..upload.blob
        },
        visibility: options.visibility,
        display_name: options.display_name,
        created: now(),
        deleted: None,
        quota_account_id: None,
    };
    let outcome = state
        .db
        .put_object(state.config.clone(), item.clone(), booking)
        .await;
    if outcome.as_ref().is_ok_and(|id| *id != item.id)
        || outcome.as_ref().is_err_and(|err| err.is::<Reject>())
    {
        let _ = tokio::fs::remove_file(state.config.data.join(relative)).await;
    }
    let resolved = outcome.map_err(database)?;
    let item = if resolved == item.id {
        item
    } else {
        owned_object(&state, &item.owner, resolved).await?
    };
    let mut response = json_response(StatusCode::CREATED, object_json(&state, &item));
    response.headers_mut().insert(
        header::LOCATION,
        format!("/v1/objects/{}", item.id).parse().unwrap(),
    );
    Ok(response)
}

async fn owned_object(state: &App, owner: &str, id: String) -> Result<Object> {
    if !valid_id(&id) {
        return Err(error(404, "not_found"));
    }
    state
        .db
        .object(id)
        .await
        .map_err(database)?
        .filter(|item| item.owner == owner && item.deleted.is_none())
        .ok_or(error(404, "not_found"))
}

fn object_json(state: &App, item: &Object) -> Value {
    let blob = &item.blob;
    let format = blob.image.format;
    json!({
        "object_id":item.id,"file_name":format!("{}.{}",item.id,format.extension()),
        "format":format,"content_type":format.content_type(),"bytes":blob.bytes,
        "width":blob.image.width,"height":blob.image.height,"visibility":item.visibility,
        "display_name":item.display_name,"created_at":time(item.created),
        "content_url":format!("/v1/objects/{}/content",item.id),"public_url":state.public_url(item),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    limit: Option<usize>,
    cursor: Option<String>,
}

async fn list(
    State(state): State<Arc<App>>,
    Query(page): Query<Page>,
    headers: HeaderMap,
) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    let limit = page.limit.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(error(422, "invalid_page_limit"));
    }
    let cursor = page
        .cursor
        .as_deref()
        .map(|value| {
            let (stamp, id) = value.split_once(':').ok_or(error(422, "invalid_cursor"))?;
            if !valid_id(id) {
                return Err(error(422, "invalid_cursor"));
            }
            let stamp = stamp
                .parse::<i64>()
                .map_err(|_| error(422, "invalid_cursor"))?;
            Ok((stamp, id.to_owned()))
        })
        .transpose()?;
    let mut items = state
        .db
        .objects(owner, cursor, limit + 1)
        .await
        .map_err(database)?;
    let more = items.len() > limit;
    items.truncate(limit);
    let next = if more {
        items
            .last()
            .map(|item| format!("{}:{}", item.created, item.id))
    } else {
        None
    };
    let items: Vec<_> = items.iter().map(|item| object_json(&state, item)).collect();
    Ok(json_response(
        StatusCode::OK,
        json!({"items":items,"next_cursor":next}),
    ))
}

async fn object_metadata(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    let item = owned_object(&state, &owner, id).await?;
    Ok(json_response(StatusCode::OK, object_json(&state, &item)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Patch {
    visibility: Option<Visibility>,
    #[serde(default, deserialize_with = "optional_nullable")]
    display_name: Option<Option<String>>,
}

fn optional_nullable<'de, D: Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(input).map(Some)
}

async fn patch(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response> {
    let owner = authenticate(&state, request.headers()).await?;
    let item = owned_object(&state, &owner, id.clone()).await?;
    let data: Patch = read_json(request).await?;
    if let Some(name) = &data.display_name {
        validate_display_name(name)?;
    }
    if data.visibility == Some(Visibility::Public) && !item.blob.image.format.public_inline() {
        return Err(error(422, "public_format_unsupported"));
    }
    let updated = state
        .db
        .patch(owner, id, data.visibility, data.display_name)
        .await
        .map_err(database)?;
    Ok(json_response(StatusCode::OK, object_json(&state, &updated)))
}

async fn delete(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode> {
    let owner = authenticate(&state, &headers).await?;
    if !valid_id(&id) {
        return Err(error(404, "not_found"));
    }
    state.db.delete(owner, id).await.map_err(database)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn object_content(
    State(state): State<Arc<App>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let owner = authenticate(&state, &headers).await?;
    let item = owned_object(&state, &owner, id).await?;
    serve_blob(&state, &owner, &item.blob, false, &headers).await
}

async fn public_asset(
    State(state): State<Arc<App>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let (id, extension) = name.split_once('.').ok_or(error(404, "not_found"))?;
    if !valid_id(id) {
        return Err(error(404, "not_found"));
    }
    let item = state
        .db
        .object(id.to_owned())
        .await
        .map_err(database)?
        .filter(|item| {
            item.deleted.is_none()
                && item.visibility == Visibility::Public
                && item.blob.image.format.public_inline()
                && item.blob.image.format.extension() == extension
        })
        .ok_or(error(404, "not_found"))?;
    serve_blob(&state, &item.owner, &item.blob, true, &headers).await
}

async fn serve_blob(
    state: &App,
    owner: &str,
    blob: &Blob,
    public: bool,
    headers: &HeaderMap,
) -> Result<Response> {
    let etag = format!("\"{}\"", blob.digest);
    let cache = if public && state.config.public_cache_seconds > 0 {
        format!(
            "public, max-age={}, must-revalidate",
            state.config.public_cache_seconds
        )
    } else {
        JSON_CACHE.to_owned()
    };
    if public
        && headers
            .get(header::IF_NONE_MATCH)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .any(|tag| tag == "*" || tag.strip_prefix("W/").unwrap_or(tag) == etag)
            })
    {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, etag)
            .header(header::CACHE_CONTROL, cache)
            .body(Body::empty())
            .map_err(internal);
    }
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
    let disposition = if blob.image.format.public_inline() {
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
