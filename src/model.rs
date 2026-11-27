use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, env, fmt, net::SocketAddr, path::PathBuf, str::FromStr};
use uuid::Uuid;

pub const MAX_INPUT: u64 = 20_000_000;
pub const ACCOUNT_OBJECT_BYTES: u64 = 500_000_000;
pub const MIN_PREVIEW_BYTES: u64 = 200_000;
pub const MIN_TARGET: u64 = 500_000;
pub const RESULT_TTL: i64 = 30 * 60;
pub const RECORD_TTL: i64 = 24 * 60 * 60;
pub const TOKEN_TTL: i64 = 60 * 60;

#[derive(Clone)]
pub struct Config {
    pub listen: SocketAddr,
    pub data: PathBuf,
    pub vips: PathBuf,
    pub vipsheader: PathBuf,
    pub asset_base: String,
    pub invite: Option<String>,
    pub workers: usize,
    pub heavy_workers: usize,
    pub probe_workers: usize,
    pub vips_threads: usize,
    pub queue: usize,
    pub ordinary_reserve: usize,
    pub heavy_reserve: usize,
    pub per_credential_jobs: usize,
    pub per_credential_running: usize,
    pub upload_slots: usize,
    pub per_credential_uploads: usize,
    pub download_slots: usize,
    pub per_credential_downloads: usize,
    pub max_pixels: u64,
    pub working_memory: u64,
    pub max_output: u64,
    pub disk_headroom: u64,
    pub object_bytes: u64,
    pub object_count: usize,
    pub account_object_bytes_overrides: HashMap<String, u64>,
    pub temporary_bytes: u64,
    pub credential_temporary_bytes: u64,
    pub queue_seconds: i64,
    pub run_seconds: u64,
    pub upload_seconds: u64,
    pub download_seconds: u64,
    pub public_cache_seconds: u64,
}

impl Config {
    pub fn load() -> Result<Self> {
        let data = PathBuf::from(env::var_os("IMAGE_DATA").unwrap_or_else(|| "data".into()));
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        for name in ["uploads", "scratch", "results", "objects"] {
            builder.create(data.join(name))?;
        }
        let data = data.canonicalize()?;
        let workers = var("IMAGE_WORKERS", 4)?;
        let queue = var("IMAGE_QUEUE", 32)?;
        let out = Self {
            listen: var("IMAGE_LISTEN", "127.0.0.1:8080".parse().unwrap())?,
            data,
            vips: executable("IMAGE_VIPS", "vips")?,
            vipsheader: executable("IMAGE_VIPSHEADER", "vipsheader")?,
            asset_base: env::var("IMAGE_ASSET_BASE")
                .unwrap_or_default()
                .trim_end_matches('/')
                .to_owned(),
            invite: env::var("IMAGE_INVITE")
                .ok()
                .filter(|value| !value.is_empty()),
            workers,
            heavy_workers: var("IMAGE_HEAVY_WORKERS", (workers / 2).max(1))?,
            probe_workers: var("IMAGE_PROBE_WORKERS", 2)?,
            vips_threads: var("IMAGE_VIPS_THREADS", 1)?,
            queue,
            ordinary_reserve: var("IMAGE_NORMAL_RESERVE", queue / 4)?,
            heavy_reserve: var("IMAGE_HEAVY_RESERVE", queue / 16)?,
            per_credential_jobs: var("IMAGE_PER_CREDENTIAL_JOBS", 8)?,
            per_credential_running: var("IMAGE_PER_CREDENTIAL_RUNNING", 2)?,
            upload_slots: var("IMAGE_UPLOAD_SLOTS", 8)?,
            per_credential_uploads: var("IMAGE_PER_CREDENTIAL_UPLOADS", 2)?,
            download_slots: var("IMAGE_DOWNLOAD_SLOTS", 64)?,
            per_credential_downloads: var("IMAGE_PER_CREDENTIAL_DOWNLOADS", 12)?,
            max_pixels: var("IMAGE_MAX_PIXELS", 64_000_000)?,
            working_memory: var("IMAGE_WORKING_MEMORY", 3_000_000_000)?,
            max_output: var("IMAGE_MAX_OUTPUT", 64_000_000)?,
            disk_headroom: var("IMAGE_DISK_HEADROOM", 256_000_000)?,
            object_bytes: var("IMAGE_OBJECT_BYTES", 10_000_000_000)?,
            object_count: var("IMAGE_OBJECT_COUNT", 50_000)?,
            account_object_bytes_overrides: account_object_bytes_overrides()?,
            temporary_bytes: var("IMAGE_TEMP_BYTES", 2_000_000_000)?,
            credential_temporary_bytes: var("IMAGE_PER_CREDENTIAL_TEMP_BYTES", 512_000_000)?,
            queue_seconds: var("IMAGE_QUEUE_SECONDS", 120)?,
            run_seconds: var("IMAGE_RUN_SECONDS", 90)?,
            upload_seconds: var("IMAGE_UPLOAD_SECONDS", 60)?,
            download_seconds: var("IMAGE_DOWNLOAD_SECONDS", 120)?,
            public_cache_seconds: var("IMAGE_PUBLIC_CACHE_SECONDS", 300)?,
        };
        ensure!(out.workers > 0 && out.heavy_workers > 0 && out.heavy_workers <= out.workers);
        ensure!(out.workers == 1 || out.heavy_workers < out.workers);
        ensure!(
            out.queue > 0 && out.ordinary_reserve.saturating_add(out.heavy_reserve) < out.queue
        );
        ensure!(out.probe_workers > 0 && out.vips_threads > 0);
        ensure!(out.upload_slots > 0 && out.per_credential_uploads > 0);
        ensure!(out.download_slots > 0 && out.per_credential_downloads > 0);
        ensure!(out.per_credential_jobs > 0 && out.per_credential_running > 0);
        ensure!(out.max_pixels > 0 && out.working_memory > 0);
        ensure!(out.max_output >= MIN_TARGET && out.max_output <= i32::MAX as u64);
        ensure!(
            out.queue_seconds > 0
                && out.run_seconds > 0
                && out.upload_seconds > 0
                && out.download_seconds > 0
        );
        ensure!(
            out.asset_base.is_empty()
                || out.asset_base.starts_with("https://")
                || out.asset_base.starts_with("http://")
        );
        Ok(out)
    }
}

fn account_object_bytes_overrides() -> Result<HashMap<String, u64>> {
    let value = var("IMAGE_ACCOUNT_OBJECT_BYTES_OVERRIDES", "{}".to_owned())?;
    let overrides: HashMap<String, u64> =
        serde_json::from_str(&value).context("Invalid IMAGE_ACCOUNT_OBJECT_BYTES_OVERRIDES")?;
    ensure!(
        overrides
            .iter()
            .all(|(id, limit)| valid_id(id) && *limit > 0 && *limit <= i64::MAX as u64),
        "Account quota overrides require credential UUIDs and positive SQLite-compatible byte limits"
    );
    Ok(overrides)
}

fn var<T: FromStr>(key: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(key) {
        Ok(value) => value.parse().with_context(|| format!("Invalid {key}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

fn executable(key: &str, default: &str) -> Result<PathBuf> {
    let path = PathBuf::from(env::var_os(key).unwrap_or_else(|| default.into()));
    if path.components().count() > 1 {
        return path.canonicalize().with_context(|| format!("Find {key}"));
    }
    Ok(path)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    Jpeg,
    Png,
    Webp,
    Avif,
    Heic,
    Tiff,
    Bmp,
    Ico,
    Jp2,
    Jxl,
    Psd,
}

impl Format {
    pub const ALL: [Self; 11] = [
        Self::Jpeg,
        Self::Png,
        Self::Webp,
        Self::Avif,
        Self::Heic,
        Self::Tiff,
        Self::Bmp,
        Self::Ico,
        Self::Jp2,
        Self::Jxl,
        Self::Psd,
    ];

    pub fn extension(self) -> &'static str {
        match self {
            Self::Jpeg => "jpg",
            Self::Png => "png",
            Self::Webp => "webp",
            Self::Avif => "avif",
            Self::Heic => "heic",
            Self::Tiff => "tiff",
            Self::Bmp => "bmp",
            Self::Ico => "ico",
            Self::Jp2 => "jp2",
            Self::Jxl => "jxl",
            Self::Psd => "psd",
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            Self::Jpeg => "image/jpeg",
            Self::Png => "image/png",
            Self::Webp => "image/webp",
            Self::Avif => "image/avif",
            Self::Heic => "image/heic",
            Self::Tiff => "image/tiff",
            Self::Bmp => "image/bmp",
            Self::Ico => "image/vnd.microsoft.icon",
            Self::Jp2 => "image/jp2",
            Self::Jxl => "image/jxl",
            Self::Psd => "image/vnd.adobe.photoshop",
        }
    }

    pub fn quality(self) -> bool {
        matches!(
            self,
            Self::Jpeg | Self::Webp | Self::Avif | Self::Heic | Self::Jp2 | Self::Jxl
        )
    }

    pub fn expensive(self) -> bool {
        matches!(self, Self::Avif | Self::Heic | Self::Jxl | Self::Jp2)
    }

    pub fn public_inline(self) -> bool {
        matches!(
            self,
            Self::Jpeg | Self::Png | Self::Webp | Self::Avif | Self::Bmp | Self::Ico
        )
    }

    pub fn read_op(self) -> &'static str {
        match self {
            Self::Jpeg => "jpegload",
            Self::Png => "pngload",
            Self::Webp => "webpload",
            Self::Avif | Self::Heic => "heifload",
            Self::Tiff => "tiffload",
            Self::Bmp | Self::Ico | Self::Psd => "magickload",
            Self::Jp2 => "jp2kload",
            Self::Jxl => "jxlload",
        }
    }
}

impl fmt::Display for Format {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = if *self == Self::Jpeg {
            "jpeg"
        } else {
            self.extension()
        };
        f.write_str(name)
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Visibility {
    #[default]
    Private,
    Public,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Compression {
    pub quality: Option<u8>,
    pub max_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_32px_blocks: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_edge: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_quality: Option<u8>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Destination {
    #[default]
    Temporary,
    Object {
        #[serde(default)]
        visibility: Visibility,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        quota_account_id: Option<String>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Options {
    pub format: Format,
    #[serde(default)]
    pub compression: Compression,
    #[serde(default)]
    pub destination: Destination,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_object_id: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObjectOptions {
    pub visibility: Visibility,
    pub display_name: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Image {
    pub format: Format,
    pub width: u32,
    pub height: u32,
    pub bands: u32,
    pub bytes_per_sample: u32,
}

impl Image {
    pub fn pixels(&self) -> u64 {
        u64::from(self.width) * u64::from(self.height)
    }

    pub fn estimated_memory(&self) -> u64 {
        self.pixels()
            .saturating_mul(u64::from(self.bands.max(4)))
            .saturating_mul(u64::from(self.bytes_per_sample))
            .saturating_mul(3)
            .saturating_add(64_000_000)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Blob {
    pub relative: String,
    pub bytes: u64,
    pub digest: String,
    pub image: Image,
}

#[derive(Clone, Debug)]
pub struct Object {
    pub id: String,
    pub owner: String,
    pub blob: Blob,
    pub visibility: Visibility,
    pub display_name: Option<String>,
    pub created: i64,
    pub deleted: Option<i64>,
    pub quota_account_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Job {
    pub id: String,
    pub owner: String,
    pub source_object: Option<String>,
    pub source: Blob,
    pub options: Options,
    pub status: String,
    pub heavy: bool,
    pub queued: i64,
    pub deadline: i64,
    pub attempt: u32,
    pub finished: Option<i64>,
    pub expires: Option<i64>,
    pub result: Option<Blob>,
    pub object_id: Option<String>,
    pub error: Option<String>,
}

pub fn id() -> String {
    Uuid::new_v4().to_string()
}

pub fn valid_id(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub fn now() -> i64 {
    Utc::now().timestamp()
}

pub fn time(timestamp: i64) -> String {
    DateTime::<Utc>::from_timestamp(timestamp, 0)
        .expect("Valid database timestamp")
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

pub fn object_relative(id: &str, format: Format) -> String {
    format!("objects/{}/{}.{}", &id[..2], id, format.extension())
}
