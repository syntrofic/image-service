use crate::model::{Blob, Config, Format, Image, Job, MAX_INPUT, id};
use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fmt,
    path::{Path, PathBuf},
    process::Output,
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

#[derive(Clone)]
pub struct Engine {
    config: Config,
    read: HashSet<Format>,
    write: HashSet<Format>,
    native_webp_target: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct Failure(pub &'static str);

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Failure {}

#[derive(Default)]
struct EncodeOptions {
    quality: Option<u8>,
    target: Option<u64>,
    fast_webp: bool,
}

impl Engine {
    pub async fn start(config: &Config) -> Result<Self> {
        let mut engine = Self {
            config: config.clone(),
            read: HashSet::new(),
            write: HashSet::new(),
            native_webp_target: false,
        };
        let output = engine
            .command(&config.vips, &["-l"], None)
            .await
            .context("Run vips -l")?;
        anyhow::ensure!(output.status.success(), "Could not list libvips operations");
        let operations = String::from_utf8_lossy(&output.stdout);
        for format in Format::ALL {
            if operations.contains(&format!(" ({}),", format.read_op())) {
                engine.read.insert(format);
            }
        }
        let help = engine
            .command(&config.vips, &["webpsave", "--help-operation"], None)
            .await?;
        engine.native_webp_target = String::from_utf8_lossy(&help.stdout).contains("--target-size");
        let scratch = format!("scratch/{}", id());
        let source = format!("{scratch}/codec-sample.png");
        tokio::fs::create_dir(config.data.join(&scratch)).await?;
        let test = async {
            let png = engine
                .command(
                    &config.vips,
                    &["black", &source, "16", "16", "--bands", "3"],
                    Some(config.max_output),
                )
                .await?;
            anyhow::ensure!(png.status.success(), "Create startup codec sample");
            for format in Format::ALL {
                if !engine.can_read(format) || format == Format::Psd {
                    continue;
                }
                let candidate = format!("{scratch}/codec-check.{}", format.extension());
                let quality = format.quality().then_some(80);
                if engine
                    .encode(
                        &source,
                        &candidate,
                        format,
                        EncodeOptions {
                            quality,
                            ..Default::default()
                        },
                        None,
                    )
                    .await
                    .is_ok_and(|success| success)
                    && engine
                        .probe(&candidate, false)
                        .await
                        .is_ok_and(|image| image.format == format)
                {
                    engine.write.insert(format);
                }
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let _ = tokio::fs::remove_dir_all(config.data.join(scratch)).await;
        test?;
        Ok(engine)
    }

    pub fn can_read(&self, format: Format) -> bool {
        self.read.contains(&format)
    }
    pub fn can_write(&self, format: Format) -> bool {
        self.write.contains(&format)
    }

    pub async fn probe(&self, relative: &str, input_limit: bool) -> Result<Image, Failure> {
        let meta = tokio::fs::metadata(self.config.data.join(relative))
            .await
            .map_err(|_| Failure("input_unavailable"))?;
        if input_limit && meta.len() > MAX_INPUT {
            return Err(Failure("input_too_large"));
        }
        let bytes = tokio::fs::read(self.config.data.join(relative))
            .await
            .map_err(|_| Failure("input_unavailable"))?;
        let format = identify(&bytes)?;
        if !self.can_read(format) {
            return Err(Failure("unsupported_input_format"));
        }
        self.header(relative, format).await
    }

    async fn header(&self, relative: &str, format: Format) -> Result<Image, Failure> {
        let output = self
            .command(&self.config.vipsheader, &["-a", relative], None)
            .await
            .map_err(|_| Failure("input_probe_failed"))?;
        if !output.status.success() {
            return Err(Failure("invalid_image"));
        }
        let fields = String::from_utf8_lossy(&output.stdout);
        let get = |key: &str| {
            fields.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                (name == key).then(|| value.trim())
            })
        };
        let number = |key: &str| get(key).and_then(|value| value.parse::<u32>().ok());
        if get("vips-loader") != Some(format.read_op()) {
            return Err(Failure("unsupported_input_format"));
        }
        // The JP2 loader reports resolution levels as pages. The container check
        // separately requires a single codestream for a JP2 file.
        if format != Format::Jp2 && number("n-pages").unwrap_or(1) > 1 {
            return Err(Failure("multi_frame_or_page"));
        }
        let (mut width, mut height, bands) = (
            number("width").ok_or(Failure("invalid_image"))?,
            number("height").ok_or(Failure("invalid_image"))?,
            number("bands").ok_or(Failure("invalid_image"))?,
        );
        if matches!(number("orientation"), Some(5..=8)) {
            std::mem::swap(&mut width, &mut height);
        }
        let bytes_per_sample = match get("format") {
            Some("uchar" | "char") => 1,
            Some("ushort" | "short") => 2,
            Some("uint" | "int" | "float") => 4,
            Some("double" | "complex") => 8,
            Some("dpcomplex") => 16,
            _ => return Err(Failure("invalid_image")),
        };
        let image = Image {
            format,
            width,
            height,
            bands,
            bytes_per_sample,
        };
        if width == 0 || height == 0 || bands == 0 || bands > 24 {
            return Err(Failure("invalid_image"));
        }
        if image.pixels() > self.config.max_pixels
            || image.estimated_memory() > self.config.working_memory
        {
            return Err(Failure("image_exceeds_processing_budget"));
        }
        Ok(image)
    }

    pub async fn convert(&self, job: &Job, candidate: &str) -> Result<Blob, Failure> {
        let format = job.options.format;
        let target = job.options.compression.max_bytes;
        let quality = job.options.compression.quality;
        let format_limit = if format == Format::Webp {
            16_383
        } else {
            u32::MAX
        };
        let block_limit = job.options.compression.max_32px_blocks;
        let source = &job.input().image;
        let longest = source.width.max(source.height);
        let bound = block_limit.map_or(longest.min(format_limit), |blocks| {
            longest_edge_for_blocks(source.width, source.height, format_limit, blocks)
        });
        let bound = bound.min(job.options.compression.max_edge.unwrap_or(u32::MAX));
        let scale = (bound < longest).then_some(bound);
        if target.is_none()
            && scale.is_some()
            && block_limit.is_none()
            && job.options.compression.max_edge.is_none()
        {
            return Err(Failure("output_dimensions_unsupported"));
        }
        if self
            .try_size(job, candidate, quality, target, scale)
            .await?
        {
            return self.checked_output(candidate, format, block_limit).await;
        }
        if target.is_some() {
            let mut smaller = reduce(bound);
            let attempts = if scale.is_some() { 8 } else { 9 };
            for _ in 0..attempts {
                if self
                    .try_size(job, candidate, None, target, Some(smaller))
                    .await?
                {
                    return self.checked_output(candidate, format, block_limit).await;
                }
                if smaller == 1 {
                    break;
                }
                smaller = reduce(smaller);
            }
            return Err(Failure("target_search_exhausted"));
        }
        Err(Failure("encoding_failed_or_output_limit"))
    }

    async fn checked_output(
        &self,
        candidate: &str,
        format: Format,
        max_blocks: Option<u32>,
    ) -> Result<Blob, Failure> {
        let output = self.output(candidate, format).await?;
        if max_blocks
            .is_some_and(|limit| blocks(output.image.width, output.image.height) > u64::from(limit))
        {
            return Err(Failure("output_dimensions_unsupported"));
        }
        Ok(output)
    }

    async fn try_size(
        &self,
        job: &Job,
        candidate: &str,
        quality: Option<u8>,
        target: Option<u64>,
        scale: Option<u32>,
    ) -> Result<bool, Failure> {
        let format = job.options.format;
        let source = &job.input().relative;
        let cap = target.unwrap_or(self.config.max_output);
        let mut encodes = Vec::new();
        if let Some(first) = job.options.compression.first_quality {
            encodes.push((Some(first), None));
            if first > 68 {
                encodes.push((Some(68), None));
            }
        }
        if format == Format::Webp && self.native_webp_target && target.is_some() {
            encodes.push((None, target));
        }
        if target.is_some() && format.quality() {
            encodes.extend(
                [90, 75, 55, 35, 15, 1]
                    .into_iter()
                    .filter(|&q| Some(q) != job.options.compression.first_quality)
                    .map(|q| (Some(q), None)),
            );
        } else {
            encodes.push((quality, None));
        }
        for (quality, native) in encodes {
            match tokio::fs::remove_file(self.config.data.join(candidate)).await {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(Failure("storage_unavailable")),
            }
            if self
                .encode(
                    source,
                    candidate,
                    format,
                    EncodeOptions {
                        quality,
                        target: native,
                        fast_webp: job.options.compression.first_quality.is_some(),
                    },
                    scale,
                )
                .await?
                && tokio::fs::metadata(self.config.data.join(candidate))
                    .await
                    .is_ok_and(|metadata| metadata.len() > 0 && metadata.len() <= cap)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn encode(
        &self,
        source: &str,
        candidate: &str,
        format: Format,
        encoding: EncodeOptions,
        scale: Option<u32>,
    ) -> Result<bool, Failure> {
        let mut options = vec!["keep=none".to_owned()];
        if encoding.fast_webp && format == Format::Webp {
            options.push("effort=2".into());
        }
        if let Some(value) = encoding.quality {
            options.push(format!("Q={value}"));
        }
        if let Some(value) = encoding.target {
            options.push(format!("target_size={value}"));
            options.push("passes=5".into());
        }
        if format == Format::Png {
            options.push("compression=6".into());
        }
        if format == Format::Tiff {
            options.push("compression=deflate".into());
        }
        let output = format!("{candidate}[{}]", options.join(","));
        let bound;
        let args = if let Some(value) = scale {
            bound = value.to_string();
            vec![
                "thumbnail",
                source,
                &output,
                &bound,
                "--height",
                &bound,
                "--size",
                "down",
            ]
        } else {
            vec!["autorot", source, &output]
        };
        let output = self
            .command(&self.config.vips, &args, Some(self.config.max_output))
            .await
            .map_err(|error| {
                if error.is::<tokio::time::error::Elapsed>() {
                    Failure("processing_timeout")
                } else {
                    Failure("worker_interrupted")
                }
            })?;
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            if output
                .status
                .signal()
                .is_some_and(|signal| signal != libc::SIGXFSZ)
            {
                return Err(Failure("worker_interrupted"));
            }
        }
        Ok(output.status.success())
    }

    async fn output(&self, relative: &str, format: Format) -> Result<Blob, Failure> {
        let image = self
            .header(relative, format)
            .await
            .map_err(|_| Failure("encoding_failed"))?;
        let (bytes, digest) = digest_file(&self.config.data.join(relative))
            .await
            .map_err(|_| Failure("storage_unavailable"))?;
        Ok(Blob {
            relative: relative.to_owned(),
            bytes,
            digest,
            image,
        })
    }

    async fn command(&self, exe: &Path, args: &[&str], limit: Option<u64>) -> Result<Output> {
        let mut command = Command::new(exe);
        command
            .current_dir(&self.config.data)
            .args(args)
            .env("VIPS_CONCURRENCY", self.config.vips_threads.to_string())
            .env("OMP_NUM_THREADS", "1")
            .env("TMPDIR", self.config.data.join("scratch"))
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            #[cfg(target_os = "linux")]
            let parent = std::process::id() as libc::pid_t;
            // This hook is restricted to system calls before exec.
            unsafe {
                command.pre_exec(move || {
                    #[cfg(target_os = "linux")]
                    {
                        if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                        if libc::getppid() != parent {
                            return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
                        }
                    }
                    if let Some(size) = limit {
                        let limit = libc::rlimit {
                            rlim_cur: size as libc::rlim_t,
                            rlim_max: size as libc::rlim_t,
                        };
                        if libc::setrlimit(libc::RLIMIT_FSIZE, &limit) != 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                    }
                    Ok(())
                });
            }
        }
        Ok(timeout(
            Duration::from_secs(self.config.run_seconds.min(30)),
            command.output(),
        )
        .await??)
    }
}

pub async fn digest_file(path: &Path) -> std::io::Result<(u64, String)> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut length = 0;
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        length += read as u64;
        hasher.update(&buffer[..read]);
    }
    Ok((length, format!("{:x}", hasher.finalize())))
}

pub async fn persist(root: &Path, old: &str, new: &str) -> Result<()> {
    let from = root.join(old);
    let to = root.join(new);
    tokio::task::spawn_blocking(move || {
        let old_parent = from.parent().context("Get staging directory")?;
        let new_parent = to.parent().context("Get destination directory")?;
        std::fs::create_dir_all(new_parent)?;
        std::fs::File::open(&from)?.sync_all()?;
        std::fs::rename(&from, &to)?;
        std::fs::File::open(old_parent)?.sync_all()?;
        std::fs::File::open(new_parent)?.sync_all()?;
        if let Some(parent) = new_parent.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    })
    .await?
}

pub struct Staged {
    file: Option<PathBuf>,
}

impl Staged {
    pub fn new(path: PathBuf) -> Self {
        Self { file: Some(path) }
    }
    pub fn committed(&mut self) {
        self.file = None;
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if let Some(path) = &self.file {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn identify(bytes: &[u8]) -> Result<Format, Failure> {
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Err(Failure("unsupported_input_format"));
    }
    if bytes.starts_with(b"\xff\xd8\xff") {
        return Ok(Format::Jpeg);
    }
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        check_chunks(&bytes[8..], false)?;
        return Ok(Format::Png);
    }
    if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        check_chunks(&bytes[12..], true)?;
        return Ok(Format::Webp);
    }
    if bytes.get(4..8) == Some(b"ftyp") {
        let length = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        let brands = bytes
            .get(8..length.min(256))
            .ok_or(Failure("invalid_image"))?
            .as_chunks::<4>()
            .0
            .iter()
            .enumerate()
            .filter_map(|(position, brand)| (position != 1).then_some(brand));
        let brands: Vec<_> = brands.collect();
        if brands
            .iter()
            .any(|value| matches!(*value, b"avis" | b"msf1" | b"hevc" | b"hevx"))
        {
            return Err(Failure("multi_frame_or_page"));
        }
        if brands.contains(&b"avif") {
            return Ok(Format::Avif);
        }
        if brands
            .iter()
            .any(|value| matches!(*value, b"heic" | b"heix"))
        {
            return Ok(Format::Heic);
        }
    }
    if [b"II*\0", b"MM\0*", b"II+\0", b"MM\0+"]
        .iter()
        .any(|magic| bytes.starts_with(*magic))
    {
        return Ok(Format::Tiff);
    }
    if bytes.starts_with(b"BM") {
        return Ok(Format::Bmp);
    }
    if bytes.starts_with(b"\0\0\x01\0") {
        let count = bytes.get(4..6).ok_or(Failure("invalid_image"))?;
        if u16::from_le_bytes(count.try_into().unwrap()) > 1 {
            return Err(Failure("multi_frame_or_page"));
        }
        return Ok(Format::Ico);
    }
    if bytes.starts_with(b"\xff\x4f\xff\x51") {
        return Ok(Format::Jp2);
    }
    if bytes.starts_with(b"\0\0\0\x0cjP  \r\n\x87\n") {
        check_jp2(&bytes[12..])?;
        return Ok(Format::Jp2);
    }
    if bytes.starts_with(b"\xff\x0a") || bytes.starts_with(b"\0\0\0\x0cJXL \r\n\x87\n") {
        return Ok(Format::Jxl);
    }
    if bytes.starts_with(b"8BPS") {
        return Ok(Format::Psd);
    }
    Err(Failure("unsupported_input_format"))
}

fn check_jp2(mut bytes: &[u8]) -> Result<(), Failure> {
    let mut file_type = false;
    let mut codestreams = 0;
    while !bytes.is_empty() {
        let header = bytes.get(..8).ok_or(Failure("invalid_image"))?;
        let marker = &header[4..];
        let length = u32::from_be_bytes(header[..4].try_into().unwrap());
        let (header_len, length) = match length {
            0 => (8, bytes.len()),
            1 => {
                let extended = bytes.get(8..16).ok_or(Failure("invalid_image"))?;
                let length = usize::try_from(u64::from_be_bytes(extended.try_into().unwrap()))
                    .map_err(|_| Failure("invalid_image"))?;
                (16, length)
            }
            length => (8, length as usize),
        };
        let body = bytes
            .get(header_len..length)
            .ok_or(Failure("invalid_image"))?;
        match marker {
            b"ftyp" => {
                if body.get(..4) != Some(b"jp2 ") {
                    return Err(Failure("unsupported_input_format"));
                }
                file_type = true;
            }
            b"jp2c" => {
                codestreams += 1;
                if codestreams > 1 {
                    return Err(Failure("multi_frame_or_page"));
                }
            }
            _ => {}
        }
        bytes = &bytes[length..];
    }
    if file_type && codestreams == 1 {
        Ok(())
    } else {
        Err(Failure("invalid_image"))
    }
}

fn check_chunks(mut bytes: &[u8], webp: bool) -> Result<(), Failure> {
    let mut frames = 0;
    while bytes.len() >= 8 {
        let (name, size) = if webp {
            (
                &bytes[..4],
                u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize,
            )
        } else {
            (
                &bytes[4..8],
                u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize,
            )
        };
        let body = bytes.get(8..8 + size).ok_or(Failure("invalid_image"))?;
        if name == b"ANIM" && webp {
            return Err(Failure("multi_frame_or_page"));
        }
        if (webp && name == b"ANMF") || (!webp && name == b"fcTL") {
            frames += 1;
        }
        if frames > 1 {
            return Err(Failure("multi_frame_or_page"));
        }
        if !webp && name == b"acTL" {
            let count = body.get(..4).ok_or(Failure("invalid_image"))?;
            if u32::from_be_bytes(count.try_into().unwrap()) > 1 {
                return Err(Failure("multi_frame_or_page"));
            }
        }
        if !webp && name == b"IEND" {
            return if size == 0 && bytes.len() >= 12 {
                Ok(())
            } else {
                Err(Failure("invalid_image"))
            };
        }
        bytes = bytes
            .get((8 + size + if webp { size % 2 } else { 4 })..)
            .ok_or(Failure("invalid_image"))?;
    }
    if webp && bytes.is_empty() {
        Ok(())
    } else {
        Err(Failure("invalid_image"))
    }
}

fn blocks(width: u32, height: u32) -> u64 {
    u64::from(width.div_ceil(32)) * u64::from(height.div_ceil(32))
}

fn longest_edge_for_blocks(width: u32, height: u32, maximum: u32, limit: u32) -> u32 {
    let longest = width.max(height);
    let shortest = width.min(height);
    let (mut low, mut high) = (1, longest.min(maximum));
    while low < high {
        let edge = low + (high - low).div_ceil(2);
        // Round up so the predicted footprint also bounds the rounded libvips output.
        let short = (u64::from(edge) * u64::from(shortest)).div_ceil(u64::from(longest)) as u32;
        if blocks(edge, short) <= u64::from(limit) {
            low = edge;
        } else {
            high = edge - 1;
        }
    }
    low
}

fn reduce(edge: u32) -> u32 {
    (u64::from(edge) * 72 / 100).max(1) as u32
}

#[cfg(test)]
mod output_dimensions_tests {
    use super::*;

    #[test]
    fn preserves_the_largest_edge_that_fits_the_block_budget() {
        assert_eq!(longest_edge_for_blocks(3840, 2160, 16383, 10000), 3840);
        assert_eq!(longest_edge_for_blocks(6000, 6000, 16383, 10000), 3200);
        assert_eq!(longest_edge_for_blocks(500, 10000, 16383, 10000), 10000);
        assert_eq!(longest_edge_for_blocks(10000, 500, 16383, 10000), 10000);
        assert_eq!(longest_edge_for_blocks(4000, 4000, 16383, 1), 32);
    }
}
