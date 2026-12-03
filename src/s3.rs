//! A read-only S3 client: just enough SigV4 to HEAD and GET originals.

use crate::model::S3;
use anyhow::{Context, Result};
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::{Method, RequestBuilder, StatusCode, Url};
use sha2::{Digest, Sha256};
use std::{fmt::Write, time::Duration};

const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

pub struct Client {
    http: reqwest::Client,
    config: S3,
}

#[derive(Debug)]
pub struct Head {
    pub bytes: u64,
    pub etag: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    NotFound,
    Denied,
    /// The object no longer matches the ETag seen at submission.
    Changed,
    Unavailable,
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound => "source_not_found",
            Self::Denied => "source_access_denied",
            Self::Changed => "source_changed",
            Self::Unavailable => "source_unavailable",
        }
    }

    fn from_status(status: StatusCode) -> Self {
        match status {
            StatusCode::NOT_FOUND => Self::NotFound,
            StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => Self::Denied,
            StatusCode::PRECONDITION_FAILED => Self::Changed,
            _ => Self::Unavailable,
        }
    }
}

impl Client {
    pub fn new(config: S3) -> Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(20))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("Build the S3 HTTP client")?;
        Ok(Self { http, config })
    }

    pub async fn head(&self, bucket: &str, key: &str) -> Result<Head, Error> {
        let response = self
            .request(Method::HEAD, bucket, key)?
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|_| Error::Unavailable)?;
        if !response.status().is_success() {
            return Err(Error::from_status(response.status()));
        }
        let headers = response.headers();
        let bytes = headers
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse().ok())
            .ok_or(Error::Unavailable)?;
        let etag = headers
            .get(reqwest::header::ETAG)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .ok_or(Error::Unavailable)?
            .to_owned();
        Ok(Head { bytes, etag })
    }

    /// Start a GET that only succeeds while the object still has `etag`.
    pub async fn get(
        &self,
        bucket: &str,
        key: &str,
        etag: &str,
    ) -> Result<reqwest::Response, Error> {
        let response = self
            .request(Method::GET, bucket, key)?
            .header(reqwest::header::IF_MATCH, etag)
            .send()
            .await
            .map_err(|_| Error::Unavailable)?;
        if !response.status().is_success() {
            return Err(Error::from_status(response.status()));
        }
        Ok(response)
    }

    fn request(&self, method: Method, bucket: &str, key: &str) -> Result<RequestBuilder, Error> {
        let path = if self.config.path_style {
            format!("/{bucket}/{}", encode_key(key))
        } else {
            format!("/{}", encode_key(key))
        };
        let mut url = Url::parse(&self.config.endpoint).map_err(|_| Error::Unavailable)?;
        if !self.config.path_style {
            let host = format!("{bucket}.{}", url.host_str().unwrap_or_default());
            url.set_host(Some(&host)).map_err(|_| Error::Unavailable)?;
        }
        url.set_path(&path);
        let host = match url.port() {
            Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
            None => url.host_str().unwrap_or_default().to_owned(),
        };
        let now = Utc::now();
        let stamp = now.format("%Y%m%dT%H%M%SZ").to_string();
        let day = &stamp[..8];
        let canonical = format!(
            "{method}\n{path}\n\nhost:{host}\nx-amz-content-sha256:{EMPTY_SHA256}\nx-amz-date:{stamp}\n\nhost;x-amz-content-sha256;x-amz-date\n{EMPTY_SHA256}"
        );
        let scope = format!("{day}/{}/s3/aws4_request", self.config.region);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            hex(&Sha256::digest(canonical.as_bytes()))
        );
        let mut signing = hmac(
            format!("AWS4{}", self.config.secret_access_key).as_bytes(),
            day.as_bytes(),
        );
        for part in [self.config.region.as_str(), "s3", "aws4_request"] {
            signing = hmac(&signing, part.as_bytes());
        }
        let signature = hex(&hmac(&signing, to_sign.as_bytes()));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}",
            self.config.access_key_id
        );
        Ok(self
            .http
            .request(method, url)
            .header("x-amz-date", stamp)
            .header("x-amz-content-sha256", EMPTY_SHA256)
            .header(reqwest::header::AUTHORIZATION, authorization))
    }
}

/// S3 URI-encodes every byte except unreserved characters, keeping `/`.
fn encode_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_keys_like_s3() {
        assert_eq!(
            encode_key("photos/a b+c/é.jpg"),
            "photos/a%20b%2Bc/%C3%A9.jpg"
        );
        assert_eq!(encode_key("~x_y-z.png"), "~x_y-z.png");
    }

    #[test]
    fn signing_key_matches_the_aws_example() {
        // https://docs.aws.amazon.com/general/latest/gr/sigv4-calculate-signature.html
        let mut key = hmac(b"AWS4wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", b"20150830");
        for part in ["us-east-1", "iam", "aws4_request"] {
            key = hmac(&key, part.as_bytes());
        }
        assert_eq!(
            hex(&key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
    }
}
