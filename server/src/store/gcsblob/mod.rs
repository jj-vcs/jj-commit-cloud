// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Google Cloud Storage `BlobStore` implementation (`GcsBlobStore`).
//!
//! # Authority and Crash-Safety Ordering
//! `CompositeStore` uploads immutable content-addressed blobs via `GcsBlobStore::put_blob`
//! before publishing `BlobRecord` rows in `MetadataStore`. Objects use sharded keys
//! (`blobs/<aa>/<bb>/<full_hex>`) and `Cache-Control: private, max-age=31536000, immutable`
//! so private caches avoid origin revalidation without permitting shared proxies to cache
//! authenticated source blobs across callers.
//!
//! # Concurrency and Merge Invariants
//! `put_blob` sets `if_generation_match(0)` on every upload and treats HTTP `412`
//! (`Code::FailedPrecondition`) as idempotent completion to avoid overwrite contention.
//!
//! # Cross-Process and RPC Boundaries
//! Generic over `S: google_cloud_storage::stub::Storage` so production transports and test
//! stubs share request construction, `ReadRange` framing, and status translation. Connects
//! strictly from explicit `GcsConnectConfig` (never reading `STORAGE_EMULATOR_HOST`).
//! Clients configure bounded SDK retries (`NoResourceExhaustedRetryPolicy`) and mid-stream
//! read resumes (`NoResourceExhaustedReadResumePolicy`) that never retry HTTP 429 or
//! `RESOURCE_EXHAUSTED`. Setting `GcsConnectConfig::disable_read_retries` attaches `NeverRetry`
//! per initial read/probe (and `NeverResume` on 1-2 byte probes) so `ReplicatedBlobStore` owns
//! read failover while upload retries and mid-stream resume stay active. Backend auth/IAM
//! failures (401/403/ADC) log server-side and map to sanitized `StoreError::Backend` (`INTERNAL`).

use std::time::Duration;

use google_cloud_auth::credentials::anonymous;
use google_cloud_gax::error::rpc::Code as RpcCode;
use google_cloud_gax::retry_policy::{NeverRetry, RetryPolicy, RetryPolicyExt};
use google_cloud_gax::retry_result::RetryResult;
use google_cloud_gax::retry_state::RetryState;
use google_cloud_storage::builder::storage::ReadObject;
use google_cloud_storage::client::Storage;
use google_cloud_storage::error::{ReadError, WriteError};
use google_cloud_storage::read_resume_policy::{
    NeverResume, ReadResumePolicy, ReadResumePolicyExt, Recommended as RecommendedReadResume,
    ResumeQuery, ResumeResult,
};
use google_cloud_storage::retry_policy::RetryableErrors;
use google_cloud_storage::stub::{DefaultStorage, Storage as StorageStub};

use super::{StoreError, StoreResult};

mod streaming;
#[cfg(test)]
mod tests;

pub const IMMUTABLE_CACHE_CONTROL: &str = "private, max-age=31536000, immutable";
const MAX_EMULATOR_RESPONSE_BYTES: u64 = 64 * 1024;
const STANDALONE_SDK_RETRY_TIME_LIMIT: Duration = Duration::from_secs(300);
/// Upper bound on mid-stream download resume attempts per object read (`attempt_count < 5`,
/// allowing up to 4 mid-stream reconnects before exhausting).
const MAX_READ_RESUME_ATTEMPTS: u32 = 5;

fn is_resource_exhausted(err: &google_cloud_gax::error::Error) -> bool {
    err.http_status_code() == Some(429)
        || err
            .status()
            .is_some_and(|s| s.code == RpcCode::ResourceExhausted)
}

/// Cloud Storage retry policy matching `RetryableErrors` while failing HTTP 429 and gRPC
/// `RESOURCE_EXHAUSTED` immediately as permanent errors so quota rejections are never retried.
#[derive(Clone, Debug)]
struct NoResourceExhaustedRetryPolicy;

impl RetryPolicy for NoResourceExhaustedRetryPolicy {
    fn on_error(&self, state: &RetryState, error: google_cloud_gax::error::Error) -> RetryResult {
        if is_resource_exhausted(&error) {
            return RetryResult::Permanent(error);
        }
        RetryableErrors.on_error(state, error)
    }
}

/// Cloud Storage read-resume policy matching `Recommended` while refusing mid-stream resumes
/// after HTTP 429 or gRPC `RESOURCE_EXHAUSTED`.
#[derive(Clone, Debug)]
struct NoResourceExhaustedReadResumePolicy;

impl ReadResumePolicy for NoResourceExhaustedReadResumePolicy {
    fn on_error(
        &self,
        status: &ResumeQuery,
        error: google_cloud_gax::error::Error,
    ) -> ResumeResult {
        if is_resource_exhausted(&error) {
            return ResumeResult::Permanent(error);
        }
        RecommendedReadResume.on_error(status, error)
    }
}

#[derive(Clone, Debug, Default)]
pub struct GcsConnectConfig {
    /// Bucket identifier (`my-bucket`, `gs://my-bucket`, or `projects/_/buckets/my-bucket`).
    pub bucket: String,
    /// Optional custom Cloud Storage endpoint (e.g. local emulator or VPC-SC endpoint).
    pub endpoint: Option<String>,
    /// Enable Cloud Storage emulator mode: permits plaintext `http://` endpoints on non-loopback
    /// hosts (for example a containerized emulator passed at the CLI boundary) and, when
    /// `endpoint` resolves to plaintext `http://`, auto-creates the configured bucket over
    /// HTTP/1.0 during `connect`.
    pub emulator: bool,
    /// Disable inner Cloud Storage SDK retries on initial read and probe requests so an outer
    /// coordinator (such as `ReplicatedBlobStore`) remains the sole read-failover and
    /// visibility-retry owner, while preserving SDK retries on idempotent uploads and
    /// mid-stream download resume.
    pub disable_read_retries: bool,
}

impl GcsConnectConfig {
    /// Validates bucket naming and endpoint syntax/TLS policy without opening network connections.
    pub fn validate(&self) -> StoreResult<()> {
        let _ = resolve_gcs_connect_config(self)?;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct GcsBlobStore<S = DefaultStorage>
where
    S: StorageStub + 'static,
{
    client: Storage<S>,
    bucket_resource: String,
    location_uri: String,
    disable_read_retries: bool,
}

impl GcsBlobStore<DefaultStorage> {
    pub async fn connect(config: &GcsConnectConfig) -> StoreResult<Self> {
        let resolved = resolve_gcs_connect_config(config)?;
        // Keep bounded retries on the client for idempotent uploads (`if_generation_match(0)`)
        // and bounded mid-stream download resume for active streams. When
        // `disable_read_retries` is set, individual read/probe requests override their retry
        // policy with `NeverRetry` so initial read failures hand off immediately to
        // `ReplicatedBlobStore`.
        let mut builder = Storage::builder()
            .with_retry_policy(
                NoResourceExhaustedRetryPolicy.with_time_limit(STANDALONE_SDK_RETRY_TIME_LIMIT),
            )
            .with_read_resume_policy(
                NoResourceExhaustedReadResumePolicy.with_attempt_limit(MAX_READ_RESUME_ATTEMPTS),
            );

        if let Some(parsed) = resolved.endpoint {
            if parsed.is_http {
                if config.emulator {
                    let bucket_id = resolved
                        .location_uri
                        .strip_prefix("gs://")
                        .unwrap_or(&config.bucket);
                    ensure_emulator_bucket_http10(
                        &parsed.connect_addr,
                        &parsed.host_header,
                        bucket_id,
                    )
                    .await?;
                }
                builder = builder.with_credentials(anonymous::Builder::new().build());
            }
            builder = builder.with_endpoint(parsed.url);
        }

        let client = builder.build().await.map_err(|e| {
            StoreError::Unavailable(format!(
                "failed to initialize Cloud Storage client for {}: {e}",
                resolved.location_uri
            ))
        })?;

        Ok(Self {
            client,
            bucket_resource: resolved.bucket_resource,
            location_uri: resolved.location_uri,
            disable_read_retries: config.disable_read_retries,
        })
    }
}

impl<S> GcsBlobStore<S>
where
    S: StorageStub + 'static,
{
    pub fn from_storage(bucket: &str, client: Storage<S>) -> StoreResult<Self> {
        let (bucket_resource, location_uri) = normalize_bucket_identifiers(bucket)?;
        Ok(Self {
            client,
            bucket_resource,
            location_uri,
            disable_read_retries: false,
        })
    }

    /// Overrides whether initial read and probe requests bypass client-level SDK retries.
    pub fn with_disable_read_retries(mut self, disable_read_retries: bool) -> Self {
        self.disable_read_retries = disable_read_retries;
        self
    }

    /// Builds a data-read request. When `disable_read_retries` is enabled, disables retries on
    /// the initial open (`NeverRetry`) while leaving the client's `NoResourceExhaustedReadResumePolicy`
    /// active so mid-stream disconnects after bytes begin arriving still resume.
    pub(super) fn read_object_request(&self, key: impl Into<String>) -> ReadObject<S> {
        let req = self.client.read_object(&self.bucket_resource, key);
        if self.disable_read_retries {
            req.with_retry_policy(NeverRetry)
        } else {
            req
        }
    }

    /// Builds a 1-2 byte existence or EOF probe request. Disables both initial retries and
    /// mid-stream resume when `disable_read_retries` is enabled so `ReplicatedBlobStore` owns
    /// probe failover immediately.
    pub(super) fn probe_object_request(&self, key: impl Into<String>) -> ReadObject<S> {
        let req = self.read_object_request(key);
        if self.disable_read_retries {
            req.with_read_resume_policy(NeverResume)
        } else {
            req
        }
    }

    pub fn object_key(blob_id: &[u8]) -> StoreResult<String> {
        if blob_id.is_empty() || blob_id.len() > 64 {
            return Err(StoreError::InvalidArgument(
                "blob_id must be between 1 and 64 bytes".to_string(),
            ));
        }
        let hex_id = hex::encode(blob_id);
        let prefix_a = hex_id.get(0..2).unwrap_or("00");
        let prefix_b = hex_id.get(2..4).unwrap_or("00");
        Ok(format!("blobs/{prefix_a}/{prefix_b}/{hex_id}"))
    }
}

pub fn normalize_bucket_identifiers(raw_bucket: &str) -> StoreResult<(String, String)> {
    if raw_bucket.bytes().any(|b| b.is_ascii_control()) {
        return Err(StoreError::InvalidArgument(format!(
            "Cloud Storage bucket identifier {raw_bucket:?} contains control characters"
        )));
    }
    let trimmed = raw_bucket.trim();
    let trimmed = trimmed.strip_suffix('/').unwrap_or(trimmed);
    let bucket_id = if let Some(rest) = trimmed.strip_prefix("gs://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("projects/_/buckets/") {
        rest
    } else {
        trimmed
    };

    let bytes = bucket_id.as_bytes();
    let valid_len = (3..=222).contains(&bytes.len());
    let valid_chars = bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.'));
    let valid_edges = bytes
        .first()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && bytes
            .last()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    let no_double_dot = !bucket_id.contains("..");

    if !valid_len || !valid_chars || !valid_edges || !no_double_dot {
        return Err(StoreError::InvalidArgument(format!(
            "invalid Cloud Storage bucket identifier '{raw_bucket}'"
        )));
    }

    Ok((
        format!("projects/_/buckets/{bucket_id}"),
        format!("gs://{bucket_id}"),
    ))
}

const EMULATOR_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(3);

fn is_http1_prefix(buf: &[u8]) -> bool {
    !buf.is_empty() && (b"HTTP/1.".starts_with(buf) || buf.starts_with(b"HTTP/1."))
}

fn has_complete_http_head(buf: &[u8]) -> bool {
    buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.windows(2).any(|w| w == b"\n\n")
}

fn parse_http_status_code(raw: &[u8]) -> Option<u16> {
    let line_end = raw.iter().position(|&b| b == b'\n')?;
    let line = &raw[..line_end];
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    if line.len() < 12
        || !line.starts_with(b"HTTP/1.")
        || !line[7].is_ascii_digit()
        || line[8] != b' '
    {
        return None;
    }
    if line.len() > 12 && line[12] != b' ' {
        return None;
    }
    let digits = &line[9..12];
    if !digits.iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let code = u16::from(digits[0] - b'0') * 100
        + u16::from(digits[1] - b'0') * 10
        + u16::from(digits[2] - b'0');
    (100..=599).contains(&code).then_some(code)
}

async fn ensure_emulator_bucket_http10(
    connect_addr: &str,
    host_header: &str,
    bucket_id: &str,
) -> StoreResult<()> {
    ensure_emulator_bucket_http10_with_timing(
        connect_addr,
        host_header,
        bucket_id,
        Duration::from_secs(15),
        Duration::from_millis(150),
    )
    .await
}

async fn ensure_emulator_bucket_http10_with_timing(
    connect_addr: &str,
    host_header: &str,
    bucket_id: &str,
    total_timeout: Duration,
    retry_delay: Duration,
) -> StoreResult<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let payload = serde_json::json!({ "name": bucket_id }).to_string();
    let req = format!(
        "POST /storage/v1/b?project=local-project HTTP/1.0\r\nHost: {host_header}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
        payload.len()
    );
    let deadline = tokio::time::Instant::now() + total_timeout;
    let mut last_err: Option<StoreError> = None;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let attempt_timeout = remaining.min(EMULATOR_ATTEMPT_TIMEOUT);
        let attempt = tokio::time::timeout(attempt_timeout, async {
            let mut stream = tokio::net::TcpStream::connect(connect_addr).await?;
            stream.write_all(req.as_bytes()).await?;
            let mut buf = Vec::new();
            stream
                .take(MAX_EMULATOR_RESPONSE_BYTES)
                .read_to_end(&mut buf)
                .await?;
            if buf.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "empty HTTP response from Cloud Storage emulator",
                ));
            }
            if buf.len() < MAX_EMULATOR_RESPONSE_BYTES as usize {
                if !buf.contains(&b'\n') {
                    if is_http1_prefix(&buf) {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "truncated HTTP status line from Cloud Storage emulator",
                        ));
                    }
                } else if parse_http_status_code(&buf).is_some() && !has_complete_http_head(&buf) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "truncated HTTP response headers from Cloud Storage emulator",
                    ));
                }
            }
            Ok::<Vec<u8>, std::io::Error>(buf)
        })
        .await;

        let retryable_err = match attempt {
            Ok(Ok(buf)) => match parse_http_status_code(&buf) {
                Some(code) if (200..300).contains(&code) || code == 409 => return Ok(()),
                Some(code) => {
                    let err = StoreError::Unavailable(format!(
                        "Cloud Storage emulator {connect_addr} rejected bucket '{bucket_id}' creation (HTTP {code})"
                    ));
                    if (500..=599).contains(&code) {
                        err
                    } else {
                        return Err(err);
                    }
                }
                None => {
                    return Err(StoreError::Unavailable(format!(
                        "Cloud Storage emulator {connect_addr} returned malformed HTTP response while initializing bucket '{bucket_id}'"
                    )));
                }
            },
            Ok(Err(e)) => StoreError::Unavailable(format!(
                "failed talking to Cloud Storage emulator {connect_addr}: {e}"
            )),
            Err(_) if attempt_timeout < EMULATOR_ATTEMPT_TIMEOUT => {
                last_err.take().unwrap_or_else(|| {
                    StoreError::Unavailable(format!(
                        "timed out initializing bucket '{bucket_id}' on Cloud Storage emulator {connect_addr}"
                    ))
                })
            }
            Err(_) => StoreError::Unavailable(format!(
                "timed out initializing bucket '{bucket_id}' on Cloud Storage emulator {connect_addr}"
            )),
        };

        let now = tokio::time::Instant::now();
        if now
            .checked_add(retry_delay)
            .is_none_or(|next| next >= deadline)
        {
            return Err(retryable_err);
        }
        tokio::time::sleep(retry_delay).await;
        if tokio::time::Instant::now() >= deadline {
            return Err(retryable_err);
        }
        last_err = Some(retryable_err);
    }
}

fn is_precondition_failed(err: &google_cloud_gax::error::Error) -> bool {
    err.http_status_code().is_some_and(|code| code == 412)
        || err
            .status()
            .is_some_and(|s| s.code == RpcCode::FailedPrecondition)
}

fn is_not_found(err: &google_cloud_gax::error::Error) -> bool {
    err.http_status_code().is_some_and(|code| code == 404)
        || err.status().is_some_and(|s| s.code == RpcCode::NotFound)
}

fn is_out_of_range(err: &google_cloud_gax::error::Error) -> bool {
    err.http_status_code().is_some_and(|code| code == 416)
        || err.status().is_some_and(|s| s.code == RpcCode::OutOfRange)
}

fn parse_content_range_total(err: &google_cloud_gax::error::Error) -> Option<u64> {
    let value = err
        .http_headers()?
        .get("content-range")?
        .to_str()
        .ok()?
        .trim();
    let (_, total_str) = value.rsplit_once('/')?;
    total_str.trim().parse::<u64>().ok()
}

fn is_checksum_mismatch(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = err.source();
    while let Some(source) = current {
        if matches!(
            source.downcast_ref::<ReadError>(),
            Some(ReadError::ChecksumMismatch(_))
        ) || matches!(
            source.downcast_ref::<WriteError>(),
            Some(WriteError::ChecksumMismatch { .. })
        ) {
            return true;
        }
        current = source.source();
    }
    false
}

const BACKEND_AUTH_ERROR_MSG: &str = "object store backend authentication or authorization failed";

fn map_backend_auth_err(err: &google_cloud_gax::error::Error) -> StoreError {
    tracing::error!("Cloud Storage backend authentication or authorization failed: {err}");
    StoreError::Backend(BACKEND_AUTH_ERROR_MSG.to_string())
}

fn map_gcs_err(err: google_cloud_gax::error::Error) -> StoreError {
    if is_checksum_mismatch(&err) {
        return StoreError::Corruption(format!("Cloud Storage checksum mismatch: {err}"));
    }
    if is_out_of_range(&err) {
        tracing::warn!(error = %err, "Cloud Storage rejected request with out-of-range");
        return StoreError::OutOfRange("requested range out of bounds in object store".to_string());
    }
    if err.is_authentication() {
        return map_backend_auth_err(&err);
    }
    if err.is_timeout() && crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero())
    {
        return StoreError::DeadlineExceeded(err.to_string());
    }
    if err.is_connect() || err.is_timeout() || err.is_io() || err.is_exhausted() {
        return StoreError::Unavailable(err.to_string());
    }
    if let Some(status) = err.status() {
        match status.code {
            RpcCode::InvalidArgument => {
                tracing::warn!(error = %err, "Cloud Storage rejected request with INVALID_ARGUMENT");
                return StoreError::InvalidArgument(
                    "invalid request argument rejected by object store".to_string(),
                );
            }
            RpcCode::ResourceExhausted => return StoreError::ResourceExhausted(err.to_string()),
            RpcCode::Unauthenticated | RpcCode::PermissionDenied => {
                return map_backend_auth_err(&err);
            }
            RpcCode::DeadlineExceeded
                if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) =>
            {
                return StoreError::DeadlineExceeded(err.to_string());
            }
            RpcCode::Unavailable | RpcCode::DeadlineExceeded => {
                return StoreError::Unavailable(err.to_string());
            }
            _ => {}
        }
    }
    if let Some(code) = err.http_status_code() {
        match code {
            400 => {
                tracing::warn!(error = %err, "Cloud Storage rejected request with HTTP 400");
                return StoreError::InvalidArgument(
                    "invalid request argument rejected by object store".to_string(),
                );
            }
            401 | 403 => return map_backend_auth_err(&err),
            408 | 500 | 502..=504 => return StoreError::Unavailable(err.to_string()),
            429 => return StoreError::ResourceExhausted(err.to_string()),
            _ => {}
        }
    }
    StoreError::Backend(format!("Cloud Storage error: {err}"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedAuthority {
    host: String,
    port: Option<u16>,
    is_ipv6: bool,
}

impl ParsedAuthority {
    fn host_header(&self) -> String {
        match (self.is_ipv6, self.port) {
            (true, Some(p)) => format!("[{}]:{p}", self.host),
            (true, None) => format!("[{}]", self.host),
            (false, Some(p)) => format!("{}:{p}", self.host),
            (false, None) => self.host.clone(),
        }
    }

    fn connect_addr(&self, default_port: u16) -> String {
        let port = self.port.unwrap_or(default_port);
        if self.is_ipv6 {
            format!("[{}]:{port}", self.host)
        } else {
            format!("{}:{port}", self.host)
        }
    }

    fn is_loopback(&self) -> bool {
        if self.host.eq_ignore_ascii_case("localhost") {
            return true;
        }
        self.host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedGcsEndpoint {
    url: String,
    is_http: bool,
    host_header: String,
    connect_addr: String,
}

fn parse_port(port_str: &str, raw: &str) -> StoreResult<u16> {
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StoreError::InvalidArgument(format!(
            "invalid port in Cloud Storage endpoint '{raw}'"
        )));
    }
    let port = port_str.parse::<u16>().map_err(|_| {
        StoreError::InvalidArgument(format!("invalid port in Cloud Storage endpoint '{raw}'"))
    })?;
    if port == 0 {
        return Err(StoreError::InvalidArgument(format!(
            "port cannot be 0 in Cloud Storage endpoint '{raw}'"
        )));
    }
    Ok(port)
}

fn is_valid_hostname(host: &str) -> bool {
    if host.is_empty()
        || host.starts_with('.')
        || host.ends_with('.')
        || host.starts_with('-')
        || host.ends_with('-')
        || host.contains("..")
    {
        return false;
    }
    host.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
}

fn parse_authority(
    authority: &str,
    allow_bare_ipv6: bool,
    raw: &str,
) -> StoreResult<ParsedAuthority> {
    if authority.is_empty()
        || authority
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid Cloud Storage endpoint authority '{raw}'"
        )));
    }
    if authority.contains('@') {
        return Err(StoreError::InvalidArgument(format!(
            "Cloud Storage endpoint '{raw}' must not contain userinfo ('@')"
        )));
    }

    if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ipv6_str, rest)) = after_open.split_once(']') else {
            return Err(StoreError::InvalidArgument(format!(
                "unclosed IPv6 bracket in Cloud Storage endpoint '{raw}'"
            )));
        };
        if ipv6_str.is_empty() || ipv6_str.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(StoreError::InvalidArgument(format!(
                "invalid IPv6 host in Cloud Storage endpoint '{raw}'"
            )));
        }
        let port = if rest.is_empty() {
            None
        } else if let Some(port_str) = rest.strip_prefix(':') {
            Some(parse_port(port_str, raw)?)
        } else {
            return Err(StoreError::InvalidArgument(format!(
                "unexpected trailing characters after ']' in Cloud Storage endpoint '{raw}'"
            )));
        };
        return Ok(ParsedAuthority {
            host: ipv6_str.to_string(),
            port,
            is_ipv6: true,
        });
    }

    if authority.contains('[') || authority.contains(']') {
        return Err(StoreError::InvalidArgument(format!(
            "unexpected bracket in Cloud Storage endpoint '{raw}'"
        )));
    }

    let colon_count = authority.matches(':').count();
    if colon_count > 1 {
        if allow_bare_ipv6 && authority.parse::<std::net::Ipv6Addr>().is_ok() {
            return Ok(ParsedAuthority {
                host: authority.to_string(),
                port: None,
                is_ipv6: true,
            });
        }
        return Err(StoreError::InvalidArgument(format!(
            "invalid host:port in Cloud Storage endpoint '{raw}'"
        )));
    }

    let (host, port) = if let Some((h, port_str)) = authority.split_once(':') {
        (h, Some(parse_port(port_str, raw)?))
    } else {
        (authority, None)
    };

    if !is_valid_hostname(host) {
        return Err(StoreError::InvalidArgument(format!(
            "invalid host in Cloud Storage endpoint '{raw}'"
        )));
    }

    Ok(ParsedAuthority {
        host: host.to_string(),
        port,
        is_ipv6: false,
    })
}

struct ResolvedGcsConfig {
    bucket_resource: String,
    location_uri: String,
    endpoint: Option<ParsedGcsEndpoint>,
}

fn non_empty_endpoint(raw: &str) -> Option<&str> {
    if raw.bytes().any(|b| b.is_ascii_control()) {
        return Some(raw);
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

fn resolve_gcs_connect_config(config: &GcsConnectConfig) -> StoreResult<ResolvedGcsConfig> {
    let (bucket_resource, location_uri) = normalize_bucket_identifiers(&config.bucket)?;
    let endpoint = match config.endpoint.as_deref().and_then(non_empty_endpoint) {
        Some(ep) => Some(parse_gcs_endpoint(ep, config.emulator)?),
        None => None,
    };

    Ok(ResolvedGcsConfig {
        bucket_resource,
        location_uri,
        endpoint,
    })
}

pub fn validate_gcs_endpoint(raw_endpoint: &str, allow_emulator: bool) -> StoreResult<()> {
    let _ = parse_gcs_endpoint(raw_endpoint, allow_emulator)?;
    Ok(())
}

fn parse_gcs_endpoint(raw_endpoint: &str, allow_emulator: bool) -> StoreResult<ParsedGcsEndpoint> {
    if raw_endpoint.bytes().any(|b| b.is_ascii_control()) {
        return Err(StoreError::InvalidArgument(format!(
            "Cloud Storage endpoint {raw_endpoint:?} contains control characters"
        )));
    }
    let trimmed = raw_endpoint.trim();
    if trimmed.is_empty() || trimmed.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(StoreError::InvalidArgument(format!(
            "invalid Cloud Storage endpoint '{raw_endpoint}'"
        )));
    }
    if trimmed.contains('?') || trimmed.contains('#') || trimmed.contains('\\') {
        return Err(StoreError::InvalidArgument(format!(
            "Cloud Storage endpoint '{raw_endpoint}' must not contain query, fragment, or backslash characters"
        )));
    }

    let (explicit_http, rest) = if let Some((scheme, after)) = trimmed.split_once("://") {
        if scheme.eq_ignore_ascii_case("http") {
            (Some(true), after)
        } else if scheme.eq_ignore_ascii_case("https") {
            (Some(false), after)
        } else {
            return Err(StoreError::InvalidArgument(format!(
                "unsupported scheme in Cloud Storage endpoint '{raw_endpoint}' (expected http:// or https://)"
            )));
        }
    } else {
        (None, trimmed)
    };

    let (authority_str, path_suffix) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };

    let authority = parse_authority(authority_str, explicit_http.is_none(), raw_endpoint)?;
    let is_loopback = authority.is_loopback();

    let is_http = match explicit_http {
        Some(true) => {
            if !is_loopback && !allow_emulator {
                return Err(StoreError::InvalidArgument(format!(
                    "refusing plaintext http:// Cloud Storage endpoint '{raw_endpoint}' \
                     unless host is loopback or emulator mode is enabled"
                )));
            }
            true
        }
        Some(false) => false,
        None => {
            if is_loopback || allow_emulator {
                true
            } else {
                return Err(StoreError::InvalidArgument(format!(
                    "Cloud Storage endpoint '{raw_endpoint}' is missing a scheme (expected https://...)"
                )));
            }
        }
    };

    let normalized_path = if is_http {
        if !path_suffix.is_empty() && path_suffix != "/" {
            return Err(StoreError::InvalidArgument(format!(
                "plaintext http:// Cloud Storage emulator endpoint '{raw_endpoint}' \
                 must not include a path prefix"
            )));
        }
        ""
    } else {
        path_suffix
    };

    let scheme = if is_http { "http" } else { "https" };
    let host_header = authority.host_header();
    let default_port = if is_http { 80 } else { 443 };
    let connect_addr = authority.connect_addr(default_port);
    let url = format!("{scheme}://{host_header}{normalized_path}");

    Ok(ParsedGcsEndpoint {
        url,
        is_http,
        host_header,
        connect_addr,
    })
}

#[cfg(test)]
fn is_loopback_endpoint_host(host_port: &str) -> bool {
    parse_authority(host_port.trim(), true, host_port)
        .is_ok_and(|authority| authority.is_loopback())
}
