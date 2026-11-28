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

//! Pure-Rust AWS SigV4 S3-compatible `BlobStore` implementation (`S3BlobStore`).
//!
//! # Authority and Crash-Safety Ordering
//! `CompositeStore` uploads immutable content-addressed blobs via `S3BlobStore::put_blob`
//! before publishing `BlobRecord` rows in `MetadataStore`. Objects use sharded keys
//! (`blobs/<aa>/<bb>/<full_hex>`) and `Cache-Control: private, max-age=31536000, immutable`
//! so private caches skip revalidation while blocking shared proxies from caching across callers.
//!
//! # Concurrency and Merge Invariants
//! `put_blob` sets `If-None-Match: *` and treats HTTP `412` as idempotent completion (verifying
//! existence or retrying on `409 ConditionalRequestConflict`) so concurrent uploads of identical
//! digests never overwrite existing objects.
//!
//! # Cross-Process and RPC Boundaries
//! Uses `reqwest` over `rustls` with redirects disabled (`Policy::none()`) so SigV4 headers
//! never leak across redirects. Credentials require `s3:GetObject`, `s3:PutObject`, and
//! `s3:ListBucket` so missing objects return HTTP 404 rather than 403 (call
//! `S3BlobStore::verify_bucket_access` on startup to fail fast). Idempotent requests perform
//! bounded retries with fresh timestamps (`disable_read_retries` disables read/head retries
//! while keeping upload retries active), fail 429 and S3 503 throttling immediately as
//! `RESOURCE_EXHAUSTED`, cap error bodies at 64 KiB, redact secrets from `Debug`/errors, and
//! log backend 401/403 failures server-side while returning sanitized `StoreError::Backend`.

use std::fmt;
use std::sync::{Arc, Once};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Body, Client, Method, Response, StatusCode};

use super::{StoreError, StoreResult};

mod config;
mod ops;
mod sigv4;
#[cfg(test)]
mod tests;

pub use config::{
    S3ConnectConfig, normalize_s3_bucket, parse_s3_peer_spec, redact_s3_peer_spec,
    validate_s3_endpoint, validate_s3_location_id,
};
use config::{S3Credentials, resolve_s3_connect_config};
use sigv4::{format_amz_timestamps, sha256_hex, sign_v4_encoded_path_with_hash, uri_encode};

pub const DEFAULT_S3_REGION: &str = "us-east-1";

const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

const MAX_ERROR_SNIPPET_CHARS: usize = 512;

const MAX_ERROR_CODE_CHARS: usize = 128;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

const READ_TIMEOUT: Duration = Duration::from_secs(120);

const MAX_RETRY_ATTEMPTS: usize = 3;

const RETRY_BASE_DELAY_MS: u64 = 25;

static RUSTLS_PROVIDER_INIT: Once = Once::new();

fn ensure_rustls_crypto_provider() {
    RUSTLS_PROVIDER_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

struct S3Inner {
    client: Client,
    scheme: &'static str,
    request_host: String,
    base_path: String,
    bucket: String,
    region: String,
    path_style: bool,
    auto_create_bucket: bool,
    disable_read_retries: bool,
    location_uri: String,
    credentials: Option<S3Credentials>,
}

impl fmt::Debug for S3Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3BlobStore")
            .field("scheme", &self.scheme)
            .field("request_host", &self.request_host)
            .field("base_path", &self.base_path)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("path_style", &self.path_style)
            .field("auto_create_bucket", &self.auto_create_bucket)
            .field("disable_read_retries", &self.disable_read_retries)
            .field("location_uri", &self.location_uri)
            .field("credentials", &self.credentials)
            .finish()
    }
}

/// Content-addressed S3-compatible [`BlobStore`](crate::store::BlobStore).
///
/// The configured IAM principal requires `s3:GetObject`, `s3:PutObject`, and `s3:ListBucket` on
/// the bucket so missing objects return HTTP `404` rather than `403`.
#[derive(Clone)]
pub struct S3BlobStore {
    inner: Arc<S3Inner>,
}

impl fmt::Debug for S3BlobStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl S3BlobStore {
    pub async fn connect(config: &S3ConnectConfig) -> StoreResult<Self> {
        Self::connect_with_timeouts(config, CONNECT_TIMEOUT, READ_TIMEOUT).await
    }

    async fn connect_with_timeouts(
        config: &S3ConnectConfig,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> StoreResult<Self> {
        let resolved = resolve_s3_connect_config(config)?;
        ensure_rustls_crypto_provider();

        // Use per-read idle timeout instead of a flat total request timeout so large, slow
        // streaming transfers complete as long as bytes keep flowing.
        let mut builder = Client::builder()
            .connect_timeout(connect_timeout)
            .read_timeout(read_timeout)
            .redirect(reqwest::redirect::Policy::none());
        if resolved.is_loopback {
            builder = builder.no_proxy();
        }
        let client = builder.build().map_err(|e| {
            StoreError::Unavailable(format!(
                "failed to initialize S3 HTTP client for {}: {e}",
                resolved.location_uri
            ))
        })?;

        let store = Self {
            inner: Arc::new(S3Inner {
                client,
                scheme: resolved.scheme,
                request_host: resolved.request_host,
                base_path: resolved.base_path,
                bucket: resolved.bucket,
                region: resolved.region,
                path_style: resolved.path_style,
                auto_create_bucket: resolved.auto_create_bucket,
                disable_read_retries: resolved.disable_read_retries,
                location_uri: resolved.location_uri,
                credentials: resolved.credentials,
            }),
        };

        if resolved.auto_create_bucket {
            store.ensure_bucket_exists().await?;
        }

        Ok(store)
    }

    /// Returns whether `auto_create_bucket` was enabled when connecting this store.
    pub fn auto_create_bucket(&self) -> bool {
        self.inner.auto_create_bucket
    }

    fn map_head_bucket_forbidden_err(&self, op: &str, body: &[u8]) -> StoreError {
        let raw_text = String::from_utf8_lossy(body);
        let snippet = sanitize_error_snippet(body);
        let s3_error_code = extract_s3_error_code(&raw_text);
        let s3_error_code = s3_error_code.as_deref().unwrap_or("unknown");
        tracing::error!(
            op,
            bucket = %self.inner.location_uri,
            http_status = StatusCode::FORBIDDEN.as_u16(),
            s3_error_code,
            response_snippet = %snippet,
            "S3 bucket access check failed with HTTP 403 Forbidden"
        );
        StoreError::Backend(format!(
            "S3 bucket '{}' access check ({op}) failed with HTTP 403 Forbidden; \
             verify credentials and ensure the IAM policy grants s3:ListBucket (alongside \
             s3:GetObject and s3:PutObject) so missing blobs return 404 rather than 403",
            self.inner.location_uri
        ))
    }

    /// Probes bucket existence and `s3:ListBucket` permission via `HEAD /{bucket}`.
    ///
    /// S3 returns HTTP `403` instead of `404` for missing objects when the caller lacks
    /// `s3:ListBucket`; running this check on startup when `auto_create_bucket` is disabled
    /// catches missing buckets or incomplete IAM policies before serving traffic.
    pub async fn verify_bucket_access(&self) -> Result<(), StoreError> {
        self.verify_bucket_access_with_attempts(MAX_RETRY_ATTEMPTS)
            .await
    }

    /// Probes bucket existence and `s3:ListBucket` permission via a single `HEAD /{bucket}`
    /// attempt without retries (intended for bounded non-blocking background peer checks).
    pub async fn verify_bucket_access_once(&self) -> Result<(), StoreError> {
        self.verify_bucket_access_with_attempts(1).await
    }

    async fn verify_bucket_access_with_attempts(
        &self,
        max_attempts: usize,
    ) -> Result<(), StoreError> {
        let bucket_path = self.bucket_path();
        let resp = self
            .send_request_with_attempts(
                "HEAD bucket",
                Method::HEAD,
                &bucket_path,
                &[],
                None,
                max_attempts,
            )
            .await?;
        let status = resp.status();
        if status.is_success() {
            let _ = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await;
            return Ok(());
        }
        let body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
        if status == StatusCode::FORBIDDEN {
            return Err(self.map_head_bucket_forbidden_err("HEAD bucket", &body));
        }
        if status == StatusCode::NOT_FOUND {
            return Err(StoreError::Backend(format!(
                "S3 bucket '{}' does not exist (HEAD bucket returned HTTP 404 Not Found); \
                 create the bucket or enable --s3-auto-create-bucket",
                self.inner.location_uri
            )));
        }
        Err(map_http_status_err(status, "HEAD bucket", &body))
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

    fn bucket_path(&self) -> String {
        if self.inner.path_style {
            format!("{}/{}", self.inner.base_path, self.inner.bucket)
        } else if self.inner.base_path.is_empty() {
            "/".to_string()
        } else {
            format!("{}/", self.inner.base_path)
        }
    }

    fn object_path(&self, key: &str) -> String {
        let encoded_key = uri_encode(key, false);
        if self.inner.path_style {
            format!(
                "{}/{}/{}",
                self.inner.base_path, self.inner.bucket, encoded_key
            )
        } else {
            format!("{}/{}", self.inner.base_path, encoded_key)
        }
    }

    fn url_for_encoded_path(&self, encoded_path: &str) -> String {
        format!(
            "{}://{}{}",
            self.inner.scheme, self.inner.request_host, encoded_path
        )
    }

    pub(super) fn max_read_attempts(&self) -> usize {
        if self.inner.disable_read_retries {
            1
        } else {
            MAX_RETRY_ATTEMPTS
        }
    }

    async fn send_request(
        &self,
        op: &str,
        method: Method,
        encoded_path: &str,
        extra_headers: &[(&str, &str)],
        body: Option<Bytes>,
    ) -> StoreResult<Response> {
        self.send_request_with_attempts(
            op,
            method,
            encoded_path,
            extra_headers,
            body,
            self.max_read_attempts(),
        )
        .await
    }

    async fn send_request_with_attempts(
        &self,
        op: &str,
        method: Method,
        encoded_path: &str,
        extra_headers: &[(&str, &str)],
        body: Option<Bytes>,
        max_attempts: usize,
    ) -> StoreResult<Response> {
        let payload_hash = sha256_hex(body.as_deref().unwrap_or(&[]));
        let mut attempt = 0;
        loop {
            let retry_allowed = attempt + 1 < max_attempts;
            if let Some(resp) = self
                .send_request_attempt(
                    op,
                    method.clone(),
                    encoded_path,
                    extra_headers,
                    &payload_hash,
                    body.clone().map(Body::from),
                    retry_allowed,
                )
                .await?
            {
                return Ok(resp);
            }
            sleep_retry_backoff(attempt).await?;
            attempt += 1;
        }
    }

    pub(super) async fn has_blob_with_attempts(
        &self,
        blob_id: &[u8],
        max_attempts: usize,
    ) -> StoreResult<bool> {
        let key = Self::object_key(blob_id)?;
        let encoded_path = self.object_path(&key);
        let resp = self
            .send_request_with_attempts(
                "HEAD object",
                Method::HEAD,
                &encoded_path,
                &[],
                None,
                max_attempts,
            )
            .await?;
        let status = resp.status();
        if status.is_success() {
            let _ = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await;
            Ok(true)
        } else if status == StatusCode::NOT_FOUND {
            let _ = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await;
            Ok(false)
        } else {
            let body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
            Err(map_http_status_err(status, "HEAD object", &body))
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_request_attempt(
        &self,
        op: &str,
        method: Method,
        encoded_path: &str,
        extra_headers: &[(&str, &str)],
        payload_hash: &str,
        body: Option<Body>,
        retry_allowed: bool,
    ) -> StoreResult<Option<Response>> {
        match self
            .send_request_once(method, encoded_path, extra_headers, payload_hash, body)
            .await?
        {
            Ok(resp) => handle_attempt_response(op, resp, retry_allowed).await,
            Err(err)
                if err.is_timeout()
                    && crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) =>
            {
                Err(StoreError::DeadlineExceeded(format!(
                    "gRPC deadline exceeded during S3 {op}"
                )))
            }
            Err(err)
                if is_retryable_reqwest_err(&err)
                    && retry_allowed
                    && !crate::resilience::remaining_rpc_deadline()
                        .is_some_and(|r| r.is_zero()) =>
            {
                Ok(None)
            }
            Err(err) => Err(map_reqwest_err(err)),
        }
    }

    async fn send_request_once(
        &self,
        method: Method,
        encoded_path: &str,
        extra_headers: &[(&str, &str)],
        payload_hash: &str,
        body: Option<Body>,
    ) -> StoreResult<Result<Response, reqwest::Error>> {
        let url = self.url_for_encoded_path(encoded_path);
        let mut req = self.inner.client.request(method.clone(), &url);
        let mut headers = HeaderMap::new();

        for (name, value) in extra_headers {
            let hname = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                StoreError::InvalidArgument(format!("invalid HTTP header name '{name}': {e}"))
            })?;
            let hval = HeaderValue::from_str(value).map_err(|e| {
                StoreError::InvalidArgument(format!("invalid HTTP header value for '{name}': {e}"))
            })?;
            headers.append(hname, hval);
        }

        if let Some(creds) = &self.inner.credentials {
            let now = SystemTime::now();
            let (date_stamp, amz_date) = format_amz_timestamps(now)?;

            let mut headers_to_sign: Vec<(&str, &str)> =
                Vec::with_capacity(extra_headers.len() + 4);
            headers_to_sign.push(("host", &self.inner.request_host));
            headers_to_sign.extend_from_slice(extra_headers);

            let sig = sign_v4_encoded_path_with_hash(
                method.as_str(),
                encoded_path,
                &[],
                &headers_to_sign,
                payload_hash,
                &date_stamp,
                &amz_date,
                &self.inner.region,
                creds,
            );

            headers.insert(
                HeaderName::from_static("x-amz-date"),
                HeaderValue::from_str(&amz_date)
                    .map_err(|e| StoreError::Backend(format!("invalid x-amz-date header: {e}")))?,
            );
            headers.insert(
                HeaderName::from_static("x-amz-content-sha256"),
                HeaderValue::from_str(&sig.payload_hash).map_err(|e| {
                    StoreError::Backend(format!("invalid x-amz-content-sha256 header: {e}"))
                })?,
            );
            if let Some(token) = &creds.session_token {
                headers.insert(
                    HeaderName::from_static("x-amz-security-token"),
                    HeaderValue::from_str(token).map_err(|_| {
                        StoreError::InvalidArgument(
                            "invalid S3 session_token header value".to_string(),
                        )
                    })?,
                );
            }
            headers.insert(
                HeaderName::from_static("authorization"),
                HeaderValue::from_str(&sig.authorization).map_err(|e| {
                    StoreError::Backend(format!("invalid authorization header: {e}"))
                })?,
            );
        }

        req = req.headers(headers);
        if let Some(body) = body {
            req = req.body(body);
        }

        match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => Err(StoreError::DeadlineExceeded(
                "gRPC deadline expired before sending S3 HTTP request".to_string(),
            )),
            Some(rem) => {
                // `self.client` intentionally omits a flat total request timeout (relying on
                // `connect_timeout` and per-read `read_timeout` so large streaming objects can
                // complete as long as bytes keep flowing), so `rem` is passed unclamped.
                req = req.timeout(rem);
                match tokio::time::timeout(rem, req.send()).await {
                    Ok(res) => Ok(res),
                    Err(_) => Err(StoreError::DeadlineExceeded(
                        "gRPC deadline exceeded during S3 HTTP request".to_string(),
                    )),
                }
            }
            None => Ok(req.send().await),
        }
    }

    async fn send_put_blob_with_retry<F, Fut>(
        &self,
        blob_id: &[u8],
        encoded_path: &str,
        extra_headers: &[(&str, &str)],
        payload_hash: &str,
        mut make_body: F,
    ) -> StoreResult<()>
    where
        F: FnMut(usize) -> Fut,
        Fut: std::future::Future<Output = StoreResult<Option<Body>>>,
    {
        let mut attempt = 0;
        loop {
            // Idempotent uploads (`If-None-Match: *`) always keep bounded transient retries active
            // even when `disable_read_retries` delegates read failover to `ReplicatedBlobStore`.
            // HTTP 429 and S3 503 throttling codes still fail immediately in 1 attempt inside
            // `send_request_attempt`.
            let retry_allowed = attempt + 1 < MAX_RETRY_ATTEMPTS;
            let body = make_body(attempt).await?;
            let Some(resp) = self
                .send_request_attempt(
                    "PUT object",
                    Method::PUT,
                    encoded_path,
                    extra_headers,
                    payload_hash,
                    body,
                    retry_allowed,
                )
                .await?
            else {
                sleep_retry_backoff(attempt).await?;
                attempt += 1;
                continue;
            };

            let status = resp.status();
            match status {
                StatusCode::OK | StatusCode::CREATED | StatusCode::NO_CONTENT => {
                    let _ = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await;
                    return Ok(());
                }
                // Object already exists with identical content-addressed digest.
                StatusCode::PRECONDITION_FAILED => {
                    let _ = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await;
                    return Ok(());
                }
                // AWS S3 returns 409 ConditionalRequestConflict when concurrent conditional creates
                // race on the same key. Verify the winning object is readable or retry until visible.
                StatusCode::CONFLICT => {
                    let err_body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
                    if String::from_utf8_lossy(&err_body).contains("ConditionalRequestConflict") {
                        // Probe existence with full upload retry budget so transient 503s during
                        // conditional-create reconciliation do not abort an upload when
                        // `disable_read_retries` is set.
                        if self
                            .has_blob_with_attempts(blob_id, MAX_RETRY_ATTEMPTS)
                            .await?
                        {
                            return Ok(());
                        }
                        if retry_allowed {
                            sleep_retry_backoff(attempt).await?;
                            attempt += 1;
                            continue;
                        }
                        return Err(StoreError::Unavailable(
                            "S3 PUT object hit ConditionalRequestConflict and object is not yet visible"
                                .to_string(),
                        ));
                    }
                    return Err(map_http_status_err(status, "PUT object", &err_body));
                }
                _ => {
                    let err_body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
                    return Err(map_http_status_err(status, "PUT object", &err_body));
                }
            }
        }
    }

    async fn ensure_bucket_exists(&self) -> StoreResult<()> {
        // Bucket initialization runs once during `connect` before any `ReplicatedBlobStore`
        // coordinator exists, so keep `MAX_RETRY_ATTEMPTS` active regardless of
        // `disable_read_retries`.
        let bucket_path = self.bucket_path();
        let head_resp = self
            .send_request_with_attempts(
                "HEAD bucket",
                Method::HEAD,
                &bucket_path,
                &[],
                None,
                MAX_RETRY_ATTEMPTS,
            )
            .await?;
        let head_status = head_resp.status();
        if head_status.is_success() {
            let _ = read_bounded_body(head_resp, MAX_ERROR_BODY_BYTES).await;
            return Ok(());
        }
        if head_status != StatusCode::NOT_FOUND {
            let body = read_bounded_body(head_resp, MAX_ERROR_BODY_BYTES).await?;
            if head_status == StatusCode::FORBIDDEN {
                return Err(self.map_head_bucket_forbidden_err("HEAD bucket", &body));
            }
            return Err(map_http_status_err(head_status, "HEAD bucket", &body));
        }
        let _ = read_bounded_body(head_resp, MAX_ERROR_BODY_BYTES).await;

        let (create_headers, create_body): (Vec<(&str, &str)>, Bytes) = if self.inner.region
            == DEFAULT_S3_REGION
        {
            (Vec::new(), Bytes::new())
        } else {
            let xml = format!(
                "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>",
                self.inner.region
            );
            (vec![("content-type", "application/xml")], Bytes::from(xml))
        };

        let put_resp = self
            .send_request_with_attempts(
                "PUT bucket",
                Method::PUT,
                &bucket_path,
                &create_headers,
                Some(create_body),
                MAX_RETRY_ATTEMPTS,
            )
            .await?;
        let put_status = put_resp.status();
        if put_status.is_success() {
            let _ = read_bounded_body(put_resp, MAX_ERROR_BODY_BYTES).await;
            return Ok(());
        }
        let put_body = read_bounded_body(put_resp, MAX_ERROR_BODY_BYTES).await?;
        if put_status == StatusCode::CONFLICT {
            let text = String::from_utf8_lossy(&put_body);
            if text.contains("BucketAlreadyOwnedByYou") {
                return Ok(());
            }
            if text.contains("BucketAlreadyExists") || text.trim().is_empty() {
                // Some S3-compatible servers return BucketAlreadyExists or an empty 409 body on
                // concurrent creation; verify via HEAD that the bucket is accessible to
                // our credentials rather than owned by another account.
                let verify_resp = self
                    .send_request_with_attempts(
                        "HEAD bucket after 409 conflict",
                        Method::HEAD,
                        &bucket_path,
                        &[],
                        None,
                        MAX_RETRY_ATTEMPTS,
                    )
                    .await?;
                let verify_status = verify_resp.status();
                if verify_status.is_success() {
                    let _ = read_bounded_body(verify_resp, MAX_ERROR_BODY_BYTES).await;
                    return Ok(());
                }
                let verify_body = read_bounded_body(verify_resp, MAX_ERROR_BODY_BYTES).await?;
                if verify_status == StatusCode::FORBIDDEN {
                    return Err(self.map_head_bucket_forbidden_err(
                        "HEAD bucket after 409 conflict",
                        &verify_body,
                    ));
                }
                return Err(map_http_status_err(
                    verify_status,
                    "HEAD bucket after 409 conflict",
                    &verify_body,
                ));
            }
        }
        Err(map_http_status_err(put_status, "PUT bucket", &put_body))
    }

    async fn head_content_length(&self, encoded_path: &str) -> StoreResult<Option<u64>> {
        let resp = self
            .send_request("HEAD object", Method::HEAD, encoded_path, &[], None)
            .await?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            let _ = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await;
            return Ok(None);
        }
        if status.is_success() {
            let len = resp
                .headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u64>().ok())
                .ok_or_else(|| {
                    StoreError::Backend(
                        "S3 HEAD response missing valid Content-Length header".to_string(),
                    )
                })?;
            let _ = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await;
            return Ok(Some(len));
        }
        let body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
        Err(map_http_status_err(status, "HEAD object", &body))
    }
}

fn parse_content_range_total(headers: &HeaderMap) -> Option<u64> {
    let value = headers.get("content-range")?.to_str().ok()?.trim();
    let (_, total_str) = value.rsplit_once('/')?;
    total_str.trim().parse::<u64>().ok()
}

fn parse_content_range_start(headers: &HeaderMap) -> Option<u64> {
    let value = headers.get("content-range")?.to_str().ok()?.trim();
    let rest = value
        .get(..6)
        .filter(|p| p.eq_ignore_ascii_case("bytes "))
        .map(|_| value[6..].trim_start())?;
    let (start_str, _) = rest.split_once('-')?;
    start_str.trim().parse::<u64>().ok()
}

fn parse_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

async fn handle_attempt_response(
    op: &str,
    resp: Response,
    retry_allowed: bool,
) -> StoreResult<Option<Response>> {
    let status = resp.status();
    // Quota/rate-limit rejections fail immediately on attempt 1 as ResourceExhausted
    // without retrying or remapping to another error class.
    if status == StatusCode::TOO_MANY_REQUESTS {
        let err_body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
        return Err(map_http_status_err(status, op, &err_body));
    }
    // AWS S3 and compatible gateways signal throttling with HTTP 503 and XML codes
    // such as SlowDown or Throttling; inspect the bounded body so throttling fails
    // immediately as ResourceExhausted while transient ServiceUnavailable can retry.
    if status == StatusCode::SERVICE_UNAVAILABLE {
        let err_body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
        if is_s3_throttling_body(&err_body) {
            return Err(map_http_status_err(status, op, &err_body));
        }
        if retry_allowed {
            if !crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
                return Ok(None);
            }
            return Err(StoreError::DeadlineExceeded(format!(
                "gRPC deadline expired during retryable S3 {op} (HTTP {status})"
            )));
        }
        return Err(map_http_status_err(status, op, &err_body));
    }
    let deadline_expired = crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero());
    let can_retry = retry_allowed && !deadline_expired;
    if is_retryable_http_status(status) {
        if can_retry {
            drop(resp);
            return Ok(None);
        }
        if retry_allowed && deadline_expired {
            drop(resp);
            return Err(StoreError::DeadlineExceeded(format!(
                "gRPC deadline expired during retryable S3 {op} (HTTP {status})"
            )));
        }
        let err_body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
        return Err(map_http_status_err(status, op, &err_body));
    }
    if status == StatusCode::BAD_REQUEST {
        let err_body = read_bounded_body(resp, MAX_ERROR_BODY_BYTES).await?;
        if is_s3_request_timeout(&err_body) {
            if retry_allowed
                && !crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero())
            {
                return Ok(None);
            }
            if retry_allowed {
                return Err(StoreError::DeadlineExceeded(format!(
                    "gRPC deadline expired during retryable S3 {op} (HTTP 400 RequestTimeout)"
                )));
            }
        }
        return Err(map_http_status_err(status, op, &err_body));
    }
    Ok(Some(resp))
}

async fn read_bounded_body(mut resp: Response, limit: usize) -> StoreResult<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let next = match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => {
                return Err(StoreError::DeadlineExceeded(
                    "gRPC deadline expired while reading S3 response body".to_string(),
                ));
            }
            Some(rem) => match tokio::time::timeout(rem, resp.chunk()).await {
                Ok(res) => res,
                Err(_) => {
                    return Err(StoreError::DeadlineExceeded(
                        "gRPC deadline exceeded while reading S3 response body".to_string(),
                    ));
                }
            },
            None => resp.chunk().await,
        };
        let chunk = match next {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(err)
                if err.is_timeout()
                    && crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) =>
            {
                return Err(StoreError::DeadlineExceeded(
                    "gRPC deadline exceeded while reading S3 response body".to_string(),
                ));
            }
            Err(_) => break,
        };
        let remaining = limit.saturating_sub(out.len());
        if remaining == 0 {
            break;
        }
        let take = chunk.len().min(remaining);
        out.extend_from_slice(&chunk[..take]);
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

async fn read_response_bytes_with_deadline(
    resp: Response,
) -> StoreResult<Result<Bytes, reqwest::Error>> {
    match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => Err(StoreError::DeadlineExceeded(
            "gRPC deadline expired before reading S3 response body".to_string(),
        )),
        Some(rem) => match tokio::time::timeout(rem, resp.bytes()).await {
            Ok(res) => Ok(res),
            Err(_) => Err(StoreError::DeadlineExceeded(
                "gRPC deadline exceeded while reading S3 response body".to_string(),
            )),
        },
        None => Ok(resp.bytes().await),
    }
}

fn is_log_unsafe_char(c: char) -> bool {
    c.is_control() || matches!(c, '\u{2028}' | '\u{2029}')
}

fn sanitize_bounded_text(text: &str, max_chars: usize) -> String {
    let trimmed = text.trim_matches(|c: char| c.is_whitespace() || is_log_unsafe_char(c));
    if trimmed.is_empty() {
        return String::new();
    }
    let mut out = String::with_capacity(trimmed.len().min(max_chars.saturating_add(3)));
    let mut chars = trimmed
        .chars()
        .map(|c| if is_log_unsafe_char(c) { ' ' } else { c });
    for ch in chars.by_ref().take(max_chars) {
        out.push(ch);
    }
    if chars.next().is_some() {
        out.push_str("...");
    }
    out
}

fn sanitize_error_snippet(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    sanitize_bounded_text(&text, MAX_ERROR_SNIPPET_CHARS)
}

fn is_retryable_reqwest_err(err: &reqwest::Error) -> bool {
    err.is_timeout() || err.is_connect() || err.is_request()
}

fn is_retryable_body_err(err: &reqwest::Error) -> bool {
    err.is_timeout() || err.is_connect() || err.is_body() || err.is_request()
}

fn is_retryable_http_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 500 | 502 | 504)
}

fn is_s3_request_timeout(body: &[u8]) -> bool {
    String::from_utf8_lossy(body).contains("<Code>RequestTimeout</Code>")
}

fn extract_s3_error_code(xml: &str) -> Option<String> {
    let mut rest = xml;
    while let Some(start) = rest.find("<Code>") {
        let after_open = &rest[start + "<Code>".len()..];
        let end = after_open.find("</Code>")?;
        let code = sanitize_bounded_text(&after_open[..end], MAX_ERROR_CODE_CHARS);
        if !code.is_empty() {
            return Some(code);
        }
        rest = &after_open[end + "</Code>".len()..];
    }
    None
}

fn has_s3_error_code(xml: &str, codes: &[&str]) -> bool {
    let mut rest = xml;
    while let Some(start) = rest.find("<Code>") {
        let after_open = &rest[start + "<Code>".len()..];
        let Some(end) = after_open.find("</Code>") else {
            break;
        };
        if codes.contains(&after_open[..end].trim()) {
            return true;
        }
        rest = &after_open[end + "</Code>".len()..];
    }
    false
}

fn is_s3_throttling_error_code(xml: &str) -> bool {
    const CODES: &[&str] = &[
        "SlowDown",
        "Throttling",
        "ThrottlingException",
        "RequestLimitExceeded",
    ];
    has_s3_error_code(xml, CODES)
}

fn is_s3_throttling_body(body: &[u8]) -> bool {
    let raw_text = String::from_utf8_lossy(body);
    is_s3_throttling_error_code(&raw_text)
}

async fn sleep_retry_backoff(attempt: usize) -> StoreResult<()> {
    let base_ms = RETRY_BASE_DELAY_MS.saturating_mul(1u64 << attempt.min(6));
    let jitter_ms = rand::random::<u64>() % base_ms.max(1);
    let delay = Duration::from_millis(base_ms + jitter_ms);
    if let Some(rem) = crate::resilience::remaining_rpc_deadline()
        && rem <= delay
    {
        return Err(StoreError::DeadlineExceeded(
            "gRPC deadline insufficient for S3 retry backoff".to_string(),
        ));
    }
    tokio::time::sleep(delay).await;
    Ok(())
}

fn map_reqwest_err(err: reqwest::Error) -> StoreError {
    if err.is_timeout() && crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero())
    {
        StoreError::DeadlineExceeded(format!("S3 request timed out: {err}"))
    } else if err.is_timeout() || err.is_connect() || err.is_body() || err.is_request() {
        StoreError::Unavailable(format!("S3 transport error: {err}"))
    } else {
        StoreError::Backend(format!("S3 HTTP client error: {err}"))
    }
}

fn is_s3_auth_error_code(xml: &str) -> bool {
    const CODES: &[&str] = &[
        "AccessDenied",
        "AccountProblem",
        "AllAccessDisabled",
        "AuthFailure",
        "AuthorizationHeaderMalformed",
        "CredentialsNotSupported",
        "ExpiredToken",
        "InvalidAccessKeyId",
        "InvalidSecurity",
        "InvalidToken",
        "MissingSecurityHeader",
        "RequestTimeTooSkewed",
        "SignatureDoesNotMatch",
        "TokenRefreshRequired",
    ];
    has_s3_error_code(xml, CODES)
}

fn map_s3_backend_auth_err(
    status: StatusCode,
    op: &str,
    raw_text: &str,
    snippet: &str,
) -> StoreError {
    let s3_error_code = extract_s3_error_code(raw_text);
    let s3_error_code = s3_error_code.as_deref().unwrap_or("unknown");
    tracing::error!(
        op,
        http_status = status.as_u16(),
        s3_error_code,
        response_snippet = %snippet,
        "S3 backend authentication/authorization failure"
    );
    StoreError::Backend(format!(
        "S3 {op} failed due to backend authentication or authorization error"
    ))
}

fn map_http_status_err(status: StatusCode, op: &str, body: &[u8]) -> StoreError {
    let raw_text = String::from_utf8_lossy(body);
    let snippet = sanitize_error_snippet(body);
    let detail = if snippet.is_empty() {
        format!("S3 {op} failed with HTTP {status}")
    } else {
        format!("S3 {op} failed with HTTP {status}: {snippet}")
    };

    match status.as_u16() {
        400 => {
            if is_s3_auth_error_code(&raw_text) {
                map_s3_backend_auth_err(status, op, &raw_text, &snippet)
            } else if raw_text.contains("<Code>RequestTimeout</Code>") {
                StoreError::Unavailable(detail)
            } else {
                tracing::warn!(status = %status, op, detail = %detail, "S3 rejected request");
                StoreError::InvalidArgument(
                    "invalid request argument rejected by object store".to_string(),
                )
            }
        }
        401 | 403 => map_s3_backend_auth_err(status, op, &raw_text, &snippet),
        503 => {
            if is_s3_throttling_error_code(&raw_text) {
                StoreError::ResourceExhausted(detail)
            } else {
                StoreError::Unavailable(detail)
            }
        }
        408 | 500 | 502 | 504 => StoreError::Unavailable(detail),
        416 => {
            tracing::warn!(status = %status, op, detail = %detail, "S3 rejected range request");
            StoreError::OutOfRange("requested range out of bounds in object store".to_string())
        }
        429 => StoreError::ResourceExhausted(detail),
        300..=399 => StoreError::Backend(format!(
            "S3 {op} received unexpected HTTP redirect {status} (check S3 endpoint and region)"
        )),
        _ => StoreError::Backend(detail),
    }
}
