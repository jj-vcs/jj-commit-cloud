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

//! Kubernetes `TokenReview` verification with compact JWT pre-filtering, positive and
//! short-lived negative LRU caching, singleflight miss deduplication, and projected
//! ServiceAccount token rotation.
//!
//! # Authority and Crash-Safety Ordering
//! Every `TokenReview` configuration requires a non-empty deployment-private audience so default
//! cluster-wide ServiceAccount tokens cannot authenticate; both the outbound `spec.audiences`
//! request and the returned `status.audiences` are checked fail-closed. Non-JWT tokens are
//! rejected locally before hashing, cache lookup/insertion, or acquiring in-flight capacity so
//! arbitrary distinct junk tokens cannot fill in-flight slots or evict negative cache entries.
//! Positive cache entries cap TTL by the token's JWT `exp` claim (skipping caching once `exp`
//! elapses), leaving a bounded `<= 30s` window for out-of-band revocation of unexpired tokens.
//!
//! # Concurrency and Merge Invariants
//! Concurrent cache misses for the same SHA-256 token digest coalesce behind a `watch`
//! channel whose RAII guard cleans up on cancellation so waiters promote a new leader instead
//! of hanging. Distinct in-flight digests and outbound `TokenReview` concurrency are both
//! bounded (with a timeout on semaphore permit waits so saturated queues fail fast), projected
//! ServiceAccount tokens cache briefly with a single reload retry on HTTP 401, and only
//! `InvalidCredential` rejections populate the short-lived negative cache (backend outages are
//! never cached negatively so recovery is immediate).

use std::collections::{HashMap, HashSet};
use std::io::Read as _;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use lru::LruCache;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncReadExt as _;

use super::bearer::{MAX_TOKEN_FILE_BYTES, ScrubbedToken, scrub_bytes};
use super::{
    CallerIdentity, CallerKind, HTTP_REQUEST_TIMEOUT, MAX_AUTH_TOKEN_BYTES, MAX_HTTP_BODY_BYTES,
    VerifiedAuth, VerifyError, build_http_client, compute_stable_caller_key,
    effective_http_timeout, read_bounded_json, validate_endpoint_url, validate_identity_text,
};

const DEFAULT_TOKENREVIEW_CACHE_TTL: Duration = Duration::from_secs(30);
const TOKENREVIEW_CACHE_CAPACITY: usize = 1024;
const DEFAULT_TOKENREVIEW_NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(5);
const TOKENREVIEW_NEGATIVE_CACHE_CAPACITY: usize = 4_096;
const MAX_CONCURRENT_TOKENREVIEWS: usize = 32;
const MAX_IN_FLIGHT_TOKENREVIEWS: usize = 256;
const SA_TOKEN_CACHE_TTL: Duration = Duration::from_secs(5);
const TOKENREVIEW_API_PATH: &str = "/apis/authentication.k8s.io/v1/tokenreviews";

/// Configuration for verifying Kubernetes ServiceAccount tokens via `TokenReview`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct K8sTokenReviewConfig {
    pub url: String,
    pub audience: String,
    pub ca_cert: Option<PathBuf>,
    pub sa_token_file: Option<PathBuf>,
    /// Optional allowlist of Kubernetes ServiceAccounts (`<namespace>/<name>` or
    /// `system:serviceaccount:<namespace>:<name>`). Empty allows any authenticated SA.
    pub allowed_service_accounts: Vec<String>,
}

impl K8sTokenReviewConfig {
    pub fn new(url: impl Into<String>, audience: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            audience: audience.into(),
            ca_cert: None,
            sa_token_file: None,
            allowed_service_accounts: Vec::new(),
        }
    }
}

pub(super) fn normalize_allowed_service_account(raw: &str) -> Result<String, String> {
    if raw.bytes().any(|b| b.is_ascii_control()) || raw.chars().any(char::is_control) {
        return Err(
            "allowed Kubernetes ServiceAccount must not contain control characters".to_string(),
        );
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return Err(format!(
            "invalid allowed Kubernetes ServiceAccount '{raw}': expected <namespace>/<name> or \
             system:serviceaccount:<namespace>:<name>"
        ));
    }
    let is_valid_segment = |seg: &str| !seg.is_empty() && !seg.contains(':') && !seg.contains('/');
    if let Some(rest) = trimmed.strip_prefix("system:serviceaccount:") {
        let mut parts = rest.split(':');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(ns), Some(sa), None) if is_valid_segment(ns) && is_valid_segment(sa) => {
                Ok(trimmed.to_string())
            }
            _ => Err(format!(
                "invalid allowed Kubernetes ServiceAccount '{raw}': expected \
                 system:serviceaccount:<namespace>:<name>"
            )),
        }
    } else {
        let mut parts = trimmed.split('/');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(ns), Some(sa), None) if is_valid_segment(ns) && is_valid_segment(sa) => {
                Ok(format!("system:serviceaccount:{ns}:{sa}"))
            }
            _ => Err(format!(
                "invalid allowed Kubernetes ServiceAccount '{raw}': expected <namespace>/<name> \
                 or system:serviceaccount:<namespace>:<name>"
            )),
        }
    }
}

fn normalize_tokenreview_url(raw: &str) -> Result<String, String> {
    let (trimmed, mut parsed) = validate_endpoint_url(raw, "Kubernetes TokenReview", false)?;
    let path = parsed.path().trim_end_matches('/');
    if path.ends_with(TOKENREVIEW_API_PATH) {
        return Ok(trimmed.trim_end_matches('/').to_string());
    }
    let normalized_path = if path.is_empty() {
        TOKENREVIEW_API_PATH.to_string()
    } else {
        format!("{path}{TOKENREVIEW_API_PATH}")
    };
    parsed.set_path(&normalized_path);
    Ok(parsed.into())
}

fn parse_sa_token_bytes(raw_bytes: Vec<u8>, path: &Path) -> Result<String, String> {
    if raw_bytes.len() as u64 > MAX_TOKEN_FILE_BYTES {
        scrub_bytes(raw_bytes);
        return Err(format!(
            "Kubernetes ServiceAccount token file '{}' exceeds maximum size of {MAX_TOKEN_FILE_BYTES} bytes",
            path.display()
        ));
    }
    let raw_string = match String::from_utf8(raw_bytes) {
        Ok(s) => s,
        Err(utf8_err) => {
            scrub_bytes(utf8_err.into_bytes());
            return Err(format!(
                "Kubernetes ServiceAccount token file '{}' is not valid UTF-8",
                path.display()
            ));
        }
    };
    let trimmed = raw_string.trim();
    let result = if trimmed.is_empty()
        || trimmed.len() > MAX_AUTH_TOKEN_BYTES
        || !trimmed.bytes().all(|b| b.is_ascii_graphic())
    {
        Err(format!(
            "Kubernetes ServiceAccount token file '{}' contains an empty or malformed token",
            path.display()
        ))
    } else {
        Ok(trimmed.to_string())
    };
    scrub_bytes(raw_string.into_bytes());
    result
}

fn read_sa_token_file(path: &Path) -> Result<String, String> {
    let file = std::fs::File::open(path).map_err(|e| {
        format!(
            "failed to read Kubernetes ServiceAccount token file '{}': {e}",
            path.display()
        )
    })?;
    let mut raw_bytes = Vec::new();
    if let Err(e) = file
        .take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut raw_bytes)
    {
        scrub_bytes(raw_bytes);
        return Err(format!(
            "failed to read Kubernetes ServiceAccount token file '{}': {e}",
            path.display()
        ));
    }
    parse_sa_token_bytes(raw_bytes, path)
}

async fn read_sa_token_file_async(path: &Path) -> Result<String, String> {
    let file = tokio::fs::File::open(path).await.map_err(|e| {
        format!(
            "failed to read Kubernetes ServiceAccount token file '{}': {e}",
            path.display()
        )
    })?;
    let mut raw_bytes = Vec::new();
    if let Err(e) = file
        .take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut raw_bytes)
        .await
    {
        scrub_bytes(raw_bytes);
        return Err(format!(
            "failed to read Kubernetes ServiceAccount token file '{}': {e}",
            path.display()
        ));
    }
    parse_sa_token_bytes(raw_bytes, path)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TokenReviewRequest<'a> {
    api_version: &'static str,
    kind: &'static str,
    spec: TokenReviewSpec<'a>,
}

#[derive(Serialize)]
struct TokenReviewSpec<'a> {
    token: &'a str,
    audiences: [&'a str; 1],
}

#[derive(Deserialize)]
struct TokenReviewResponse {
    #[serde(default)]
    status: Option<TokenReviewStatus>,
}

#[derive(Deserialize)]
struct TokenReviewStatus {
    #[serde(default)]
    authenticated: bool,
    #[serde(default)]
    user: Option<TokenReviewUser>,
    #[serde(default)]
    audiences: Option<Vec<String>>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Deserialize)]
struct TokenReviewUser {
    #[serde(default)]
    username: String,
    #[serde(default)]
    uid: Option<String>,
}

struct CachedTokenReview {
    identity: CallerIdentity,
    stable_caller_key: Option<String>,
    expires_at: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NegativeReason {
    NotAuthenticated,
    AudienceMismatch,
    /// The authenticated ServiceAccount is outside the static startup allowlist.
    /// Safe to store in the short-lived authentication negative cache under
    /// `docs/decisions/access-control.md` because `allowed_service_accounts` is immutable
    /// startup configuration for the lifetime of this validator (not a dynamic per-repo ACL).
    ServiceAccountNotAllowed,
}

impl NegativeReason {
    const fn message(self) -> &'static str {
        match self {
            Self::NotAuthenticated => "Kubernetes TokenReview rejected token",
            Self::AudienceMismatch => {
                "Kubernetes TokenReview response audience does not match configured audience"
            }
            Self::ServiceAccountNotAllowed => {
                "Kubernetes ServiceAccount is not in allowed service accounts"
            }
        }
    }
}

struct CachedNegativeTokenReview {
    reason: NegativeReason,
    expires_at: Instant,
}

enum TokenReviewFailure {
    InvalidCredential {
        reason: NegativeReason,
        detail: String,
    },
    Backend(String),
    DeadlineExceeded(String),
}

struct TokenReviewCaches {
    positive: LruCache<[u8; 32], CachedTokenReview>,
    negative: LruCache<[u8; 32], CachedNegativeTokenReview>,
}

struct CachedSaToken {
    token: Arc<ScrubbedToken>,
    fetched_at: Instant,
}

struct InFlightTokenReview {
    id: u64,
    rx: tokio::sync::watch::Receiver<Option<Result<VerifiedAuth, VerifyError>>>,
}

/// RAII guard for an active `K8sTokenReviewValidator` singleflight leader.
///
/// Always removes the map entry before waking waiters; if dropped without calling `complete`
/// (e.g. due to gRPC cancellation), closes the `watch` channel with `None` so waiters wake
/// up and promote a new leader instead of hanging.
struct TokenReviewFlightGuard<'a> {
    in_flight: &'a Mutex<HashMap<[u8; 32], InFlightTokenReview>>,
    digest: [u8; 32],
    flight_id: u64,
    tx: Option<tokio::sync::watch::Sender<Option<Result<VerifiedAuth, VerifyError>>>>,
}

impl TokenReviewFlightGuard<'_> {
    fn remove_entry(&self) {
        let mut in_flight = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if in_flight
            .get(&self.digest)
            .is_some_and(|entry| entry.id == self.flight_id)
        {
            in_flight.remove(&self.digest);
        }
    }

    fn complete(mut self, result: Result<VerifiedAuth, VerifyError>) {
        self.remove_entry();
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(result));
        }
    }
}

impl Drop for TokenReviewFlightGuard<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.remove_entry();
            drop(tx);
        }
    }
}

fn base64url_val(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

fn is_valid_base64url_no_pad(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    if bytes.is_empty() || bytes.len() % 4 == 1 {
        return false;
    }
    if !bytes.iter().all(|&b| base64url_val(b).is_some()) {
        return false;
    }
    let last = base64url_val(*bytes.last().expect("checked non-empty")).expect("validated above");
    match bytes.len() % 4 {
        0 => true,
        // 2 base64 chars carry 12 bits (8 payload bits + 4 trailing zero bits).
        2 => (last & 0x0f) == 0,
        // 3 base64 chars carry 18 bits (16 payload bits + 2 trailing zero bits).
        3 => (last & 0x03) == 0,
        _ => unreachable!(),
    }
}

enum HeaderKey {
    Alg,
    Other,
}

impl<'de> Deserialize<'de> for HeaderKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct KeyVisitor;

        impl serde::de::Visitor<'_> for KeyVisitor {
            type Value = HeaderKey;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object key")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(if v == "alg" {
                    HeaderKey::Alg
                } else {
                    HeaderKey::Other
                })
            }
        }

        deserializer.deserialize_str(KeyVisitor)
    }
}

struct JwtHeaderShape {
    alg: String,
}

impl<'de> Deserialize<'de> for JwtHeaderShape {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct HeaderVisitor;

        impl<'de> serde::de::Visitor<'de> for HeaderVisitor {
            type Value = JwtHeaderShape;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JWT header JSON object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut alg: Option<String> = None;
                while let Some(key) = map.next_key::<HeaderKey>()? {
                    match key {
                        HeaderKey::Alg => {
                            if alg.is_some() {
                                return Err(serde::de::Error::duplicate_field("alg"));
                            }
                            alg = Some(map.next_value()?);
                        }
                        HeaderKey::Other => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                let alg = alg.ok_or_else(|| serde::de::Error::missing_field("alg"))?;
                Ok(JwtHeaderShape { alg })
            }
        }

        deserializer.deserialize_map(HeaderVisitor)
    }
}

struct JwtPayloadObject;

impl<'de> Deserialize<'de> for JwtPayloadObject {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct MapOnlyVisitor;

        impl<'de> serde::de::Visitor<'de> for MapOnlyVisitor {
            type Value = JwtPayloadObject;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JWT payload JSON object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(JwtPayloadObject)
            }
        }

        deserializer.deserialize_map(MapOnlyVisitor)
    }
}

/// Cheap local pre-filter checking whether `token` has the RFC 7519 / RFC 7515 compact signed JWS
/// shape used by Kubernetes projected and legacy ServiceAccount tokens:
///
/// - Bounded to `1..=MAX_AUTH_TOKEN_BYTES`.
/// - Exactly three non-empty unpadded base64url segments separated by `.`.
/// - Decoded header is a JSON object with a non-empty, non-control `alg` string other than `none`
///   (`typ` is optional because Kubernetes ServiceAccount tokens often omit it).
/// - Decoded payload is a JSON object.
pub(super) fn has_compact_jwt_shape(token: &str) -> bool {
    if token.is_empty() || token.len() > MAX_AUTH_TOKEN_BYTES {
        return false;
    }
    let mut parts = token.split('.');
    let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    if !is_valid_base64url_no_pad(header_b64)
        || !is_valid_base64url_no_pad(payload_b64)
        || !is_valid_base64url_no_pad(sig_b64)
    {
        return false;
    }
    let Ok(header_bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(header_b64)
    else {
        return false;
    };
    let Ok(header) = serde_json::from_slice::<JwtHeaderShape>(&header_bytes) else {
        return false;
    };
    if header.alg.is_empty()
        || header.alg.trim().is_empty()
        || header.alg.bytes().any(|b| b.is_ascii_control())
        || header.alg.eq_ignore_ascii_case("none")
    {
        return false;
    }
    let Ok(payload_bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload_b64)
    else {
        return false;
    };
    serde_json::from_slice::<JwtPayloadObject>(&payload_bytes).is_ok()
}

#[derive(Deserialize)]
struct JwtExpClaim {
    #[serde(default)]
    exp: Option<serde_json::Value>,
}

/// Extracts an optional numeric `exp` claim (Unix seconds) from a 3-segment base64url JWT
/// payload. Returns `None` for non-JWT / opaque tokens or payloads without a numeric `exp`.
pub(super) fn extract_jwt_exp(token: &str) -> Option<u64> {
    let mut parts = token.split('.');
    let (Some(header), Some(payload), Some(sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    if header.is_empty() || payload.is_empty() || sig.is_empty() {
        return None;
    }
    let payload_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let claims: JwtExpClaim = serde_json::from_slice(&payload_bytes).ok()?;
    let num = claims.exp?.as_number()?.clone();
    if let Some(u) = num.as_u64() {
        Some(u)
    } else if let Some(i) = num.as_i64() {
        Some(u64::try_from(i).unwrap_or(0))
    } else if let Some(f) = num.as_f64()
        && f.is_finite()
    {
        if f <= 0.0 {
            Some(0)
        } else if f >= u64::MAX as f64 {
            Some(u64::MAX)
        } else {
            Some(f.floor() as u64)
        }
    } else {
        None
    }
}

/// Computes the monotonic positive-cache expiry for a verified TokenReview result, capping
/// `review_started + cache_ttl` by the token's JWT `exp` claim when present. Returns `None` when
/// caching is disabled, `cache_ttl` has already elapsed, or `exp <= now_unix`.
fn compute_positive_cache_expiry(
    review_started: Instant,
    cache_ttl: Duration,
    token_exp: Option<u64>,
) -> Option<Instant> {
    if cache_ttl.is_zero() {
        return None;
    }
    let now = Instant::now();
    let ttl_expires_at = review_started
        .checked_add(cache_ttl)
        .filter(|&exp| exp > now)?;

    let Some(exp_unix) = token_exp else {
        return Some(ttl_expires_at);
    };
    let now_unix = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    let remaining = Duration::from_secs(exp_unix)
        .checked_sub(now_unix)
        .filter(|d| !d.is_zero())?;

    let capped = match now.checked_add(remaining) {
        Some(exp_instant) => ttl_expires_at.min(exp_instant),
        None => ttl_expires_at,
    };
    (capped > now).then_some(capped)
}

/// Async Kubernetes `TokenReview` verifier with compact JWT pre-filtering, bounded SHA-256-keyed
/// positive and short-lived negative (`InvalidCredential` only) caches, per-digest singleflight
/// miss deduplication, bounded outbound concurrency, and short-lived projected ServiceAccount
/// token caching with HTTP 401 rotation retry.
pub struct K8sTokenReviewValidator {
    endpoint_url: String,
    audience: String,
    sa_token_file: Option<PathBuf>,
    allowed_service_accounts: HashSet<String>,
    cache_ttl: Duration,
    negative_cache_ttl: Duration,
    max_in_flight: usize,
    permit_acquire_timeout: Duration,
    client: reqwest::Client,
    caches: Mutex<TokenReviewCaches>,
    in_flight: Mutex<HashMap<[u8; 32], InFlightTokenReview>>,
    next_flight_id: AtomicU64,
    in_flight_semaphore: tokio::sync::Semaphore,
    sa_token_cache: Mutex<Option<CachedSaToken>>,
    sa_token_reload_lock: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for K8sTokenReviewValidator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("K8sTokenReviewValidator")
            .field("endpoint_url", &self.endpoint_url)
            .field("audience", &self.audience)
            .field("sa_token_file", &self.sa_token_file)
            .field("allowed_service_accounts", &self.allowed_service_accounts)
            .finish()
    }
}

impl K8sTokenReviewValidator {
    pub fn new(config: K8sTokenReviewConfig) -> Result<Self, String> {
        Self::with_cache_ttls(
            config,
            DEFAULT_TOKENREVIEW_CACHE_TTL,
            DEFAULT_TOKENREVIEW_NEGATIVE_CACHE_TTL,
        )
    }

    pub fn with_cache_ttl(
        config: K8sTokenReviewConfig,
        cache_ttl: Duration,
    ) -> Result<Self, String> {
        Self::with_cache_ttls(config, cache_ttl, DEFAULT_TOKENREVIEW_NEGATIVE_CACHE_TTL)
    }

    pub fn with_cache_ttls(
        config: K8sTokenReviewConfig,
        cache_ttl: Duration,
        negative_cache_ttl: Duration,
    ) -> Result<Self, String> {
        let endpoint_url = normalize_tokenreview_url(&config.url)?;
        if config.audience.bytes().any(|b| b.is_ascii_control()) {
            return Err(
                "Kubernetes TokenReview audience must not contain ASCII control characters"
                    .to_string(),
            );
        }
        let audience = config.audience.trim().to_string();
        if audience.is_empty() {
            return Err("Kubernetes TokenReview audience must not be empty".to_string());
        }
        let initial_sa_token = match &config.sa_token_file {
            Some(sa_path) => {
                // Fail fast on missing/malformed projected token paths at startup and warm the
                // short-lived in-memory cache (rotated dynamically on TTL expiry or HTTP 401).
                let token = Arc::new(ScrubbedToken::new(read_sa_token_file(sa_path)?));
                Some(CachedSaToken {
                    token,
                    fetched_at: Instant::now(),
                })
            }
            None => None,
        };
        let mut allowed_service_accounts = HashSet::new();
        for raw_sa in &config.allowed_service_accounts {
            allowed_service_accounts.insert(normalize_allowed_service_account(raw_sa)?);
        }
        let client = build_http_client(config.ca_cert.as_deref())?;
        let positive_capacity = NonZeroUsize::new(TOKENREVIEW_CACHE_CAPACITY)
            .expect("TOKENREVIEW_CACHE_CAPACITY is non-zero");
        let negative_capacity = NonZeroUsize::new(TOKENREVIEW_NEGATIVE_CACHE_CAPACITY)
            .expect("TOKENREVIEW_NEGATIVE_CACHE_CAPACITY is non-zero");
        Ok(Self {
            endpoint_url,
            audience,
            sa_token_file: config.sa_token_file,
            allowed_service_accounts,
            cache_ttl,
            negative_cache_ttl,
            max_in_flight: MAX_IN_FLIGHT_TOKENREVIEWS,
            permit_acquire_timeout: HTTP_REQUEST_TIMEOUT,
            client,
            caches: Mutex::new(TokenReviewCaches {
                positive: LruCache::new(positive_capacity),
                negative: LruCache::new(negative_capacity),
            }),
            in_flight: Mutex::new(HashMap::new()),
            next_flight_id: AtomicU64::new(0),
            in_flight_semaphore: tokio::sync::Semaphore::new(MAX_CONCURRENT_TOKENREVIEWS),
            sa_token_cache: Mutex::new(initial_sa_token),
            sa_token_reload_lock: tokio::sync::Mutex::new(()),
        })
    }

    #[cfg(test)]
    pub(super) fn with_limits_for_test(
        config: K8sTokenReviewConfig,
        cache_ttl: Duration,
        max_concurrent: usize,
        max_in_flight: usize,
        permit_acquire_timeout: Duration,
    ) -> Result<Self, String> {
        let mut validator = Self::with_cache_ttl(config, cache_ttl)?;
        validator.max_in_flight = max_in_flight;
        validator.permit_acquire_timeout = permit_acquire_timeout;
        validator.in_flight_semaphore = tokio::sync::Semaphore::new(max_concurrent);
        Ok(validator)
    }

    #[cfg(test)]
    pub(super) fn in_flight_len(&self) -> usize {
        self.in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn endpoint_url(&self) -> &str {
        &self.endpoint_url
    }

    fn lookup_cached(&self, token_digest: &[u8; 32]) -> Option<Result<VerifiedAuth, VerifyError>> {
        let check_pos = !self.cache_ttl.is_zero();
        let check_neg = !self.negative_cache_ttl.is_zero();
        if !check_pos && !check_neg {
            return None;
        }
        let now = Instant::now();
        let mut caches = self.caches.lock().unwrap_or_else(|e| e.into_inner());
        if check_pos && let Some(entry) = caches.positive.get(token_digest) {
            if entry.expires_at > now {
                let verified = VerifiedAuth {
                    identity: entry.identity.clone(),
                    stable_caller_key: entry.stable_caller_key.clone(),
                    valid_until: Some(entry.expires_at),
                };
                caches.negative.pop(token_digest);
                return Some(Ok(verified));
            }
            caches.positive.pop(token_digest);
        }
        if check_neg && let Some(entry) = caches.negative.get(token_digest) {
            if entry.expires_at > now {
                return Some(Err(VerifyError::InvalidCredential(
                    entry.reason.message().to_string(),
                )));
            }
            caches.negative.pop(token_digest);
        }
        None
    }

    fn build_verified_auth(
        &self,
        identity: CallerIdentity,
        valid_until: Option<Instant>,
    ) -> VerifiedAuth {
        let stable_caller_key =
            compute_stable_caller_key(&identity, &self.endpoint_url, Some(&self.audience));
        VerifiedAuth {
            identity,
            stable_caller_key,
            valid_until,
        }
    }

    async fn load_sa_token(
        &self,
        sa_path: &Path,
        rejected_token: Option<&Arc<ScrubbedToken>>,
    ) -> Result<(Arc<ScrubbedToken>, bool), VerifyError> {
        if rejected_token.is_none() {
            let cache = self
                .sa_token_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = cache.as_ref()
                && cached.fetched_at.elapsed() < SA_TOKEN_CACHE_TTL
            {
                return Ok((Arc::clone(&cached.token), true));
            }
        }

        let _reload_guard = match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => {
                return Err(VerifyError::DeadlineExceeded(
                    "gRPC deadline expired waiting for ServiceAccount token reload lock"
                        .to_string(),
                ));
            }
            Some(rem) => match tokio::time::timeout(rem, self.sa_token_reload_lock.lock()).await {
                Ok(guard) => guard,
                Err(_) => {
                    return Err(VerifyError::DeadlineExceeded(
                        "gRPC deadline exceeded waiting for ServiceAccount token reload lock"
                            .to_string(),
                    ));
                }
            },
            None => self.sa_token_reload_lock.lock().await,
        };
        {
            let cache = self
                .sa_token_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = cache.as_ref()
                && cached.fetched_at.elapsed() < SA_TOKEN_CACHE_TTL
            {
                match rejected_token {
                    None => return Ok((Arc::clone(&cached.token), true)),
                    Some(rejected) if !Arc::ptr_eq(&cached.token, rejected) => {
                        return Ok((Arc::clone(&cached.token), false));
                    }
                    Some(_) => {}
                }
            }
        }

        let read_res = match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => {
                return Err(VerifyError::DeadlineExceeded(
                    "gRPC deadline expired reading ServiceAccount token file".to_string(),
                ));
            }
            Some(rem) => match tokio::time::timeout(rem, read_sa_token_file_async(sa_path)).await {
                Ok(res) => res,
                Err(_) => {
                    return Err(VerifyError::DeadlineExceeded(
                        "gRPC deadline exceeded reading ServiceAccount token file".to_string(),
                    ));
                }
            },
            None => read_sa_token_file_async(sa_path).await,
        };

        match read_res {
            Ok(fresh_raw) => {
                let token = Arc::new(ScrubbedToken::new(fresh_raw));
                let mut cache = self
                    .sa_token_cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                *cache = Some(CachedSaToken {
                    token: Arc::clone(&token),
                    fetched_at: Instant::now(),
                });
                Ok((token, false))
            }
            Err(err) => {
                if let Some(rejected) = rejected_token {
                    let mut cache = self
                        .sa_token_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if cache
                        .as_ref()
                        .is_some_and(|cached| Arc::ptr_eq(&cached.token, rejected))
                    {
                        *cache = None;
                    }
                }
                Err(VerifyError::Backend(err))
            }
        }
    }

    async fn send_tokenreview_request(
        &self,
        payload: &TokenReviewRequest<'_>,
        sa_token: Option<&ScrubbedToken>,
    ) -> Result<reqwest::Response, VerifyError> {
        let timeout = effective_http_timeout(HTTP_REQUEST_TIMEOUT)?;
        let mut req = self
            .client
            .post(&self.endpoint_url)
            .timeout(timeout)
            .json(payload);
        if let Some(sa_token) = sa_token {
            req = req.bearer_auth(sa_token.as_str());
        }
        let res = match tokio::time::timeout(timeout, req.send()).await {
            Ok(res) => res,
            Err(_) => {
                return if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
                    Err(VerifyError::DeadlineExceeded(
                        "gRPC deadline exceeded during Kubernetes TokenReview request".to_string(),
                    ))
                } else {
                    Err(VerifyError::Backend(
                        "Kubernetes TokenReview request timed out".to_string(),
                    ))
                };
            }
        };
        res.map_err(|e| {
            if e.is_timeout()
                && crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero())
            {
                VerifyError::DeadlineExceeded(
                    "gRPC deadline exceeded during Kubernetes TokenReview request".to_string(),
                )
            } else {
                VerifyError::Backend(format!("Kubernetes TokenReview request failed: {e}"))
            }
        })
    }

    async fn execute_tokenreview(&self, token: &str) -> Result<CallerIdentity, TokenReviewFailure> {
        let map_verify_err = |err: VerifyError| match err {
            VerifyError::DeadlineExceeded(msg) => TokenReviewFailure::DeadlineExceeded(msg),
            VerifyError::Backend(msg) | VerifyError::InvalidCredential(msg) => {
                TokenReviewFailure::Backend(msg)
            }
        };
        let payload = TokenReviewRequest {
            api_version: "authentication.k8s.io/v1",
            kind: "TokenReview",
            spec: TokenReviewSpec {
                token,
                audiences: [self.audience.as_str()],
            },
        };

        let resp = if let Some(sa_path) = &self.sa_token_file {
            let (sa_token, used_cached) = self
                .load_sa_token(sa_path, None)
                .await
                .map_err(map_verify_err)?;
            let first_resp = self
                .send_tokenreview_request(&payload, Some(sa_token.as_ref()))
                .await
                .map_err(map_verify_err)?;
            if first_resp.status() == reqwest::StatusCode::UNAUTHORIZED && used_cached {
                let (refreshed_token, _) = self
                    .load_sa_token(sa_path, Some(&sa_token))
                    .await
                    .map_err(map_verify_err)?;
                if refreshed_token.as_str() != sa_token.as_str() {
                    self.send_tokenreview_request(&payload, Some(refreshed_token.as_ref()))
                        .await
                        .map_err(map_verify_err)?
                } else {
                    first_resp
                }
            } else {
                first_resp
            }
        } else {
            self.send_tokenreview_request(&payload, None)
                .await
                .map_err(map_verify_err)?
        };

        if !resp.status().is_success() {
            return Err(TokenReviewFailure::Backend(format!(
                "Kubernetes TokenReview returned HTTP {}",
                resp.status().as_u16()
            )));
        }

        let review: TokenReviewResponse =
            read_bounded_json(resp, MAX_HTTP_BODY_BYTES, "Kubernetes TokenReview")
                .await
                .map_err(map_verify_err)?;
        let status = review.status.ok_or_else(|| {
            TokenReviewFailure::Backend(
                "Kubernetes TokenReview response missing status".to_string(),
            )
        })?;
        if !status.authenticated {
            let reason = status
                .error
                .unwrap_or_else(|| "token not authenticated".to_string());
            return Err(TokenReviewFailure::InvalidCredential {
                reason: NegativeReason::NotAuthenticated,
                detail: format!("Kubernetes TokenReview rejected token: {reason}"),
            });
        }
        if !status
            .audiences
            .as_deref()
            .is_some_and(|audiences| audiences.iter().any(|aud| aud == &self.audience))
        {
            return Err(TokenReviewFailure::InvalidCredential {
                reason: NegativeReason::AudienceMismatch,
                detail: NegativeReason::AudienceMismatch.message().to_string(),
            });
        }
        let user = status.user.ok_or_else(|| {
            TokenReviewFailure::Backend(
                "Kubernetes TokenReview response missing status.user".to_string(),
            )
        })?;
        let subject = validate_identity_text(&user.username, "status.user.username")
            .map_err(TokenReviewFailure::Backend)?;
        if !self.allowed_service_accounts.is_empty()
            && !self.allowed_service_accounts.contains(&subject)
        {
            // Negative-caching `ServiceAccountNotAllowed` is safe under
            // `docs/decisions/access-control.md`: `allowed_service_accounts` is immutable
            // startup configuration for the lifetime of this validator (not a dynamic per-repo
            // ACL), so a disallowed ServiceAccount token cannot become permitted without a
            // restart, and short-TTL negative caching shields the Kubernetes API server from
            // repeated `TokenReview` traffic by disallowed pods.
            return Err(TokenReviewFailure::InvalidCredential {
                reason: NegativeReason::ServiceAccountNotAllowed,
                detail: format!(
                    "Kubernetes ServiceAccount '{subject}' is not in allowed service accounts"
                ),
            });
        }
        let actor_uid = match user.uid {
            Some(uid) => {
                if uid.bytes().any(|b| b.is_ascii_control()) {
                    return Err(TokenReviewFailure::Backend(
                        "invalid status.user.uid claim (contains ASCII control characters)"
                            .to_string(),
                    ));
                }
                let trimmed = uid.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(
                        validate_identity_text(trimmed, "status.user.uid")
                            .map_err(TokenReviewFailure::Backend)?,
                    )
                }
            }
            None => None,
        };

        Ok(CallerIdentity {
            subject,
            actor_uid,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        })
    }

    pub(super) async fn verify_detailed(&self, token: &str) -> Result<VerifiedAuth, VerifyError> {
        // Reject non-JWT tokens locally before hashing, cache lookup/insertion, or claiming an
        // in-flight slot so distinct junk tokens cannot saturate TokenReview concurrency or evict
        // negative cache entries.
        if !has_compact_jwt_shape(token) {
            return Err(VerifyError::InvalidCredential(
                "Kubernetes ServiceAccount token is not a compact signed JWT".to_string(),
            ));
        }
        let token_digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        loop {
            if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
                return Err(VerifyError::DeadlineExceeded(
                    "gRPC deadline expired before Kubernetes TokenReview".to_string(),
                ));
            }
            if let Some(cached) = self.lookup_cached(&token_digest) {
                return cached;
            }

            let flight_role = {
                let mut in_flight = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(existing) = in_flight.get(&token_digest) {
                    Err(existing.rx.clone())
                } else {
                    if in_flight.len() >= self.max_in_flight {
                        return Err(VerifyError::Backend(
                            "Kubernetes TokenReview in-flight limit reached".to_string(),
                        ));
                    }
                    let flight_id = self.next_flight_id.fetch_add(1, Ordering::Relaxed);
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    in_flight.insert(token_digest, InFlightTokenReview { id: flight_id, rx });
                    Ok(TokenReviewFlightGuard {
                        in_flight: &self.in_flight,
                        digest: token_digest,
                        flight_id,
                        tx: Some(tx),
                    })
                }
            };

            match flight_role {
                Err(mut rx) => {
                    let coalesced = loop {
                        if let Some(res) = rx.borrow_and_update().clone() {
                            break Some(res);
                        }
                        let changed = match crate::resilience::remaining_rpc_deadline() {
                            Some(rem) if rem.is_zero() => {
                                return Err(VerifyError::DeadlineExceeded(
                                    "gRPC deadline expired waiting for coalesced TokenReview"
                                        .to_string(),
                                ));
                            }
                            Some(rem) => match tokio::time::timeout(rem, rx.changed()).await {
                                Ok(res) => res,
                                Err(_) => {
                                    return Err(VerifyError::DeadlineExceeded(
                                        "gRPC deadline exceeded waiting for coalesced TokenReview"
                                            .to_string(),
                                    ));
                                }
                            },
                            None => rx.changed().await,
                        };
                        if changed.is_err() {
                            break rx.borrow_and_update().clone();
                        }
                    };
                    if let Some(res) = coalesced {
                        return res;
                    }
                    // Leader was cancelled before completing; retry so a waiter can take over.
                }
                Ok(guard) => {
                    // Re-check caches once after claiming leadership to close the narrow race where
                    // a prior leader populated a cache and exited `in_flight` right before we
                    // acquired `in_flight`.
                    if let Some(cached) = self.lookup_cached(&token_digest) {
                        guard.complete(cached.clone());
                        return cached;
                    }

                    let permit_timeout = match effective_http_timeout(self.permit_acquire_timeout) {
                        Ok(t) => t,
                        Err(err) => {
                            // Drop guard without completing so coalesced waiters with larger
                            // deadlines promote a new leader instead of inheriting our deadline.
                            drop(guard);
                            return Err(err);
                        }
                    };
                    let review_started = Instant::now();
                    let result = match tokio::time::timeout(
                        permit_timeout,
                        self.in_flight_semaphore.acquire(),
                    )
                    .await
                    {
                        Ok(Ok(_permit)) => self.execute_tokenreview(token).await,
                        Ok(Err(_)) => Err(TokenReviewFailure::Backend(
                            "Kubernetes TokenReview concurrency semaphore closed".to_string(),
                        )),
                        Err(_) => {
                            if crate::resilience::remaining_rpc_deadline()
                                .is_some_and(|r| r.is_zero())
                            {
                                Err(TokenReviewFailure::DeadlineExceeded(
                                    "gRPC deadline exceeded waiting for TokenReview concurrency permit"
                                        .to_string(),
                                ))
                            } else {
                                Err(TokenReviewFailure::Backend(
                                    "Kubernetes TokenReview concurrency queue timed out"
                                        .to_string(),
                                ))
                            }
                        }
                    };

                    let verified_result = match result {
                        Ok(identity) => {
                            let token_exp = extract_jwt_exp(token);
                            let valid_until = compute_positive_cache_expiry(
                                review_started,
                                self.cache_ttl,
                                token_exp,
                            );
                            let verified = self.build_verified_auth(identity, valid_until);
                            let mut caches = self.caches.lock().unwrap_or_else(|e| e.into_inner());
                            caches.negative.pop(&token_digest);
                            if let Some(expires_at) = valid_until {
                                caches.positive.put(
                                    token_digest,
                                    CachedTokenReview {
                                        identity: verified.identity.clone(),
                                        stable_caller_key: verified.stable_caller_key.clone(),
                                        expires_at,
                                    },
                                );
                            } else {
                                caches.positive.pop(&token_digest);
                            }
                            drop(caches);
                            Ok(verified)
                        }
                        Err(TokenReviewFailure::InvalidCredential { reason, detail }) => {
                            let mut caches = self.caches.lock().unwrap_or_else(|e| e.into_inner());
                            caches.positive.pop(&token_digest);
                            if !self.negative_cache_ttl.is_zero()
                                && let Some(expires_at) = review_started
                                    .checked_add(self.negative_cache_ttl)
                                    .filter(|&exp| exp > Instant::now())
                            {
                                caches.negative.put(
                                    token_digest,
                                    CachedNegativeTokenReview { reason, expires_at },
                                );
                            }
                            drop(caches);
                            Err(VerifyError::InvalidCredential(detail))
                        }
                        Err(TokenReviewFailure::Backend(reason)) => {
                            // Never cache backend or transport outages negatively so recovery is
                            // immediate once the Kubernetes API server responds again.
                            Err(VerifyError::Backend(reason))
                        }
                        Err(TokenReviewFailure::DeadlineExceeded(reason)) => {
                            // Drop guard without publishing a local deadline error to coalesced
                            // waiters so they can elect a fresh leader under their own budgets,
                            // and never cache deadline expiries negatively.
                            drop(guard);
                            return Err(VerifyError::DeadlineExceeded(reason));
                        }
                    };
                    guard.complete(verified_result.clone());
                    return verified_result;
                }
            }
        }
    }

    /// Verifies `token` via Kubernetes `TokenReview`, serving fresh positive hits from cache.
    pub async fn verify(&self, token: &str) -> Result<CallerIdentity, String> {
        self.verify_detailed(token)
            .await
            .map(|verified| verified.identity)
            .map_err(VerifyError::into_message)
    }
}
