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

//! Authentication, OIDC/Kubernetes token verification, and actor policy for `jj-server`.
//!
//! # Authority and Crash-Safety Ordering
//! [`ServerAuthLayer`] and [`BearerAuthInterceptor`] execute at the `tonic` service boundary
//! before any `Store` read or write runs, rejecting unauthenticated or unauthorized callers
//! before touching backend storage and inserting verified [`CallerIdentity`] into request
//! extensions. Service handlers reach `CompositeStore` exclusively through
//! [`AuthorizedStoreFactory`] / [`AuthorizedStore`], enforcing repository-suffix and commit
//! actor-attribution invariants unconditionally at the storage boundary.
//!
//! # Concurrency and Merge Invariants
//! Static tokens are SHA-256 hashed and compared in constant time across all configured secrets.
//! OIDC JWKS fetches and refreshes serialize behind a singleflight mutex with cooldown backoff so
//! unknown-`kid` bursts and IDP outages cannot DoS the IDP; Kubernetes `TokenReview` deduplicates
//! concurrent misses per digest, bounds concurrency, rotates projected SA tokens on HTTP 401, and
//! caches positive and invalid-credential results in bounded LRUs (never caching outages).
//! Per-backend rate limiters cap outage `warn!` logs so sustained failures cannot flood logs.
//!
//! # Cross-Process and RPC Boundaries
//! `/grpc.health.v1.Health/*` stays open; `worker-for-actor` allows only read-only RPCs. Auth
//! backend outages return `UNAVAILABLE` (never `UNAUTHENTICATED`) so daemon callers are not
//! evicted during IDP outages. On successful OIDC/`TokenReview` RPCs, emits `x-jj-server-caller-key`
//! and `x-jj-server-caller-ttl-secs` (`<= 30s`) across rotations (omitted on static tokens or errors).
//! Non-loopback binds fail closed unless auth or `--allow-unauthenticated` is set.

use std::future::Future;
use std::io::Read as _;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Once};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use jj_server_common::MAX_ACTOR_EXTERNAL_ID_LEN;
use serde::de::DeserializeOwned;
use sha2::{Digest as _, Sha256};
use tonic::Status;
use tracing::{debug, warn};

pub mod acl;
mod authorized_store;
mod bearer;
pub mod commit_token;
mod oidc;
#[cfg(test)]
mod tests;
mod tokenreview;

pub use acl::ProjectAccessPolicy;
pub(crate) use authorized_store::parse_repo_project_mismatch_actual;
pub use authorized_store::{AuthorizedStore, AuthorizedStoreFactory, ReadAccess, WriteAccess};
pub use bearer::{
    BearerAuthInterceptor, MAX_BEARER_TOKEN_BYTES, enforce_bind_auth_policy, is_loopback_host,
    load_tokens_from_file, resolve_listen_addrs, scrub_tokens,
};
use bearer::{ScrubbedToken, extract_http_bearer_token};
pub use commit_token::{
    COMMIT_TOKEN_HEADER, COMMIT_TOKEN_PREFIX, CommitTokenAuthority, CommitTokenClaims,
    CommitTokenScope, DEFAULT_COMMIT_TOKEN_TTL_SECONDS, MAX_COMMIT_TOKEN_TTL_SECONDS,
    is_commit_scoped_allowed_path, is_commit_scoped_token,
};
pub use oidc::{OidcAuthConfig, OidcValidator};
pub use tokenreview::{K8sTokenReviewConfig, K8sTokenReviewValidator};

/// Upper bound on an incoming Bearer credential (JWT or Kubernetes ServiceAccount token) in
/// [`ServerAuthLayer`].
pub const MAX_AUTH_TOKEN_BYTES: usize = 16 * 1024;

/// `Commit.external_ids` key storing the verified caller subject (`sub` or K8s username).
pub const ACTOR_SUB_EXTERNAL_ID_KEY: &str = "actor-sub";

/// `Commit.external_ids` key storing the verified actor or ServiceAccount UID when present.
pub const ACTOR_UID_EXTERNAL_ID_KEY: &str = "actor-uid";

const MAX_CA_CERT_FILE_BYTES: u64 = 1024 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 1024 * 1024;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
// Cap outage warnings to at most once every 30s per auth backend so sustained IDP or API-server
// failures keep operators informed without flooding logs on every rejected request.
const BACKEND_WARN_LOG_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug)]
struct BackendWarnRateLimiterState {
    last_logged: Option<Instant>,
    suppressed: u64,
}

/// Per-backend rate limiter for `VerifyError::Backend` `warn!` logs.
///
/// A short mutex critical section (no I/O, no logging, poison-recovering) keeps `last_logged` and
/// `suppressed` strictly linearizable together with exact `Duration` precision, avoiding the
/// split-state window-boundary count races of separate timestamp/counter atomics.
#[derive(Debug)]
pub(super) struct BackendWarnRateLimiter {
    interval: Duration,
    state: Mutex<BackendWarnRateLimiterState>,
}

impl BackendWarnRateLimiter {
    pub(super) fn new(interval: Duration) -> Self {
        Self {
            interval,
            state: Mutex::new(BackendWarnRateLimiterState {
                last_logged: None,
                suppressed: 0,
            }),
        }
    }

    /// Records a backend failure at `now`.
    ///
    /// Returns `Some(suppressed)` when the caller should emit a `warn!` log (carrying how many
    /// failures were suppressed since the previous warning), or `None` when the warning is
    /// suppressed inside the active rate-limit window.
    pub(super) fn record_at(&self, now: Instant) -> Option<u64> {
        if self.interval.is_zero() {
            return Some(0);
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match state.last_logged {
            None => {
                state.last_logged = Some(now);
                Some(0)
            }
            Some(last) => {
                if now
                    .checked_duration_since(last)
                    .is_some_and(|elapsed| elapsed >= self.interval)
                {
                    state.last_logged = Some(now);
                    Some(std::mem::replace(&mut state.suppressed, 0))
                } else {
                    state.suppressed = state.suppressed.saturating_add(1);
                    None
                }
            }
        }
    }

    fn record(&self) -> Option<u64> {
        self.record_at(Instant::now())
    }

    #[cfg(test)]
    pub(super) fn has_logged(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last_logged
            .is_some()
    }

    #[cfg(test)]
    pub(super) fn suppressed_count(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .suppressed
    }
}

fn log_backend_failure(limiter: &BackendWarnRateLimiter, backend: &str, reason: &str) {
    match limiter.record() {
        Some(0) => {
            warn!("{backend} backend failure: {reason}");
        }
        Some(suppressed) => {
            let plural = if suppressed == 1 { "" } else { "s" };
            warn!(
                suppressed,
                "{backend} backend failure (suppressed {suppressed} similar failure{plural} since last warning): {reason}"
            );
        }
        None => {
            debug!("{backend} backend failure (rate-limited): {reason}");
        }
    }
}

/// Distinguishes how a gRPC caller was authenticated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CallerKind {
    StaticToken,
    OidcActor,
    OidcUser,
    K8sServiceAccount,
    CommitScoped,
}

impl CallerKind {
    /// Returns a stable lowercase label for structured audit logs and diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StaticToken => "static_token",
            Self::OidcActor => "oidc_actor",
            Self::OidcUser => "oidc_user",
            Self::K8sServiceAccount => "k8s_service_account",
            Self::CommitScoped => "commit_scoped",
        }
    }
}

/// Verified identity attached to gRPC request extensions by [`ServerAuthLayer`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CallerIdentity {
    pub subject: String,
    pub actor_uid: Option<String>,
    pub actor_name: Option<String>,
    pub atespace: Option<String>,
    pub is_worker_for_actor: bool,
    pub kind: CallerKind,
}

/// Internal authentication result carrying both [`CallerIdentity`] and the optional
/// server-derived stable cache principal key + monotonic validity deadline for rotating
/// OIDC / Kubernetes credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct VerifiedAuth {
    pub(super) identity: CallerIdentity,
    pub(super) stable_caller_key: Option<String>,
    /// Monotonic deadline until which this authenticated credential remains positively valid for
    /// daemon cache scoping. Re-evaluated after `inner.call(req)` completes so slow or streaming
    /// RPCs never emit stale pre-RPC TTLs; `None` emits `x-jj-server-caller-ttl-secs: 0`.
    pub(super) valid_until: Option<Instant>,
}

/// Computes the 64-character lowercase hex SHA-256 stable cache key for a cryptographically
/// verified OIDC or Kubernetes caller identity. Returns `None` for static Bearer tokens so
/// distinct static tokens remain isolated by their raw token fingerprint.
pub(super) fn compute_stable_caller_key(
    identity: &CallerIdentity,
    authority: &str,
    audience: Option<&str>,
) -> Option<String> {
    let kind_tag = match identity.kind {
        CallerKind::StaticToken | CallerKind::CommitScoped => return None,
        CallerKind::OidcActor => "oidc-actor",
        CallerKind::OidcUser => "oidc-user",
        CallerKind::K8sServiceAccount => "k8s-sa",
    };
    let write_str = |h: &mut Sha256, s: &str| {
        h.update((s.len() as u64).to_be_bytes());
        h.update(s.as_bytes());
    };
    let write_opt = |h: &mut Sha256, opt: Option<&str>| match opt {
        Some(s) => {
            h.update([1u8]);
            write_str(h, s);
        }
        None => h.update([0u8]),
    };

    let mut hasher = Sha256::new();
    hasher.update(b"jj-server-caller-key-v1\0");
    write_str(&mut hasher, kind_tag);
    write_str(&mut hasher, authority);
    write_opt(&mut hasher, audience);
    write_str(&mut hasher, &identity.subject);
    write_opt(&mut hasher, identity.actor_uid.as_deref());
    write_opt(&mut hasher, identity.actor_name.as_deref());
    write_opt(&mut hasher, identity.atespace.as_deref());
    hasher.update([u8::from(identity.is_worker_for_actor)]);
    Some(hex::encode(hasher.finalize()))
}

/// Combined server authentication configuration spanning static tokens, OIDC, and Kubernetes
/// `TokenReview`.
#[derive(Clone, Debug, Default)]
pub struct ServerAuthConfig {
    pub static_tokens: BearerAuthInterceptor,
    pub oidc: Option<OidcAuthConfig>,
    pub k8s_tokenreview: Option<K8sTokenReviewConfig>,
}

impl ServerAuthConfig {
    /// Returns `true` when any bearer authentication backend (static tokens, OIDC, or Kubernetes
    /// `TokenReview`) is enabled.
    ///
    /// Note that this excludes [`CommitTokenAuthority`], which is attached separately to
    /// [`ServerAuthLayer`]. Prefer [`ServerAuthLayer::is_enabled`] when checking whether the
    /// constructed auth layer enforces authentication.
    pub fn is_enabled(&self) -> bool {
        self.static_tokens.is_enabled() || self.oidc.is_some() || self.k8s_tokenreview.is_some()
    }

    /// Returns `true` when OIDC actor `repo_id` suffix enforcement is enabled.
    pub fn enforce_actor_repo_suffix(&self) -> bool {
        self.oidc
            .as_ref()
            .is_some_and(|oidc| oidc.enforce_actor_repo_suffix)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum VerifyError {
    InvalidCredential(String),
    Backend(String),
    DeadlineExceeded(String),
}

impl VerifyError {
    fn into_message(self) -> String {
        match self {
            Self::InvalidCredential(msg) | Self::Backend(msg) | Self::DeadlineExceeded(msg) => msg,
        }
    }
}

fn effective_http_timeout(default_timeout: Duration) -> Result<Duration, VerifyError> {
    match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => Err(VerifyError::DeadlineExceeded(
            "gRPC deadline expired before outbound auth request".to_string(),
        )),
        Some(rem) => Ok(default_timeout.min(rem)),
        None => Ok(default_timeout),
    }
}

fn ensure_crypto_providers() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        // Workspace feature unification enables both `ring` and `aws-lc-rs` on rustls 0.23,
        // so install ring once to match `jj-server-lib` and `jj-server-daemon`.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
    });
}

fn validate_endpoint_url(
    raw: &str,
    label: &str,
    allow_query: bool,
) -> Result<(String, url::Url), String> {
    if raw.bytes().any(|b| b.is_ascii_control()) {
        return Err(format!(
            "{label} URL must not contain ASCII control characters"
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("{label} must not be empty"));
    }
    let parsed =
        url::Url::parse(trimmed).map_err(|e| format!("invalid {label} URL '{trimmed}': {e}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!("{label} URL must not contain embedded credentials"));
    }
    if !allow_query && parsed.query().is_some() {
        return Err(format!("{label} URL must not contain a query string"));
    }
    if parsed.fragment().is_some() {
        return Err(format!("{label} URL must not contain a URL fragment"));
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| format!("{label} URL '{trimmed}' must include a host"))?;
    match parsed.scheme() {
        "https" => {}
        "http" if is_loopback_host(host) => {}
        "http" => {
            return Err(format!(
                "refusing plaintext http:// {label} URL for non-loopback host '{host}'; use https://"
            ));
        }
        other => {
            return Err(format!(
                "unsupported scheme '{other}' in {label} URL (expected https:// or loopback http://)"
            ));
        }
    }
    Ok((trimmed.to_string(), parsed))
}

fn build_http_client(ca_cert: Option<&Path>) -> Result<reqwest::Client, String> {
    ensure_crypto_providers();
    let mut builder = reqwest::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .timeout(HTTP_REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none());

    if let Some(ca_path) = ca_cert {
        let file = std::fs::File::open(ca_path)
            .map_err(|e| format!("failed to read CA cert '{}': {e}", ca_path.display()))?;
        let mut pem_bytes = Vec::new();
        file.take(MAX_CA_CERT_FILE_BYTES + 1)
            .read_to_end(&mut pem_bytes)
            .map_err(|e| format!("failed to read CA cert '{}': {e}", ca_path.display()))?;
        if pem_bytes.len() as u64 > MAX_CA_CERT_FILE_BYTES {
            return Err(format!(
                "CA cert '{}' exceeds maximum size of {MAX_CA_CERT_FILE_BYTES} bytes",
                ca_path.display()
            ));
        }
        let certs = reqwest::Certificate::from_pem_bundle(&pem_bytes)
            .map_err(|e| format!("invalid PEM CA bundle '{}': {e}", ca_path.display()))?;
        if certs.is_empty() {
            return Err(format!(
                "CA cert '{}' contains no PEM certificates",
                ca_path.display()
            ));
        }
        builder = builder.tls_certs_only(certs);
    }

    builder
        .build()
        .map_err(|e| format!("failed to construct HTTP client: {e}"))
}

async fn read_bounded_json<T: DeserializeOwned>(
    mut resp: reqwest::Response,
    max_bytes: usize,
    label: &str,
) -> Result<T, VerifyError> {
    if let Some(len) = resp.content_length()
        && len > max_bytes as u64
    {
        return Err(VerifyError::Backend(format!(
            "{label} response exceeds maximum size of {max_bytes} bytes"
        )));
    }
    let mut buf = Vec::new();
    loop {
        let next = match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => {
                return Err(VerifyError::DeadlineExceeded(format!(
                    "gRPC deadline expired while reading {label} response body"
                )));
            }
            Some(rem) => match tokio::time::timeout(rem, resp.chunk()).await {
                Ok(res) => res,
                Err(_) => {
                    return Err(VerifyError::DeadlineExceeded(format!(
                        "gRPC deadline exceeded while reading {label} response body"
                    )));
                }
            },
            None => resp.chunk().await,
        };
        let chunk = match next {
            Ok(Some(c)) => c,
            Ok(None) => break,
            Err(e) => {
                if e.is_timeout()
                    && crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero())
                {
                    return Err(VerifyError::DeadlineExceeded(format!(
                        "gRPC deadline exceeded while reading {label} response body"
                    )));
                }
                return Err(VerifyError::Backend(format!(
                    "failed to read {label} response body: {e}"
                )));
            }
        };
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(VerifyError::Backend(format!(
                "{label} response exceeds maximum size of {max_bytes} bytes"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&buf)
        .map_err(|e| VerifyError::Backend(format!("failed to parse {label} JSON: {e}")))
}

fn validate_identity_text(value: &str, field: &str) -> Result<String, String> {
    if value.is_empty()
        || value.trim().is_empty()
        || value.len() > MAX_ACTOR_EXTERNAL_ID_LEN
        || value.bytes().any(|b| b.is_ascii_control())
    {
        return Err(format!(
            "invalid {field} claim (must be 1..={MAX_ACTOR_EXTERNAL_ID_LEN} non-control UTF-8 bytes)"
        ));
    }
    Ok(value.to_string())
}

/// Extracts and validates an optional `x-jj-server-commit-token` header from incoming gRPC
/// metadata.
pub fn extract_commit_token_header(headers: &http::HeaderMap) -> Result<Option<String>, Status> {
    let mut values = headers.get_all(COMMIT_TOKEN_HEADER).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(Status::unauthenticated(
            "multiple x-jj-server-commit-token headers are not allowed",
        ));
    }
    if first.len() > MAX_BEARER_TOKEN_BYTES {
        return Err(Status::unauthenticated(
            "x-jj-server-commit-token header exceeds maximum length",
        ));
    }
    let raw = first.to_str().map_err(|_| {
        Status::unauthenticated("x-jj-server-commit-token header contains non-ASCII bytes")
    })?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Status::unauthenticated(
            "x-jj-server-commit-token header must not be empty",
        ));
    }
    Ok(Some(trimmed.to_string()))
}

/// Returns `true` when `path` targets the unauthenticated gRPC health service
/// (`/grpc.health.v1.Health/{Check,Watch}`).
pub fn is_health_check_path(path: &str) -> bool {
    matches!(
        path,
        "/grpc.health.v1.Health/Check" | "/grpc.health.v1.Health/Watch"
    )
}

/// Returns `true` when `path` is a known read-only JJ Server gRPC method.
///
/// Unknown services and methods fail closed (`false`) so `worker-for-actor` credentials can
/// never invoke mutating or newly introduced write endpoints.
pub fn is_read_only_grpc_path(path: &str) -> bool {
    matches!(
        path,
        "/jj_server.backend.BackendService/ReadCommit"
            | "/jj_server.backend.BackendService/ListCommits"
            | "/jj_server.backend.BackendService/ResolveCommitPrefix"
            | "/jj_server.backend.BackendService/ResolveChangePrefix"
            | "/jj_server.backend.BackendService/ReadTree"
            | "/jj_server.backend.BackendService/ReadFile"
            | "/jj_server.backend.BackendService/ReadSymlink"
            | "/jj_server.op_store.OpStoreService/ReadOperation"
            | "/jj_server.op_store.OpStoreService/ResolveOperationPrefix"
            | "/jj_server.op_store.OpStoreService/ReadView"
            | "/jj_server.op_store.OpStoreService/GetOpHeads"
            | "/jj_server.workspace.WorkspaceService/GetWorkspace"
            | "/jj_server.workspace.WorkspaceService/ListWorkspaces"
            | "/jj_server.workspace.WorkspaceService/CheckWorkingCopyChanges"
            | "/jj_server.v1.Workspaces/Query"
            | "/jj_server.v1.Workspaces/Checkout"
            | "/jj_server.v1.Workspaces/ReadTree"
            | "/jj_server.v1.Workspaces/ReadBlob"
            | "/jj_server.v1.Admin/GetStats"
    )
}

fn is_single_alnum_segment(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Enforces that OIDC actor callers only write to repositories matching the injective
/// `<alnum_prefix>_<atespace>_<actorName>` naming grammar:
///
/// - Both `atespace` and `actorName` claims must be present, non-empty, and contain no `'_'`
///   delimiter (DNS-1123 Kubernetes atespaces and actor names use `[a-z0-9-]`).
/// - `repo_id` must split on `'_'` into exactly three segments `[prefix, repo_atespace,
///   repo_actor]` where `prefix` is a non-empty ASCII alphanumeric segment,
///   `repo_atespace == atespace`, and `repo_actor == actorName`.
///
/// Because `'_'` is rejected in both claims and `repo_id` decomposes uniquely on `'_'` into three
/// parts, no two distinct `(atespace, actorName)` tuples can ever match the same `repo_id`.
///
/// Non-actor callers (`StaticToken`, `OidcUser`, `K8sServiceAccount`) and unauthenticated
/// callers are unaffected (this policy only confines `OidcActor` tokens and does not protect an
/// actor's repository from other authenticated identities), as are all callers when `enforce` is
/// `false`.
pub fn enforce_actor_repo_suffix(
    identity: Option<&CallerIdentity>,
    enforce: bool,
    repo_id: &str,
) -> Result<(), Status> {
    if !enforce {
        return Ok(());
    }
    let Some(caller) = identity else {
        return Ok(());
    };
    if caller.kind != CallerKind::OidcActor {
        return Ok(());
    }
    let Some(atespace) = caller
        .atespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(Status::permission_denied(
            "OIDC actor token is missing atespace claim required for repository writes",
        ));
    };
    let Some(actor_name) = caller
        .actor_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(Status::permission_denied(
            "OIDC actor token is missing actorName claim required for repository writes",
        ));
    };
    if atespace.contains('_') || actor_name.contains('_') {
        return Err(Status::permission_denied(
            "OIDC actor atespace and actorName claims must not contain '_'",
        ));
    }

    let mut parts = repo_id.split('_');
    let matches_format = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(prefix), Some(repo_atespace), Some(repo_actor), None) => {
            is_single_alnum_segment(prefix) && repo_atespace == atespace && repo_actor == actor_name
        }
        _ => false,
    };
    if matches_format {
        Ok(())
    } else {
        Err(Status::permission_denied(
            "OIDC actor is not authorized to write to this repository",
        ))
    }
}

/// Stamps server-verified `actor-sub` and optional `actor-uid` provenance entries into
/// `commit.external_ids`, unconditionally overwriting or clearing any client-supplied values so
/// callers cannot spoof actor attribution.
///
/// Because persisted commits are immutable content-addressed inserts, these entries record the
/// first uploader (when authenticated via OIDC or Kubernetes `TokenReview`; later duplicate
/// uploads keep the existing stored copy, and static-token or unauthenticated first uploads omit
/// attribution).
pub fn apply_commit_actor_attribution(
    identity: Option<&CallerIdentity>,
    commit: &mut jj_server_common::backend::Commit,
) {
    commit.external_ids.remove(ACTOR_SUB_EXTERNAL_ID_KEY);
    commit.external_ids.remove(ACTOR_UID_EXTERNAL_ID_KEY);

    let Some(caller) = identity else {
        return;
    };
    if !matches!(
        caller.kind,
        CallerKind::OidcActor | CallerKind::OidcUser | CallerKind::K8sServiceAccount
    ) {
        return;
    }

    if !caller.subject.is_empty() {
        commit.external_ids.insert(
            ACTOR_SUB_EXTERNAL_ID_KEY.to_string(),
            caller.subject.as_bytes().to_vec(),
        );
    }
    if let Some(uid) = caller
        .actor_uid
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        commit.external_ids.insert(
            ACTOR_UID_EXTERNAL_ID_KEY.to_string(),
            uid.as_bytes().to_vec(),
        );
    }
}

struct ServerAuthState {
    static_tokens: BearerAuthInterceptor,
    oidc: Option<OidcValidator>,
    k8s_tokenreview: Option<K8sTokenReviewValidator>,
    commit_tokens: Arc<CommitTokenAuthority>,
    oidc_backend_warn_limiter: BackendWarnRateLimiter,
    k8s_backend_warn_limiter: BackendWarnRateLimiter,
}

impl std::fmt::Debug for ServerAuthState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerAuthState")
            .field("static_tokens", &self.static_tokens)
            .field("oidc", &self.oidc)
            .field("k8s_tokenreview", &self.k8s_tokenreview)
            .field("commit_tokens", &self.commit_tokens)
            .finish_non_exhaustive()
    }
}

impl ServerAuthState {
    fn new(
        static_tokens: BearerAuthInterceptor,
        oidc: Option<OidcValidator>,
        k8s_tokenreview: Option<K8sTokenReviewValidator>,
        commit_tokens: Arc<CommitTokenAuthority>,
    ) -> Self {
        Self {
            static_tokens,
            oidc,
            k8s_tokenreview,
            commit_tokens,
            oidc_backend_warn_limiter: BackendWarnRateLimiter::new(BACKEND_WARN_LOG_INTERVAL),
            k8s_backend_warn_limiter: BackendWarnRateLimiter::new(BACKEND_WARN_LOG_INTERVAL),
        }
    }

    fn is_enabled(&self) -> bool {
        self.static_tokens.is_enabled()
            || self.oidc.is_some()
            || self.k8s_tokenreview.is_some()
            || self.commit_tokens.is_configured()
    }

    fn enforce_actor_repo_suffix(&self) -> bool {
        self.oidc
            .as_ref()
            .is_some_and(OidcValidator::enforce_actor_repo_suffix)
    }

    async fn authenticate_bearer_token(&self, token: &str) -> Result<VerifiedAuth, Status> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(Status::deadline_exceeded("request deadline exceeded"));
        }
        if self.static_tokens.verify_token_str(token) {
            return Ok(VerifiedAuth {
                identity: CallerIdentity {
                    subject: "static-bearer-token".to_string(),
                    actor_uid: None,
                    actor_name: None,
                    atespace: None,
                    is_worker_for_actor: false,
                    kind: CallerKind::StaticToken,
                },
                stable_caller_key: None,
                valid_until: None,
            });
        }

        if let Some(oidc) = &self.oidc
            && oidc.unverified_issuer_matches(token)
        {
            // Tokens claiming the configured OIDC issuer are authoritative for the OIDC
            // validator and must never fall through to Kubernetes TokenReview (which does
            // not parse actor or worker-for-actor claims).
            return match oidc.verify_detailed(token).await {
                Ok(verified) => Ok(verified),
                Err(VerifyError::DeadlineExceeded(reason)) => {
                    debug!("OIDC JWT verification exceeded RPC deadline: {reason}");
                    Err(Status::deadline_exceeded("request deadline exceeded"))
                }
                Err(VerifyError::Backend(reason)) => {
                    log_backend_failure(
                        &self.oidc_backend_warn_limiter,
                        "OIDC JWT verification",
                        &reason,
                    );
                    Err(Status::unavailable(
                        "authentication backend temporarily unavailable",
                    ))
                }
                Err(VerifyError::InvalidCredential(reason)) => {
                    debug!("OIDC JWT verification rejected credential: {reason}");
                    Err(Status::unauthenticated("invalid bearer token"))
                }
            };
        }

        if let Some(k8s) = &self.k8s_tokenreview {
            match k8s.verify_detailed(token).await {
                Ok(verified) => return Ok(verified),
                Err(VerifyError::DeadlineExceeded(reason)) => {
                    debug!("Kubernetes TokenReview exceeded RPC deadline: {reason}");
                    return Err(Status::deadline_exceeded("request deadline exceeded"));
                }
                Err(VerifyError::Backend(reason)) => {
                    log_backend_failure(
                        &self.k8s_backend_warn_limiter,
                        "Kubernetes TokenReview",
                        &reason,
                    );
                    return Err(Status::unavailable(
                        "authentication backend temporarily unavailable",
                    ));
                }
                Err(VerifyError::InvalidCredential(reason)) => {
                    debug!("Kubernetes TokenReview rejected credential: {reason}");
                }
            }
        }

        Err(Status::unauthenticated("invalid bearer token"))
    }
}

/// Async `tower::Layer` authenticating gRPC requests against static tokens, OIDC JWKS, and
/// Kubernetes `TokenReview`, enforcing `worker-for-actor` read-only access, and injecting
/// [`CallerIdentity`] into request extensions.
#[derive(Clone, Debug)]
pub struct ServerAuthLayer {
    inner: Arc<ServerAuthState>,
}

impl ServerAuthLayer {
    pub fn new(config: ServerAuthConfig) -> Result<Self, String> {
        Self::new_with_commit_tokens(config, Arc::new(CommitTokenAuthority::disabled()))
    }

    /// Constructs a [`ServerAuthLayer`] with an attached [`CommitTokenAuthority`] used to verify
    /// `jjscs1.*` commit-scoped read-only tokens presented via `x-jj-server-commit-token` or
    /// `Authorization: Bearer jjscs1.*`.
    pub fn new_with_commit_tokens(
        config: ServerAuthConfig,
        commit_tokens: Arc<CommitTokenAuthority>,
    ) -> Result<Self, String> {
        let oidc = config.oidc.map(OidcValidator::new).transpose()?;
        let k8s_tokenreview = config
            .k8s_tokenreview
            .map(K8sTokenReviewValidator::new)
            .transpose()?;
        Ok(Self {
            inner: Arc::new(ServerAuthState::new(
                config.static_tokens,
                oidc,
                k8s_tokenreview,
                commit_tokens,
            )),
        })
    }

    /// Constructs a [`ServerAuthLayer`] from pre-built validators (useful for custom cache TTLs
    /// and cooldown timings).
    pub fn from_validators(
        static_tokens: BearerAuthInterceptor,
        oidc: Option<OidcValidator>,
        k8s_tokenreview: Option<K8sTokenReviewValidator>,
    ) -> Self {
        Self {
            inner: Arc::new(ServerAuthState::new(
                static_tokens,
                oidc,
                k8s_tokenreview,
                Arc::new(CommitTokenAuthority::disabled()),
            )),
        }
    }

    pub fn disabled() -> Self {
        Self {
            inner: Arc::new(ServerAuthState::new(
                BearerAuthInterceptor::default(),
                None,
                None,
                Arc::new(CommitTokenAuthority::disabled()),
            )),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.is_enabled()
    }

    pub fn enforce_actor_repo_suffix(&self) -> bool {
        self.inner.enforce_actor_repo_suffix()
    }
}

impl<S> tower::Layer<S> for ServerAuthLayer {
    type Service = ServerAuthService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ServerAuthService {
            inner,
            auth: Arc::clone(&self.inner),
        }
    }
}

/// `tower::Service` produced by [`ServerAuthLayer`].
#[derive(Clone, Debug)]
pub struct ServerAuthService<S> {
    inner: S,
    auth: Arc<ServerAuthState>,
}

impl<S, ReqBody> tower::Service<http::Request<ReqBody>> for ServerAuthService<S>
where
    ReqBody: Send + 'static,
    S: tower::Service<http::Request<ReqBody>, Response = http::Response<tonic::body::BoxBody>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
        // Swap with a fresh clone so the instance that was polled ready handles the request.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let auth = Arc::clone(&self.auth);

        Box::pin(async move {
            let path = req.uri().path();
            if is_health_check_path(path) {
                return inner.call(req).await;
            }

            // Explicit `x-jj-server-commit-token` header (or `Authorization: Bearer jjscs1.*`)
            // always authenticates strictly as a read-only single-commit credential.
            let commit_token_candidate = match extract_commit_token_header(req.headers()) {
                Ok(Some(tok)) => Some(ScrubbedToken::new(tok)),
                Ok(None) => extract_http_bearer_token(req.headers())
                    .ok()
                    .filter(|tok| is_commit_scoped_token(tok))
                    .map(|tok| ScrubbedToken::new(tok.to_string())),
                Err(status) => return Ok(status.into_http()),
            };
            if let Some(commit_tok) = commit_token_candidate {
                let claims = match auth.commit_tokens.verify(commit_tok.as_str()) {
                    Ok(c) => c,
                    Err(status) => return Ok(status.into_http()),
                };
                drop(commit_tok);
                if !is_commit_scoped_allowed_path(path) {
                    return Ok(Status::permission_denied(
                        "commit-scoped credentials are restricted to single-commit read RPCs",
                    )
                    .into_http());
                }
                let scope = CommitTokenScope::from(&claims);
                let identity = CallerIdentity {
                    subject: claims.sub,
                    actor_uid: None,
                    actor_name: None,
                    atespace: None,
                    is_worker_for_actor: true,
                    kind: CallerKind::CommitScoped,
                };
                req.extensions_mut().insert(identity);
                req.extensions_mut().insert(scope);
                return inner.call(req).await;
            }

            if !auth.is_enabled() {
                return inner.call(req).await;
            }

            let token = match extract_http_bearer_token(req.headers()) {
                Ok(tok) => ScrubbedToken::new(tok.to_string()),
                Err(status) => return Ok(status.into_http()),
            };

            let auth_res = auth.authenticate_bearer_token(token.as_str()).await;
            drop(token);

            match auth_res {
                Ok(verified) => {
                    if verified.identity.is_worker_for_actor && !is_read_only_grpc_path(path) {
                        return Ok(Status::permission_denied(
                            "worker-for-actor credentials are restricted to read-only RPCs",
                        )
                        .into_http());
                    }
                    let VerifiedAuth {
                        identity,
                        stable_caller_key,
                        valid_until,
                    } = verified;
                    req.extensions_mut().insert(identity);
                    let mut resp = inner.call(req).await?;
                    // Attach verified caller cache metadata only when the RPC did not fail with a
                    // Trailers-Only gRPC error so workstation daemons never cache identities from
                    // rejected requests. Recompute remaining TTL after `inner.call(req)` so slow
                    // or streaming RPCs never advertise an already-expired credential as fresh.
                    let grpc_ok = resp.status().is_success()
                        && resp
                            .headers()
                            .get("grpc-status")
                            .is_none_or(|v| v.as_bytes() == b"0");
                    if grpc_ok && let Some(caller_key) = stable_caller_key.as_deref() {
                        let remaining_ttl_secs = valid_until
                            .map(|until| {
                                until
                                    .saturating_duration_since(Instant::now())
                                    .as_secs()
                                    .min(jj_server_common::MAX_CALLER_IDENTITY_TTL_SECS)
                            })
                            .unwrap_or(0);
                        if let Ok(key_val) = http::HeaderValue::from_str(caller_key)
                            && let Ok(ttl_val) =
                                http::HeaderValue::from_str(&remaining_ttl_secs.to_string())
                        {
                            resp.headers_mut().insert(
                                http::header::HeaderName::from_static(
                                    jj_server_common::CALLER_KEY_HEADER,
                                ),
                                key_val,
                            );
                            resp.headers_mut().insert(
                                http::header::HeaderName::from_static(
                                    jj_server_common::CALLER_TTL_SECS_HEADER,
                                ),
                                ttl_val,
                            );
                        }
                    }
                    Ok(resp)
                }
                Err(status) => Ok(status.into_http()),
            }
        })
    }
}
