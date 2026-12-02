// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! HMAC-SHA256 commit-scoped read-only bearer tokens (`jjscs1.<claims>.<sig>`).
//!
//! # Cross-Process and RPC Boundaries
//! Tokens bind read access to a single immutable `(project_id, commit_id)` (plus optional
//! `base_tree_id` / `base_commit_id`) and are restricted to RPCs that enforce commit reachability.

use std::io::Read as _;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit as _, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tonic::Status;

use super::bearer::{MAX_TOKEN_FILE_BYTES, scrub_bytes};

type HmacSha256 = Hmac<Sha256>;

/// Wire prefix for commit-scoped read-only bearer tokens.
pub const COMMIT_TOKEN_PREFIX: &str = "jjscs1.";

/// HTTP / gRPC metadata header carrying a commit-scoped token when an egress proxy owns
/// the `authorization` header.
pub const COMMIT_TOKEN_HEADER: &str = "x-jj-server-commit-token";

/// Wire schema version for `jjscs1` tokens.
pub const COMMIT_TOKEN_VERSION: u8 = 1;

/// Minimum HMAC secret length (128 bits).
pub const MIN_COMMIT_TOKEN_SECRET_BYTES: usize = 16;

/// Default token lifetime when unspecified (30 minutes).
pub const DEFAULT_COMMIT_TOKEN_TTL_SECONDS: u64 = 1800;

/// Maximum permitted token lifetime (24 hours).
pub const MAX_COMMIT_TOKEN_TTL_SECONDS: i64 = 24 * 3600;

const CLOCK_SKEW_LEEWAY_SECONDS: i64 = 60;
const COMMIT_TOKEN_ISSUER: &str = "jj-server";

/// Signed JSON payload of a `jjscs1` commit-scoped read-only token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitTokenClaims {
    pub v: u8,
    pub project_id: String,
    pub commit_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_tree_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_id: Option<String>,
    pub iat: i64,
    pub exp: i64,
    #[serde(default)]
    pub iss: String,
    #[serde(default)]
    pub sub: String,
}

/// Verified commit scope attached to gRPC request extensions by [`super::ServerAuthLayer`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CommitTokenScope {
    pub project_id: String,
    pub commit_id: String,
    pub base_tree_id: Option<String>,
    pub base_commit_id: Option<String>,
}

impl From<&CommitTokenClaims> for CommitTokenScope {
    fn from(claims: &CommitTokenClaims) -> Self {
        Self {
            project_id: claims.project_id.clone(),
            commit_id: claims.commit_id.clone(),
            base_tree_id: claims.base_tree_id.clone(),
            base_commit_id: claims.base_commit_id.clone(),
        }
    }
}

/// Returns `true` when `token` carries the `jjscs1.` commit-scoped token prefix.
pub fn is_commit_scoped_token(token: &str) -> bool {
    token.starts_with(COMMIT_TOKEN_PREFIX)
}

/// Returns `true` when `path` is a read-only gRPC method that enforces [`CommitTokenScope`].
pub fn is_commit_scoped_allowed_path(path: &str) -> bool {
    matches!(
        path,
        "/jj_server.v1.Workspaces/Checkout"
            | "/jj_server.v1.Workspaces/ReadTree"
            | "/jj_server.v1.Workspaces/ReadBlob"
    )
}

/// Mints and verifies HMAC-SHA256 read-only bearer tokens scoped to a single immutable
/// `(project_id, commit_id)` pair.
#[derive(Clone)]
pub struct CommitTokenAuthority {
    secret: Option<Vec<u8>>,
    default_ttl_secs: u64,
}

impl std::fmt::Debug for CommitTokenAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitTokenAuthority")
            .field("configured", &self.secret.is_some())
            .field("default_ttl_secs", &self.default_ttl_secs)
            .finish()
    }
}

impl Drop for CommitTokenAuthority {
    fn drop(&mut self) {
        if let Some(bytes) = self.secret.take() {
            scrub_bytes(bytes);
        }
    }
}

impl Default for CommitTokenAuthority {
    fn default() -> Self {
        Self::disabled()
    }
}

impl CommitTokenAuthority {
    pub fn disabled() -> Self {
        Self {
            secret: None,
            default_ttl_secs: DEFAULT_COMMIT_TOKEN_TTL_SECONDS,
        }
    }

    pub fn from_secret(secret: impl Into<Vec<u8>>, default_ttl_secs: u64) -> Result<Self, String> {
        let bytes = secret.into();
        if default_ttl_secs == 0 || default_ttl_secs > MAX_COMMIT_TOKEN_TTL_SECONDS as u64 {
            scrub_bytes(bytes);
            return Err(format!(
                "commit token default TTL ({default_ttl_secs}) must be in 1..={MAX_COMMIT_TOKEN_TTL_SECONDS}"
            ));
        }
        if bytes.len() < MIN_COMMIT_TOKEN_SECRET_BYTES {
            let len = bytes.len();
            scrub_bytes(bytes);
            return Err(format!(
                "commit token secret must be at least {MIN_COMMIT_TOKEN_SECRET_BYTES} bytes, got {len}"
            ));
        }
        Ok(Self {
            secret: Some(bytes),
            default_ttl_secs,
        })
    }

    pub fn from_secret_or_file(
        inline_secret: Option<&str>,
        secret_file: Option<&Path>,
        default_ttl_secs: u64,
    ) -> Result<Self, String> {
        if default_ttl_secs == 0 || default_ttl_secs > MAX_COMMIT_TOKEN_TTL_SECONDS as u64 {
            return Err(format!(
                "commit token default TTL ({default_ttl_secs}) must be in 1..={MAX_COMMIT_TOKEN_TTL_SECONDS}"
            ));
        }
        let raw_secret = if let Some(inline) = inline_secret {
            let trimmed = inline.trim();
            if trimmed.is_empty() {
                return Err("--commit-token-secret must not be empty or whitespace".to_string());
            }
            Some(trimmed.as_bytes().to_vec())
        } else if let Some(path) = secret_file {
            let file = std::fs::File::open(path)
                .map_err(|e| format!("read commit token secret file {}: {e}", path.display()))?;
            let mut buf = Vec::new();
            if let Err(e) = file.take(MAX_TOKEN_FILE_BYTES + 1).read_to_end(&mut buf) {
                scrub_bytes(buf);
                return Err(format!(
                    "read commit token secret file {}: {e}",
                    path.display()
                ));
            }
            if buf.len() as u64 > MAX_TOKEN_FILE_BYTES {
                scrub_bytes(buf);
                return Err(format!(
                    "commit token secret file {} exceeds maximum size of {MAX_TOKEN_FILE_BYTES} bytes",
                    path.display()
                ));
            }
            let text = match String::from_utf8(buf) {
                Ok(text) => text,
                Err(err) => {
                    scrub_bytes(err.into_bytes());
                    return Err(format!(
                        "commit token secret file {} is not valid UTF-8",
                        path.display()
                    ));
                }
            };
            let trimmed = text.trim().as_bytes().to_vec();
            let text_bytes = text.into_bytes();
            scrub_bytes(text_bytes);
            if trimmed.is_empty() {
                scrub_bytes(trimmed);
                return Err(format!(
                    "commit token secret file {} is empty",
                    path.display()
                ));
            }
            Some(trimmed)
        } else {
            None
        };

        match raw_secret {
            Some(bytes) => Self::from_secret(bytes, default_ttl_secs),
            None => Ok(Self {
                secret: None,
                default_ttl_secs,
            }),
        }
    }

    pub fn is_configured(&self) -> bool {
        self.secret.is_some()
    }

    pub fn default_ttl_secs(&self) -> u64 {
        self.default_ttl_secs
    }

    pub fn mint(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        base_tree_id_hex: Option<&str>,
        base_commit_id_hex: Option<&str>,
        ttl_secs: Option<u64>,
        subject: &str,
    ) -> Result<(String, i64), Status> {
        self.mint_at(
            project_id,
            commit_id_hex,
            base_tree_id_hex,
            base_commit_id_hex,
            ttl_secs,
            subject,
            now_unix_secs(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn mint_at(
        &self,
        project_id: &str,
        commit_id_hex: &str,
        base_tree_id_hex: Option<&str>,
        base_commit_id_hex: Option<&str>,
        ttl_secs: Option<u64>,
        subject: &str,
        now_unix: i64,
    ) -> Result<(String, i64), Status> {
        let secret = self.secret.as_deref().ok_or_else(|| {
            Status::failed_precondition("commit-scoped token minting is not configured")
        })?;
        let project_id = validate_project_id(project_id)?;
        let commit_norm = validate_hex_oid("commit_id", commit_id_hex)?;
        let base_tree_norm = match base_tree_id_hex.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => {
                let norm = validate_hex_oid("base_tree_id", raw)?;
                if norm.len() != commit_norm.len() {
                    return Err(Status::invalid_argument(
                        "base_tree_id hash length must match commit_id",
                    ));
                }
                Some(norm)
            }
            None => None,
        };
        let base_commit_norm = match base_commit_id_hex.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => {
                let norm = validate_hex_oid("base_commit_id", raw)?;
                if norm.len() != commit_norm.len() {
                    return Err(Status::invalid_argument(
                        "base_commit_id hash length must match commit_id",
                    ));
                }
                Some(norm)
            }
            None => None,
        };
        if base_tree_norm.is_some() && base_commit_norm.is_some() {
            return Err(Status::invalid_argument(
                "specify at most one of base_tree_id or base_commit_id",
            ));
        }

        let ttl = ttl_secs.unwrap_or(self.default_ttl_secs);
        if ttl == 0 || ttl > MAX_COMMIT_TOKEN_TTL_SECONDS as u64 {
            return Err(Status::invalid_argument(format!(
                "ttl_seconds {ttl} must be in 1..={MAX_COMMIT_TOKEN_TTL_SECONDS}"
            )));
        }
        let exp = now_unix.saturating_add(ttl as i64);
        let sub = validate_subject_for_mint(subject)?;

        let claims = CommitTokenClaims {
            v: COMMIT_TOKEN_VERSION,
            project_id: project_id.to_string(),
            commit_id: commit_norm,
            base_tree_id: base_tree_norm,
            base_commit_id: base_commit_norm,
            iat: now_unix,
            exp,
            iss: COMMIT_TOKEN_ISSUER.to_string(),
            sub,
        };
        let payload_json = serde_json::to_vec(&claims)
            .map_err(|e| Status::internal(format!("serialize commit token claims: {e}")))?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json);
        let signing_input = format!("{COMMIT_TOKEN_PREFIX}{payload_b64}");

        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| Status::internal(format!("init commit token HMAC: {e}")))?;
        mac.update(signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());

        Ok((format!("{signing_input}.{sig_b64}"), exp))
    }

    pub fn verify(&self, token: &str) -> Result<CommitTokenClaims, Status> {
        self.verify_at(token, now_unix_secs())
    }

    pub fn verify_at(&self, token: &str, now_unix: i64) -> Result<CommitTokenClaims, Status> {
        let secret = self.secret.as_deref().ok_or_else(|| {
            Status::unauthenticated("commit-scoped token verification is not configured")
        })?;
        let rest = token
            .strip_prefix(COMMIT_TOKEN_PREFIX)
            .ok_or_else(|| Status::unauthenticated("malformed commit-scoped token prefix"))?;
        let (payload_b64, sig_b64) = rest
            .split_once('.')
            .ok_or_else(|| Status::unauthenticated("malformed commit-scoped token structure"))?;
        if payload_b64.is_empty() || sig_b64.is_empty() || sig_b64.contains('.') {
            return Err(Status::unauthenticated(
                "malformed commit-scoped token segments",
            ));
        }
        let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64).map_err(|_| {
            Status::unauthenticated("invalid commit-scoped token signature encoding")
        })?;
        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| Status::internal(format!("init commit token HMAC: {e}")))?;
        mac.update(COMMIT_TOKEN_PREFIX.as_bytes());
        mac.update(payload_b64.as_bytes());
        mac.verify_slice(&sig_bytes)
            .map_err(|_| Status::unauthenticated("invalid commit-scoped token signature"))?;

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|_| Status::unauthenticated("invalid commit-scoped token payload encoding"))?;
        let mut claims: CommitTokenClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|_| Status::unauthenticated("invalid commit-scoped token claims JSON"))?;

        if claims.v != COMMIT_TOKEN_VERSION {
            return Err(Status::unauthenticated(format!(
                "unsupported commit-scoped token version {}",
                claims.v
            )));
        }
        if claims.exp <= now_unix {
            return Err(Status::unauthenticated("commit-scoped token expired"));
        }
        if claims.iat > now_unix.saturating_add(CLOCK_SKEW_LEEWAY_SECONDS) {
            return Err(Status::unauthenticated(
                "commit-scoped token iat is in the future",
            ));
        }
        if claims.exp <= claims.iat {
            return Err(Status::unauthenticated(
                "commit-scoped token exp must be after iat",
            ));
        }
        if claims.exp.saturating_sub(claims.iat) > MAX_COMMIT_TOKEN_TTL_SECONDS {
            return Err(Status::unauthenticated(
                "commit-scoped token lifetime exceeds maximum allowed TTL",
            ));
        }

        claims.project_id = validate_project_id(&claims.project_id)
            .map_err(|_| Status::unauthenticated("invalid project_id in commit-scoped token"))?
            .to_string();
        claims.commit_id = validate_hex_oid("commit_id", &claims.commit_id)
            .map_err(|_| Status::unauthenticated("invalid commit_id in commit-scoped token"))?;
        if let Some(ref raw_base) = claims.base_tree_id {
            let norm = validate_hex_oid("base_tree_id", raw_base).map_err(|_| {
                Status::unauthenticated("invalid base_tree_id in commit-scoped token")
            })?;
            if norm.len() != claims.commit_id.len() {
                return Err(Status::unauthenticated(
                    "base_tree_id length mismatch in commit-scoped token",
                ));
            }
            claims.base_tree_id = Some(norm);
        }
        if let Some(ref raw_base_commit) = claims.base_commit_id {
            let norm = validate_hex_oid("base_commit_id", raw_base_commit).map_err(|_| {
                Status::unauthenticated("invalid base_commit_id in commit-scoped token")
            })?;
            if norm.len() != claims.commit_id.len() {
                return Err(Status::unauthenticated(
                    "base_commit_id length mismatch in commit-scoped token",
                ));
            }
            claims.base_commit_id = Some(norm);
        }
        if claims.base_tree_id.is_some() && claims.base_commit_id.is_some() {
            return Err(Status::unauthenticated(
                "commit-scoped token cannot set both base_tree_id and base_commit_id",
            ));
        }
        if claims.iss != COMMIT_TOKEN_ISSUER {
            return Err(Status::unauthenticated(
                "invalid iss in commit-scoped token",
            ));
        }
        if claims.sub.is_empty()
            || claims.sub.trim() != claims.sub
            || claims.sub.len() > jj_server_common::MAX_ACTOR_EXTERNAL_ID_LEN
            || claims.sub.chars().any(char::is_control)
        {
            return Err(Status::unauthenticated(
                "invalid sub in commit-scoped token",
            ));
        }

        Ok(claims)
    }
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn validate_project_id(raw: &str) -> Result<&str, Status> {
    crate::backend::validate_identifier(raw, "project_id")?;
    Ok(raw)
}

fn validate_subject_for_mint(raw: &str) -> Result<String, Status> {
    if raw.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "subject must not contain control characters",
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok("jj-server".to_string());
    }
    if trimmed.len() > jj_server_common::MAX_ACTOR_EXTERNAL_ID_LEN {
        return Err(Status::invalid_argument(format!(
            "subject must be at most {} bytes",
            jj_server_common::MAX_ACTOR_EXTERNAL_ID_LEN
        )));
    }
    Ok(trimmed.to_string())
}

fn validate_hex_oid(field: &str, raw: &str) -> Result<String, Status> {
    let trimmed = raw.trim();
    let decoded = hex::decode(trimmed)
        .map_err(|_| Status::invalid_argument(format!("{field} must be valid hex")))?;
    if decoded.len() != jj_server_common::GIT_SHA1_ID_LENGTH
        && decoded.len() != jj_server_common::GIT_SHA256_ID_LENGTH
    {
        return Err(Status::invalid_argument(format!(
            "{field} must be a 40-char SHA-1 or 64-char SHA-256 hex digest"
        )));
    }
    Ok(hex::encode(decoded))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mint_and_verify_round_trip_and_rejects_tamper_and_expiry() {
        let auth =
            CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap();
        let commit = "ab".repeat(20);
        let base_tree = "cd".repeat(20);
        let (tok, exp) = auth
            .mint_at(
                "proj-a",
                &commit,
                Some(&base_tree),
                None,
                Some(300),
                "jj-build",
                1000,
            )
            .unwrap();
        assert_eq!(exp, 1300);
        assert!(is_commit_scoped_token(&tok));

        let claims = auth.verify_at(&tok, 1100).unwrap();
        assert_eq!(claims.project_id, "proj-a");
        assert_eq!(claims.commit_id, commit);
        assert_eq!(claims.base_tree_id.as_deref(), Some(base_tree.as_str()));
        assert_eq!(claims.sub, "jj-build");

        // Expired token rejected.
        let expired = auth.verify_at(&tok, 1300).unwrap_err();
        assert_eq!(expired.code(), tonic::Code::Unauthenticated);

        // Tampered token rejected.
        let mut tampered = tok.clone();
        tampered.push('x');
        let bad = auth.verify_at(&tampered, 1100).unwrap_err();
        assert_eq!(bad.code(), tonic::Code::Unauthenticated);

        // Disabled authority fails closed.
        let disabled = CommitTokenAuthority::disabled();
        assert_eq!(
            disabled.verify_at(&tok, 1100).unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
    }

    #[tokio::test]
    async fn server_auth_layer_accepts_header_and_bearer_commit_tokens_for_reads_only() {
        use std::sync::Arc;
        use tower::{Layer as _, Service as _, service_fn};

        use crate::auth::{CallerIdentity, CallerKind, ServerAuthConfig, ServerAuthLayer};

        let authority = Arc::new(
            CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap(),
        );
        let commit = "11".repeat(20);
        let (tok, _) = authority
            .mint("proj-x", &commit, None, None, Some(300), "jj-build")
            .unwrap();

        let layer = ServerAuthLayer::new_with_commit_tokens(ServerAuthConfig::default(), authority)
            .unwrap();
        let mut svc = layer.layer(service_fn(|req: http::Request<()>| async move {
            let id = req.extensions().get::<CallerIdentity>().cloned();
            let scope = req.extensions().get::<CommitTokenScope>().cloned();
            assert_eq!(id.as_ref().map(|i| i.kind), Some(CallerKind::CommitScoped));
            assert_eq!(
                scope.as_ref().map(|s| s.project_id.as_str()),
                Some("proj-x")
            );
            Ok::<_, std::convert::Infallible>(http::Response::new(tonic::body::empty_body()))
        }));

        // Allowed via x-jj-server-commit-token on ReadTree.
        let req = http::Request::builder()
            .uri("/jj_server.v1.Workspaces/ReadTree")
            .header(COMMIT_TOKEN_HEADER, &tok)
            .body(())
            .unwrap();
        let resp = svc.call(req).await.unwrap();
        assert!(resp.headers().get("grpc-status").is_none());

        // Allowed via Authorization: Bearer jjscs1.* on ReadBlob.
        let req = http::Request::builder()
            .uri("/jj_server.v1.Workspaces/ReadBlob")
            .header(http::header::AUTHORIZATION, format!("Bearer {tok}"))
            .body(())
            .unwrap();
        let resp = svc.call(req).await.unwrap();
        assert!(resp.headers().get("grpc-status").is_none());

        // Rejected on write, Admin, and unenforced BackendService RPCs with PERMISSION_DENIED ("7").
        for path in [
            "/jj_server.v1.Workspaces/RunActions",
            "/jj_server.v1.Admin/RegisterProject",
            "/jj_server.backend.BackendService/ReadCommit",
            "/jj_server.backend.BackendService/ReadTree",
            "/jj_server.backend.BackendService/ReadFile",
            "/jj_server.backend.BackendService/ReadSymlink",
        ] {
            let req = http::Request::builder()
                .uri(path)
                .header(COMMIT_TOKEN_HEADER, &tok)
                .body(())
                .unwrap();
            let resp = svc.call(req).await.unwrap();
            assert_eq!(
                resp.headers()
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok()),
                Some("7"),
                "expected PERMISSION_DENIED for {path}"
            );
        }

        // Rejected with UNAUTHENTICATED ("16") when signature is tampered.
        let req = http::Request::builder()
            .uri("/jj_server.v1.Workspaces/ReadTree")
            .header(COMMIT_TOKEN_HEADER, format!("{tok}x"))
            .body(())
            .unwrap();
        let resp = svc.call(req).await.unwrap();
        assert_eq!(
            resp.headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok()),
            Some("16")
        );
    }

    fn sign_claims_for_test(secret: &[u8], claims: &CommitTokenClaims) -> String {
        let payload_json = serde_json::to_vec(claims).unwrap();
        let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json);
        let signing_input = format!("{COMMIT_TOKEN_PREFIX}{payload_b64}");
        let mut mac = HmacSha256::new_from_slice(secret).unwrap();
        mac.update(signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        format!("{signing_input}.{sig_b64}")
    }

    #[test]
    fn from_secret_and_from_secret_or_file_reject_invalid_inputs() {
        let valid_secret = "0123456789abcdef0123456789abcdef";

        // Out-of-range default TTLs are rejected rather than clamped, even when disabled.
        for bad_ttl in [0, MAX_COMMIT_TOKEN_TTL_SECONDS as u64 + 1] {
            assert!(CommitTokenAuthority::from_secret(valid_secret.as_bytes(), bad_ttl).is_err());
            assert!(CommitTokenAuthority::from_secret_or_file(None, None, bad_ttl).is_err());
        }

        // Disabled authority succeeds with valid TTL.
        let disabled = CommitTokenAuthority::from_secret_or_file(None, None, 600).unwrap();
        assert!(!disabled.is_configured());
        assert_eq!(disabled.default_ttl_secs(), 600);

        // Short secret rejected in `from_secret` and inline `from_secret_or_file`.
        assert!(CommitTokenAuthority::from_secret(b"short-15-bytes!", 600).is_err());
        assert!(CommitTokenAuthority::from_secret_or_file(Some("   "), None, 600).is_err());
        assert!(
            CommitTokenAuthority::from_secret_or_file(Some("short-secret"), None, 600).is_err()
        );

        let dir = tempfile::tempdir().unwrap();

        // Missing file rejected.
        let missing = dir.path().join("missing.key");
        assert!(CommitTokenAuthority::from_secret_or_file(None, Some(&missing), 600).is_err());

        // Oversized file (> MAX_TOKEN_FILE_BYTES) rejected.
        let oversized = dir.path().join("oversized.key");
        std::fs::write(&oversized, vec![b'a'; MAX_TOKEN_FILE_BYTES as usize + 1]).unwrap();
        let err =
            CommitTokenAuthority::from_secret_or_file(None, Some(&oversized), 600).unwrap_err();
        assert!(err.contains("exceeds maximum size"), "unexpected: {err}");

        // Non-UTF-8 file rejected.
        let non_utf8 = dir.path().join("non-utf8.key");
        std::fs::write(&non_utf8, [0xffu8; 32]).unwrap();
        let err =
            CommitTokenAuthority::from_secret_or_file(None, Some(&non_utf8), 600).unwrap_err();
        assert!(err.contains("not valid UTF-8"), "unexpected: {err}");

        // Empty / whitespace-only file rejected.
        let empty = dir.path().join("empty.key");
        std::fs::write(&empty, "   \n\t  ").unwrap();
        let err = CommitTokenAuthority::from_secret_or_file(None, Some(&empty), 600).unwrap_err();
        assert!(err.contains("is empty"), "unexpected: {err}");

        // Short file secret rejected.
        let short = dir.path().join("short.key");
        std::fs::write(&short, "too-short\n").unwrap();
        let err = CommitTokenAuthority::from_secret_or_file(None, Some(&short), 600).unwrap_err();
        assert!(
            err.contains("at least 16 bytes"),
            "unexpected short secret error: {err}"
        );

        // Valid secret file with surrounding whitespace loads cleanly.
        let good = dir.path().join("good.key");
        std::fs::write(&good, format!("  {valid_secret}\n")).unwrap();
        let auth = CommitTokenAuthority::from_secret_or_file(None, Some(&good), 900).unwrap();
        assert!(auth.is_configured());
        assert_eq!(auth.default_ttl_secs(), 900);
        let commit = "aa".repeat(20);
        let (tok, _) = auth
            .mint_at("proj-a", &commit, None, None, None, "tester", 1000)
            .unwrap();
        let claims = auth.verify_at(&tok, 1100).unwrap();
        assert_eq!(claims.exp, 1900);
    }

    #[test]
    fn verify_at_enforces_time_ttl_and_version_boundaries() {
        let secret = b"0123456789abcdef0123456789abcdef";
        let auth = CommitTokenAuthority::from_secret(secret.as_slice(), 600).unwrap();
        let base_claims = CommitTokenClaims {
            v: COMMIT_TOKEN_VERSION,
            project_id: "proj-a".into(),
            commit_id: "ab".repeat(20),
            base_tree_id: None,
            base_commit_id: None,
            iat: 1000,
            exp: 1300,
            iss: "jj-server".into(),
            sub: "tester".into(),
        };

        // `exp <= iat` rejected (both equal and inverted, while `exp > now`).
        for (iat, exp) in [(1050, 1050), (1050, 1040)] {
            let mut c = base_claims.clone();
            c.iat = iat;
            c.exp = exp;
            let tok = sign_claims_for_test(secret, &c);
            let err = auth.verify_at(&tok, 1000).unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert!(
                err.message().contains("exp must be after iat"),
                "unexpected: {}",
                err.message()
            );
        }

        // Future `iat`: exact leeway boundary accepted, +1s beyond leeway rejected.
        let mut at_leeway = base_claims.clone();
        at_leeway.iat = 1000 + CLOCK_SKEW_LEEWAY_SECONDS;
        at_leeway.exp = at_leeway.iat + 300;
        let tok_ok = sign_claims_for_test(secret, &at_leeway);
        assert!(auth.verify_at(&tok_ok, 1000).is_ok());

        let mut past_leeway = base_claims.clone();
        past_leeway.iat = 1000 + CLOCK_SKEW_LEEWAY_SECONDS + 1;
        past_leeway.exp = past_leeway.iat + 300;
        let tok_future = sign_claims_for_test(secret, &past_leeway);
        let err = auth.verify_at(&tok_future, 1000).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(
            err.message().contains("in the future"),
            "unexpected: {}",
            err.message()
        );

        // Lifetime TTL: exact 86400s accepted, 86401s rejected.
        let mut max_ttl = base_claims.clone();
        max_ttl.exp = max_ttl.iat + MAX_COMMIT_TOKEN_TTL_SECONDS;
        let tok_max_ttl = sign_claims_for_test(secret, &max_ttl);
        assert!(auth.verify_at(&tok_max_ttl, 1000).is_ok());

        let mut over_ttl = base_claims.clone();
        over_ttl.exp = over_ttl.iat + MAX_COMMIT_TOKEN_TTL_SECONDS + 1;
        let tok_over_ttl = sign_claims_for_test(secret, &over_ttl);
        let err = auth.verify_at(&tok_over_ttl, 1000).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(
            err.message().contains("exceeds maximum allowed TTL"),
            "unexpected: {}",
            err.message()
        );

        // Unsupported schema version rejected.
        for bad_v in [0, 2, 255] {
            let mut bad_ver = base_claims.clone();
            bad_ver.v = bad_v;
            let tok_bad_ver = sign_claims_for_test(secret, &bad_ver);
            let err = auth.verify_at(&tok_bad_ver, 1000).unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert!(
                err.message()
                    .contains("unsupported commit-scoped token version"),
                "unexpected: {}",
                err.message()
            );
        }
    }

    #[tokio::test]
    async fn commit_token_only_auth_layer_fails_closed_for_unauthenticated_and_non_commit_bearer() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::{Layer as _, Service as _, service_fn};

        use crate::auth::{ServerAuthConfig, ServerAuthLayer};

        let authority = Arc::new(
            CommitTokenAuthority::from_secret(b"0123456789abcdef0123456789abcdef", 600).unwrap(),
        );
        let layer = ServerAuthLayer::new_with_commit_tokens(ServerAuthConfig::default(), authority)
            .unwrap();
        assert!(
            layer.is_enabled(),
            "commit-token-only ServerAuthLayer must report is_enabled() == true"
        );

        let inner_calls = Arc::new(AtomicUsize::new(0));
        let inner_calls_clone = Arc::clone(&inner_calls);
        let mut svc = layer.layer(service_fn(move |_req: http::Request<()>| {
            let calls = Arc::clone(&inner_calls_clone);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok::<_, std::convert::Infallible>(http::Response::new(tonic::body::empty_body()))
            }
        }));

        // Unauthenticated requests on both read and write RPCs must fail with UNAUTHENTICATED.
        for path in [
            "/jj_server.v1.Workspaces/ReadTree",
            "/jj_server.backend.BackendService/WriteCommit",
        ] {
            let req = http::Request::builder().uri(path).body(()).unwrap();
            let resp = svc.call(req).await.unwrap();
            assert_eq!(
                resp.headers()
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok()),
                Some("16"),
                "unauthenticated request to {path} must return UNAUTHENTICATED"
            );
        }

        // Non-jjscs1. Bearer tokens must fail with UNAUTHENTICATED rather than bypassing auth.
        for path in [
            "/jj_server.v1.Workspaces/ReadBlob",
            "/jj_server.backend.BackendService/WriteCommit",
        ] {
            let req = http::Request::builder()
                .uri(path)
                .header(http::header::AUTHORIZATION, "Bearer plain-token")
                .body(())
                .unwrap();
            let resp = svc.call(req).await.unwrap();
            assert_eq!(
                resp.headers()
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok()),
                Some("16"),
                "non-commit Bearer token on {path} must return UNAUTHENTICATED"
            );
        }
        assert_eq!(inner_calls.load(Ordering::SeqCst), 0);

        // Health probes stay open even with commit-token-only auth enabled.
        let health_req = http::Request::builder()
            .uri("/grpc.health.v1.Health/Check")
            .body(())
            .unwrap();
        let health_resp = svc.call(health_req).await.unwrap();
        assert!(health_resp.headers().get("grpc-status").is_none());
        assert_eq!(inner_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn mint_and_verify_validate_project_id_sub_iss_and_hide_env_var() {
        let secret = b"0123456789abcdef0123456789abcdef";
        let auth = CommitTokenAuthority::from_secret(secret.as_slice(), 600).unwrap();
        let commit = "ab".repeat(20);

        // Disabled mint must not leak server env var names in client-facing errors.
        let disabled_err = CommitTokenAuthority::disabled()
            .mint_at("proj-a", &commit, None, None, Some(300), "tester", 1000)
            .unwrap_err();
        assert_eq!(disabled_err.code(), tonic::Code::FailedPrecondition);
        assert!(
            !disabled_err
                .message()
                .contains("JJ_SERVER_COMMIT_TOKEN_SECRET"),
            "mint error must not leak env var name: {}",
            disabled_err.message()
        );

        // Untrimmed and malformed project_ids are rejected in both mint_at and verify_at.
        let long_proj = "p".repeat(129);
        for bad_proj in [
            "",
            " proj-a",
            "proj-a ",
            ".",
            "..",
            "a/b",
            "proj space",
            "proj:a",
            long_proj.as_str(),
        ] {
            let err = auth
                .mint_at(bad_proj, &commit, None, None, Some(300), "tester", 1000)
                .unwrap_err();
            assert_eq!(
                err.code(),
                tonic::Code::InvalidArgument,
                "mint_at should reject project_id {bad_proj:?}"
            );

            let claims = CommitTokenClaims {
                v: COMMIT_TOKEN_VERSION,
                project_id: bad_proj.into(),
                commit_id: commit.clone(),
                base_tree_id: None,
                base_commit_id: None,
                iat: 1000,
                exp: 1300,
                iss: COMMIT_TOKEN_ISSUER.into(),
                sub: "tester".into(),
            };
            let tok = sign_claims_for_test(secret, &claims);
            assert_eq!(
                auth.verify_at(&tok, 1100).unwrap_err().code(),
                tonic::Code::Unauthenticated,
                "verify_at should reject project_id {bad_proj:?}"
            );
        }

        // Control chars and oversized subjects are rejected in mint_at.
        let long_sub = "s".repeat(jj_server_common::MAX_ACTOR_EXTERNAL_ID_LEN + 1);
        for bad_sub in ["bad\nsub", "\r", "bad\x00sub", long_sub.as_str()] {
            assert_eq!(
                auth.mint_at("proj-a", &commit, None, None, Some(300), bad_sub, 1000)
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
                "mint_at should reject subject {bad_sub:?}"
            );
        }

        // Invalid `iss` and invalid `sub` claims are rejected in verify_at.
        for bad_iss in ["", "other-issuer", " jj-server"] {
            let claims = CommitTokenClaims {
                v: COMMIT_TOKEN_VERSION,
                project_id: "proj-a".into(),
                commit_id: commit.clone(),
                base_tree_id: None,
                base_commit_id: None,
                iat: 1000,
                exp: 1300,
                iss: bad_iss.into(),
                sub: "tester".into(),
            };
            let tok = sign_claims_for_test(secret, &claims);
            assert_eq!(
                auth.verify_at(&tok, 1100).unwrap_err().code(),
                tonic::Code::Unauthenticated,
                "verify_at should reject iss {bad_iss:?}"
            );
        }
        for bad_sub in ["", "   ", " tester", "bad\nsub", long_sub.as_str()] {
            let claims = CommitTokenClaims {
                v: COMMIT_TOKEN_VERSION,
                project_id: "proj-a".into(),
                commit_id: commit.clone(),
                base_tree_id: None,
                base_commit_id: None,
                iat: 1000,
                exp: 1300,
                iss: COMMIT_TOKEN_ISSUER.into(),
                sub: bad_sub.into(),
            };
            let tok = sign_claims_for_test(secret, &claims);
            assert_eq!(
                auth.verify_at(&tok, 1100).unwrap_err().code(),
                tonic::Code::Unauthenticated,
                "verify_at should reject sub {bad_sub:?}"
            );
        }
    }
}
