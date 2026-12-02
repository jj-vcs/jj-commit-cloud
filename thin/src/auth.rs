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

//! Bearer, OIDC, Kubernetes `TokenReview`, and commit-scoped token authentication for
//! `jj-server-thin`.
//!
//! # Authority and Crash-Safety Ordering
//! Credentials are resolved from `--token-file` or environment variables into process memory
//! only and marked sensitive on outbound gRPC metadata. Tokens are never persisted to
//! `.jj-server-thin/state.json` or included in error messages.
//!
//! # Cross-Process and RPC Boundaries
//! Attaches `authorization: Bearer <token>` and optional `x-jj-server-commit-token` headers on
//! every unary and streaming RPC. Explicit `--token-file` / `*_TOKEN_FILE` settings fail closed
//! on read or empty-file errors instead of falling back to unauthenticated requests.

use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Status};

/// Header carrying an optional commit-scoped read token (`jjscs1.*`).
pub const COMMIT_TOKEN_HEADER: &str = "x-jj-server-commit-token";

/// Outbound gRPC auth interceptor carrying resolved in-memory credentials.
#[derive(Clone, Debug, Default)]
pub struct AuthInterceptor {
    bearer: Option<MetadataValue<Ascii>>,
    commit_token: Option<MetadataValue<Ascii>>,
}

impl AuthInterceptor {
    /// Resolves bearer and optional commit-scoped tokens from CLI flags and environment.
    ///
    /// Precedence for bearer tokens:
    /// 1. `explicit_token_file` (`--token-file`)
    /// 2. `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`
    /// 3. `JJ_SERVER_CLIENT_AUTH_TOKEN`
    ///
    /// Commit-scoped read token:
    /// 1. `JJ_SERVER_COMMIT_TOKEN`
    pub fn resolve(explicit_token_file: Option<&Path>) -> Result<Self> {
        Self::resolve_with_env(explicit_token_file, |name| env::var_os(name))
    }

    fn resolve_with_env<F>(explicit_token_file: Option<&Path>, mut get_env: F) -> Result<Self>
    where
        F: FnMut(&str) -> Option<OsString>,
    {
        let token_file = match explicit_token_file {
            Some(path) => Some(path.to_path_buf()),
            None => env_path_strict("JJ_SERVER_CLIENT_AUTH_TOKEN_FILE", &mut get_env)?,
        };

        let bearer_raw = if let Some(path) = token_file {
            let contents = fs::read_to_string(&path)
                .with_context(|| format!("failed to read token file {}", path.display()))?;
            let trimmed = contents.trim();
            if trimmed.is_empty() {
                bail!("token file {} is empty", path.display());
            }
            Some(trimmed.to_string())
        } else {
            env_token_strict("JJ_SERVER_CLIENT_AUTH_TOKEN", &mut get_env)?
        };

        let commit_raw = env_token_strict("JJ_SERVER_COMMIT_TOKEN", &mut get_env)?;

        Self::from_raw(bearer_raw.as_deref(), commit_raw.as_deref())
    }

    /// Constructs an interceptor from raw token strings (for tests and callers).
    pub fn from_raw(bearer_raw: Option<&str>, commit_raw: Option<&str>) -> Result<Self> {
        let bearer = match bearer_raw.map(str::trim).filter(|s| !s.is_empty()) {
            Some(tok) => {
                let mut val = MetadataValue::try_from(format!("Bearer {tok}")).map_err(|_| {
                    anyhow::anyhow!("bearer token contains invalid ASCII metadata bytes")
                })?;
                val.set_sensitive(true);
                Some(val)
            }
            None => None,
        };

        let commit_token = match commit_raw.map(str::trim).filter(|s| !s.is_empty()) {
            Some(tok) => {
                let mut val = MetadataValue::try_from(tok).map_err(|_| {
                    anyhow::anyhow!("commit token contains invalid ASCII metadata bytes")
                })?;
                val.set_sensitive(true);
                Some(val)
            }
            None => None,
        };

        Ok(Self {
            bearer,
            commit_token,
        })
    }

    pub fn has_bearer(&self) -> bool {
        self.bearer.is_some()
    }

    pub fn has_commit_token(&self) -> bool {
        self.commit_token.is_some()
    }
}

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        if let Some(val) = &self.bearer
            && !req.metadata().contains_key("authorization")
        {
            req.metadata_mut().insert("authorization", val.clone());
        }
        if let Some(val) = &self.commit_token
            && !req.metadata().contains_key(COMMIT_TOKEN_HEADER)
        {
            req.metadata_mut().insert(COMMIT_TOKEN_HEADER, val.clone());
        }
        Ok(req)
    }
}

fn env_path_strict<F>(name: &str, get_env: &mut F) -> Result<Option<PathBuf>>
where
    F: FnMut(&str) -> Option<OsString>,
{
    let Some(raw) = get_env(name) else {
        return Ok(None);
    };
    if raw.is_empty() || raw.to_str().is_some_and(|s| s.trim().is_empty()) {
        bail!("environment variable {name} is set but empty");
    }
    Ok(Some(PathBuf::from(raw)))
}

fn env_token_strict<F>(name: &str, get_env: &mut F) -> Result<Option<String>>
where
    F: FnMut(&str) -> Option<OsString>,
{
    let Some(raw) = get_env(name) else {
        return Ok(None);
    };
    let text = raw
        .into_string()
        .map_err(|_| anyhow::anyhow!("environment variable {name} is not valid UTF-8"))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        bail!("environment variable {name} is set but empty");
    }
    Ok(Some(trimmed.to_string()))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn attaches_sensitive_bearer_and_commit_headers() {
        let mut interceptor =
            AuthInterceptor::from_raw(Some("secret-token"), Some("jjscs1.payload.sig"))
                .expect("valid tokens");
        let req = interceptor.call(Request::new(())).expect("intercept");
        let auth = req.metadata().get("authorization").expect("auth header");
        assert!(auth.is_sensitive());
        assert_eq!(auth.to_str().unwrap(), "Bearer secret-token");

        let commit = req
            .metadata()
            .get(COMMIT_TOKEN_HEADER)
            .expect("commit token header");
        assert!(commit.is_sensitive());
        assert_eq!(commit.to_str().unwrap(), "jjscs1.payload.sig");
    }

    #[test]
    fn rejects_empty_token_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("empty.tok");
        fs::write(&file, "   \n").unwrap();
        let err = AuthInterceptor::resolve(Some(&file)).unwrap_err();
        assert!(err.to_string().contains("empty"));
    }

    #[test]
    fn reads_trimmed_token_from_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("oidc.tok");
        fs::write(&file, "  my-oidc-jwt \n").unwrap();
        let mut interceptor = AuthInterceptor::resolve(Some(&file)).unwrap();
        let req = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            req.metadata()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            "Bearer my-oidc-jwt"
        );
    }

    #[test]
    fn rejects_non_ascii_token_without_leaking_secret() {
        let err = AuthInterceptor::from_raw(Some("secret\nwith-newline"), None).unwrap_err();
        assert!(!err.to_string().contains("secret"));
    }

    #[test]
    fn rejects_explicitly_empty_token_and_token_file_env_vars() {
        for var in [
            "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE",
            "JJ_SERVER_CLIENT_AUTH_TOKEN",
            "JJ_SERVER_COMMIT_TOKEN",
        ] {
            for val in ["", "   "] {
                let vars = HashMap::from([(var, OsString::from(val))]);
                let err =
                    AuthInterceptor::resolve_with_env(None, |k| vars.get(k).cloned()).unwrap_err();
                assert!(
                    err.to_string().contains(var) && err.to_string().contains("empty"),
                    "expected empty-var failure for {var}={val:?}, got: {err}"
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn handles_non_utf8_token_file_path_and_rejects_non_utf8_token_env_vars() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};

        // Token env vars set to non-UTF-8 must fail closed without leaking the value.
        for var in ["JJ_SERVER_CLIENT_AUTH_TOKEN", "JJ_SERVER_COMMIT_TOKEN"] {
            let vars = HashMap::from([(var, OsString::from_vec(vec![b's', b'e', 0xff, b'c']))]);
            let err =
                AuthInterceptor::resolve_with_env(None, |k| vars.get(k).cloned()).unwrap_err();
            assert!(
                err.to_string().contains(var) && err.to_string().contains("UTF-8"),
                "expected non-UTF-8 failure for {var}, got: {err}"
            );
        }

        // Token-file env vars use `var_os` so valid non-UTF-8 Unix paths still work.
        let dir = tempfile::tempdir().unwrap();
        let raw_name = OsStr::from_bytes(b"tok-\xff.txt");
        let file = dir.path().join(raw_name);
        fs::write(&file, "non-utf8-path-token\n").unwrap();

        let vars = HashMap::from([("JJ_SERVER_CLIENT_AUTH_TOKEN_FILE", file.into_os_string())]);
        let mut interceptor =
            AuthInterceptor::resolve_with_env(None, |k| vars.get(k).cloned()).unwrap();
        let req = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            req.metadata()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            "Bearer non-utf8-path-token"
        );
    }
}
