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

//! `ServerInfoService`: reports facts fixed at build time, such as the source commit.
//!
//! # Cross-Process and RPC Boundaries
//! The commit id is read from `JJ_CC_BUILD_COMMIT` at compile time (Cargo rebuilds
//! when it changes), so the reply cannot drift from the binary that serves it. The
//! service is registered outside the Bearer-token interceptor, like `tonic_health`,
//! so deploy checks can call it without credentials.

use cc_common::server_info::server_info_service_server::ServerInfoService;
use cc_common::server_info::{GetServerInfoRequest, GetServerInfoResponse};
use tonic::{Request, Response, Status};

/// Commit id the binary was built from, or `"unknown"` when the build did not set
/// `JJ_CC_BUILD_COMMIT` (local `cargo build` and `cargo test`).
pub const BUILD_COMMIT: &str = build_commit_or_unknown(option_env!("JJ_CC_BUILD_COMMIT"));

/// Treats an unset or empty `JJ_CC_BUILD_COMMIT` alike, so a build script that
/// exports the variable without a value still reports `"unknown"`.
const fn build_commit_or_unknown(commit: Option<&'static str>) -> &'static str {
    match commit {
        Some(commit) if !commit.is_empty() => commit,
        _ => "unknown",
    }
}

pub struct CommitCloudServerInfoService {
    build_commit: String,
}

impl CommitCloudServerInfoService {
    pub fn new(build_commit: impl Into<String>) -> Self {
        Self {
            build_commit: build_commit.into(),
        }
    }
}

impl Default for CommitCloudServerInfoService {
    fn default() -> Self {
        Self::new(BUILD_COMMIT)
    }
}

#[tonic::async_trait]
impl ServerInfoService for CommitCloudServerInfoService {
    async fn get_server_info(
        &self,
        _request: Request<GetServerInfoRequest>,
    ) -> Result<Response<GetServerInfoResponse>, Status> {
        Ok(Response::new(GetServerInfoResponse {
            build_commit: self.build_commit.clone(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_get_server_info_returns_build_commit() {
        let commit = "0123456789abcdef0123456789abcdef01234567";
        let service = CommitCloudServerInfoService::new(commit);
        let reply = service
            .get_server_info(Request::new(GetServerInfoRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.build_commit, commit);
    }

    #[test]
    fn test_build_commit_falls_back_to_unknown() {
        assert_eq!(build_commit_or_unknown(None), "unknown");
        assert_eq!(build_commit_or_unknown(Some("")), "unknown");
        assert_eq!(build_commit_or_unknown(Some("abc123")), "abc123");
    }
}
