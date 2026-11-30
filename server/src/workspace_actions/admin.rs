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

//! `cloudjj.v1.Admin` control-plane service mapped onto existing project registration,
//! repository deletion, the `/statz` metrics snapshot, and [`crate::cas_mirror`] for
//! `MirrorTree` (FAILED_PRECONDITION when no Bazel CAS endpoint is configured).

use std::sync::Arc;

use cc_common::cloudjj_v1::admin_server::Admin;
use cc_common::cloudjj_v1::{
    DeleteRepositoryRequest, DeleteRepositoryResponse, GetStatsRequest, GetStatsResponse,
    MirrorTreeRequest, MirrorTreeResponse, ObjectFormat, RegisterProjectRequest,
    RegisterProjectResponse,
};

use super::Inner;
use super::engine::repo_index_dir;
use crate::backend::validate_identifier;

/// `cloudjj.v1.Admin` implementation sharing caches with [`super::CloudJjWorkspacesService`].
#[derive(Clone)]
pub struct CloudJjAdminService {
    inner: Arc<Inner>,
}

impl CloudJjAdminService {
    pub(super) fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }
}

#[tonic::async_trait]
impl Admin for CloudJjAdminService {
    async fn register_project(
        &self,
        request: tonic::Request<RegisterProjectRequest>,
    ) -> Result<tonic::Response<RegisterProjectResponse>, tonic::Status> {
        let store = self.inner.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        match ObjectFormat::try_from(req.object_format) {
            Ok(ObjectFormat::Unspecified | ObjectFormat::Sha1) => {}
            Ok(ObjectFormat::Sha256) => {
                return Err(tonic::Status::unimplemented(
                    "SHA-256 projects are not yet implemented; only SHA-1 is supported",
                ));
            }
            Err(_) => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unknown object_format value: {}",
                    req.object_format
                )));
            }
        }
        let existed = store.is_project_registered(&project_id).await?;
        if !existed {
            store.register_project(&project_id, None).await?;
        }
        Ok(tonic::Response::new(RegisterProjectResponse {
            project_id,
            object_format: ObjectFormat::Sha1 as i32,
            created: !existed,
            created_at_unix_ms: 0,
        }))
    }

    async fn delete_repository(
        &self,
        request: tonic::Request<DeleteRepositoryRequest>,
    ) -> Result<tonic::Response<DeleteRepositoryResponse>, tonic::Status> {
        let store = self.inner.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        let repo_id = req.repo_id.trim();
        validate_identifier(repo_id, "repo_id")?;
        let project_id = req.project_id.trim();
        let expected_project = if project_id.is_empty() {
            None
        } else {
            validate_identifier(project_id, "project_id")?;
            Some(project_id)
        };
        // Resolve the project first so the replica-local index cache can be dropped too.
        let bound_project = store
            .resolve_repo_project(repo_id, "deleting a repository")
            .await
            .ok();
        let deleted = store.delete_repository(repo_id, expected_project).await?;
        self.inner.pending.remove_repo(repo_id);
        if let Some(bound) = bound_project {
            let dir = repo_index_dir(&self.inner.config.index_dir, &bound, repo_id);
            let _ = tokio::fs::remove_dir_all(dir).await;
        }
        self.inner.metrics.record_repository_deleted(repo_id);
        Ok(tonic::Response::new(DeleteRepositoryResponse { deleted }))
    }

    async fn mirror_tree(
        &self,
        request: tonic::Request<MirrorTreeRequest>,
    ) -> Result<tonic::Response<MirrorTreeResponse>, tonic::Status> {
        let store = self.inner.authorizer.authorize_read(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim();
        validate_identifier(project_id, "project_id")?;
        let commit_hex = req.commit_id.trim();
        let commit_id = hex::decode(commit_hex)
            .ok()
            .filter(|b| b.len() == cc_common::COMMIT_ID_LENGTH)
            .ok_or_else(|| {
                tonic::Status::invalid_argument(format!(
                    "commit_id {commit_hex:?} must be a {}-char hex digest",
                    cc_common::COMMIT_ID_LENGTH * 2
                ))
            })?;
        let Some(mirror) = self.inner.config.cas_mirror.as_ref() else {
            return Err(tonic::Status::failed_precondition(
                "MirrorTree needs a Bazel remote cache: start jj-cc-server with \
                 --bazel-cas-endpoint grpc://HOST:PORT (and --bazel-cas-instance-name)",
            ));
        };
        let project = store
            .resolve_project_namespace(project_id, "mirroring a commit tree")
            .await?;
        let stats = mirror
            .mirror_commit(&store.composite_store(), &project, &commit_id)
            .await?;
        Ok(tonic::Response::new(MirrorTreeResponse {
            tree_id: stats.tree_id,
            total_blobs: stats.total_blobs,
            uploaded_blobs: stats.uploaded_blobs,
            uploaded_bytes: stats.uploaded_bytes,
        }))
    }

    async fn get_stats(
        &self,
        _request: tonic::Request<GetStatsRequest>,
    ) -> Result<tonic::Response<GetStatsResponse>, tonic::Status> {
        let snap = self.inner.metrics.snapshot();
        Ok(tonic::Response::new(GetStatsResponse {
            total_commits: snap.total_commits,
            commits_per_second: snap.commits_per_second,
            active_workspaces: snap.active_workspaces,
            rpc_p50_ms: snap.rpc_p50_ms,
            rpc_p95_ms: snap.rpc_p95_ms,
            cas_mirror_dropped_total: snap.cas_mirror_dropped_total,
        }))
    }
}
