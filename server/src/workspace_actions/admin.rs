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

//! `jj_server.v1.Admin` control-plane service mapped onto existing project registration,
//! repository deletion, and the `/statz` metrics snapshot. `MirrorTree` is UNIMPLEMENTED
//! because jj-server has no remote execution CAS mirror.

use std::sync::Arc;

use jj_server_common::v1::admin_server::Admin;
use jj_server_common::v1::{
    DeleteRepositoryRequest, DeleteRepositoryResponse, GetStatsRequest, GetStatsResponse,
    MirrorTreeRequest, MirrorTreeResponse, ObjectFormat, RegisterProjectRequest,
    RegisterProjectResponse,
};

use super::Inner;
use crate::backend::validate_identifier;

/// `jj_server.v1.Admin` implementation sharing caches with [`super::JjServerWorkspacesService`].
#[derive(Clone)]
pub struct JjServerAdminService {
    inner: Arc<Inner>,
}

impl JjServerAdminService {
    pub(super) fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }
}

#[tonic::async_trait]
impl Admin for JjServerAdminService {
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
        let remote_addr = request
            .remote_addr()
            .map_or_else(|| "unknown".to_string(), |addr| addr.to_string());
        let caller = store.caller_identity();
        let caller_kind = caller.map_or("unauthenticated", |c| c.kind.as_str());
        let caller_subject = caller.map(|c| c.subject.as_str());
        let caller_uid = caller.and_then(|c| c.actor_uid.as_deref());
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
        let delete_res: Result<
            (bool, Vec<String>, tokio::sync::OwnedMutexGuard<()>),
            tonic::Status,
        > = async {
            store.ensure_repo_write_authorized(repo_id)?;
            if let Some(pid) = expected_project {
                store.check_project_access(pid)?;
            }
            // Resolve the project (and check ProjectAccessPolicy) before taking the repo write mutex.
            let pre_lock_project = match store
                .resolve_repo_project(repo_id, "deleting a repository")
                .await
            {
                Ok(pid) => Some(pid),
                Err(crate::store::StoreError::RepoNotFound { .. }) => None,
                Err(err) => return Err(err.into()),
            };
            let guard = self.inner.repo_write_locks.lock_repo_write(repo_id).await?;
            // Re-resolve under the lock in case the repository was rebound while waiting.
            let post_lock_project = match store
                .resolve_repo_project(repo_id, "deleting a repository")
                .await
            {
                Ok(pid) => Some(pid),
                Err(crate::store::StoreError::RepoNotFound { .. }) => None,
                Err(err) => return Err(err.into()),
            };
            let mut candidate_projects = Vec::new();
            for pid in post_lock_project
                .into_iter()
                .chain(pre_lock_project)
                .chain(expected_project.map(str::to_string))
            {
                if !candidate_projects.iter().any(|p| p == &pid) {
                    candidate_projects.push(pid);
                }
            }
            let deleted = store.delete_repository(repo_id, expected_project).await?;
            Ok((deleted, candidate_projects, guard))
        }
        .await;

        let (deleted, candidate_projects, guard) = match delete_res {
            Ok(outcome) => outcome,
            Err(status) => {
                if status.code() == tonic::Code::FailedPrecondition
                    && let Some(expected) = expected_project
                {
                    self.inner
                        .repo_cache
                        .invalidate_repo_projects(repo_id, &[expected]);
                }
                tracing::warn!(
                    target: "audit",
                    event = "delete_repository_rejected",
                    repo_id = %repo_id,
                    project_id = ?expected_project,
                    remote_addr = %remote_addr,
                    caller_kind = caller_kind,
                    caller_subject = ?caller_subject,
                    caller_uid = ?caller_uid,
                    code = ?status.code(),
                    error = %status.message(),
                    "Repository deletion rejected"
                );
                return Err(status);
            }
        };

        self.inner
            .cleanup_deleted_repo_locked(
                &guard,
                repo_id,
                deleted,
                expected_project,
                &candidate_projects,
            )
            .await;
        if deleted {
            self.inner.metrics.record_repository_deleted(repo_id);
        }
        drop(guard);
        tracing::warn!(
            target: "audit",
            event = "delete_repository",
            repo_id = %repo_id,
            project_id = ?expected_project,
            remote_addr = %remote_addr,
            caller_kind = caller_kind,
            caller_subject = ?caller_subject,
            caller_uid = ?caller_uid,
            existed = deleted,
            "Repository deleted"
        );
        Ok(tonic::Response::new(DeleteRepositoryResponse { deleted }))
    }

    async fn mirror_tree(
        &self,
        _request: tonic::Request<MirrorTreeRequest>,
    ) -> Result<tonic::Response<MirrorTreeResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "MirrorTree is not supported by jj-server: there is no remote execution CAS mirror",
        ))
    }

    async fn get_stats(
        &self,
        request: tonic::Request<GetStatsRequest>,
    ) -> Result<tonic::Response<GetStatsResponse>, tonic::Status> {
        super::reject_commit_scoped(&request)?;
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
