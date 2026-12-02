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

//! Workspace state persistence and compare-and-swap helpers on `CompositeStore`.
//!
//! # Authority and Crash-Safety Ordering
//! Workspace updates verify repository membership and optional expected operation-head
//! preconditions before recording new working-copy state in `MetadataStore`.
//!
//! # Concurrency and Merge Invariants
//! Compare-and-swap precondition checks normalize empty and root operation identifiers so
//! retried workspace updates stay idempotent across clients.

use jj_server_common::workspace::WorkspaceState;

use super::CompositeStore;
use crate::store::{StoreError, StoreResult};

impl CompositeStore {
    pub async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        self.ensure_repo_registered(repo_id, "reading workspaces")
            .await?;
        let res = self.metadata.get_workspace(repo_id, workspace_name).await;
        self.evict_repo_project_on_error(repo_id, None, &res);
        res
    }

    /// Atomically reads a workspace together with its live owning `project_id`, failing with
    /// [`StoreError::RepoNotFound`] if `repo_id` is not registered.
    pub async fn get_workspace_with_project(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<(String, Option<WorkspaceState>)> {
        let res = self
            .metadata
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await;
        self.evict_repo_project_on_error(repo_id, None, &res);
        let Some((project_id, ws)) = res? else {
            self.evict_repo_project(repo_id);
            return Err(StoreError::RepoNotFound {
                repo_id: repo_id.to_string(),
                action: "reading workspaces".to_string(),
            });
        };
        self.evict_repo_project_if_cached_differs(repo_id, &project_id);
        Ok((project_id, ws))
    }

    pub async fn put_workspace(&self, workspace: &WorkspaceState) -> StoreResult<()> {
        self.put_workspace_cas(workspace, None).await
    }

    pub async fn put_workspace_cas(
        &self,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        validate_workspace_cas_inputs(workspace, expected_operation_id)?;
        let project_id = self
            .resolve_repo_project(&workspace.repo_id, "updating workspaces")
            .await?;
        self.put_workspace_cas_for_project(&project_id, workspace, expected_operation_id)
            .await
    }

    pub async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        validate_workspace_cas_inputs(workspace, expected_operation_id)?;
        let mut normalized = workspace.clone();
        if normalized.operation_id.is_empty() {
            normalized.operation_id = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        }
        #[allow(deprecated)]
        if normalized.tree_ids.is_empty() && !normalized.tree_id.is_empty() {
            normalized.tree_ids = vec![normalized.tree_id.clone()];
        } else if normalized.tree_id.is_empty()
            && let Some(first) = normalized.tree_ids.first()
        {
            normalized.tree_id = first.clone();
        }
        let res = self
            .metadata
            .put_workspace_cas_for_project(
                expected_project_id,
                &normalized,
                expected_operation_id,
                self.config.validate_dependencies,
            )
            .await;
        self.evict_repo_project_on_error(&workspace.repo_id, Some(expected_project_id), &res);
        res
    }

    pub async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
        self.ensure_repo_registered(repo_id, "listing workspaces")
            .await?;
        let res = self.metadata.list_workspaces(repo_id).await;
        self.evict_repo_project_on_error(repo_id, None, &res);
        res
    }

    pub async fn list_workspaces_page(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        self.ensure_repo_registered(repo_id, "listing workspaces")
            .await?;
        let res = self
            .metadata
            .list_workspaces_page(repo_id, after_workspace_name, limit, max_bytes)
            .await;
        self.evict_repo_project_on_error(repo_id, None, &res);
        res
    }

    pub async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        let res = self
            .metadata
            .list_workspaces_page_for_project(
                repo_id,
                expected_project_id,
                after_workspace_name,
                limit,
                max_bytes,
            )
            .await;
        self.evict_repo_project_on_error(repo_id, Some(expected_project_id), &res);
        res
    }

    pub async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
        match self
            .ensure_repo_registered(repo_id, "deleting workspaces")
            .await
        {
            Ok(()) => {}
            Err(StoreError::RepoNotFound { .. }) => return Ok(false),
            Err(err) => return Err(err),
        }
        let res = self
            .metadata
            .delete_workspace(repo_id, workspace_name)
            .await;
        self.evict_repo_project_on_error(repo_id, None, &res);
        res
    }

    pub async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        let res = self
            .metadata
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
            .await;
        self.evict_repo_project_on_error(repo_id, Some(expected_project_id), &res);
        match res {
            Ok(existed) => Ok(existed),
            Err(StoreError::RepoNotFound { .. }) => Ok(false),
            Err(err) => Err(err),
        }
    }
}

fn validate_workspace_cas_inputs(
    workspace: &WorkspaceState,
    expected_operation_id: Option<&[u8]>,
) -> StoreResult<()> {
    if workspace.repo_id.trim().is_empty() || workspace.workspace_name.trim().is_empty() {
        return Err(StoreError::InvalidArgument(
            "workspace repo_id and workspace_name must be non-empty".to_string(),
        ));
    }
    if let Some(exp) = expected_operation_id
        && !exp.is_empty()
        && exp.len() != jj_server_common::OPERATION_ID_LENGTH
    {
        return Err(StoreError::InvalidArgument(format!(
            "expected_operation_id must be 0 or {} bytes (got {} bytes)",
            jj_server_common::OPERATION_ID_LENGTH,
            exp.len()
        )));
    }
    Ok(())
}

pub(crate) fn check_workspace_cas_precondition(
    existing: Option<&WorkspaceState>,
    target: &WorkspaceState,
    expected_operation_id: Option<&[u8]>,
) -> StoreResult<bool> {
    let Some(exp) = expected_operation_id else {
        return Ok(false);
    };
    fn normalize_op(op: &[u8]) -> &[u8] {
        if op.is_empty() {
            &jj_server_common::ROOT_OPERATION_ID_BYTES[..]
        } else {
            op
        }
    }
    if let Some(cur) = existing {
        let cur_op = normalize_op(&cur.operation_id);
        let target_op = normalize_op(&target.operation_id);
        if cur.user == target.user
            && cur.commit_id == target.commit_id
            && cur_op == target_op
            && cur.tree_ids == target.tree_ids
            && cur.sparse_patterns == target.sparse_patterns
            && cur.conflict_labels == target.conflict_labels
        {
            return Ok(true);
        }
        if exp.is_empty() {
            return Err(StoreError::CasConflict(format!(
                "workspace '{}' already exists in repo '{}'",
                target.workspace_name, target.repo_id
            )));
        }
        if cur_op != exp {
            return Err(StoreError::CasConflict(format!(
                "workspace '{}' operation_id changed concurrently in repo '{}' (expected {}, found {})",
                target.workspace_name,
                target.repo_id,
                hex::encode(exp),
                hex::encode(cur_op)
            )));
        }
    } else if !exp.is_empty() {
        return Err(StoreError::CasConflict(format!(
            "workspace '{}' does not exist in repo '{}'",
            target.workspace_name, target.repo_id
        )));
    }
    Ok(false)
}
