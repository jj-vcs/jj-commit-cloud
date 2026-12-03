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

//! gRPC `WorkspaceService` implementation persisting per-workspace checkout state in
//! [`CompositeStore`] via [`AuthorizedStoreFactory`].
//!
//! # Authority and Crash-Safety Ordering
//! Every RPC handler obtains a request-scoped [`AuthorizedStore`](crate::auth::AuthorizedStore)
//! from [`AuthorizedStoreFactory`], enforcing OIDC actor repository-suffix policy on workspace
//! mutations. Clients update `WorkspaceState` (`commit_id`, `operation_id`, `tree_id` / `tree_ids`,
//! `conflict_labels`, and `sparse_patterns`) after committing the underlying `Operation`,
//! `Commit`, and `Tree` objects in `OpStoreService` and `BackendService`. `UpdateWorkspace`
//! verifies that referenced non-root operations/views, commits, and trees exist (returning
//! `FAILED_PRECONDITION` if missing) and derives `commit_id` from
//! `View.wc_commit_ids[workspace_name]` when `commit_id` is empty.
//!
//! # Concurrency and Merge Invariants
//! Keyed by `(repo_id, workspace_name)`, matching `jj_lib`'s `View.wc_commit_ids` map, with
//! `user` stored as a mutable non-key attribute. Upserts are idempotent across retries, and
//! `DeleteWorkspace` is advisory because active workspaces upsert their record on finish.
//!
//! # Cross-Process and RPC Boundaries
//! `CheckWorkingCopyChanges` resolves `repo_id -> project_id` through `CompositeStore`
//! and compares `WorkspaceState.tree_ids` against `Commit.root_tree_id` (preserving full
//! `Merge<TreeId>` algebraic conflict sides) without client I/O.

// Legacy single-tree fields (`tree_id`, `current_tree_id`, `commit_tree_id`) remain
// populated for legacy single-tree clients.
#![allow(deprecated)]

use std::collections::HashSet;
use std::sync::Arc;

use jj_server_common::workspace::workspace_service_server::WorkspaceService;
use jj_server_common::workspace::*;
use tonic::{Request, Response, Status};
use tracing::info;

use crate::auth::AuthorizedStoreFactory;
use crate::metrics::ServerMetrics;
use crate::store::CompositeStore;

const DEFAULT_LIST_WORKSPACES_PAGE_SIZE: usize = 500;
const MAX_LIST_WORKSPACES_PAGE_SIZE: usize = 1000;
const MAX_LIST_WORKSPACES_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const MAX_REPO_ID_LEN: usize = 128;
const MAX_SEGMENT_LEN: usize = 256;
const MAX_WORKSPACE_TREE_TERMS: usize = 1025;
const MAX_CONFLICT_LABELS_BYTES: usize = 64 * 1024;
const MAX_SPARSE_PATTERNS: usize = 4096;
const MAX_SPARSE_PATTERNS_BYTES: usize = 256 * 1024;
const MAX_CURSOR_HEX_LEN: usize = 16 * 1024;
const WORKSPACE_CURSOR_PREFIX: &str = "v1:";

fn validate_repo_id(repo_id: &str) -> Result<(), Status> {
    if repo_id.is_empty()
        || repo_id.len() > MAX_REPO_ID_LEN
        || repo_id == "."
        || repo_id == ".."
        || !repo_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(Status::invalid_argument(
            "repo_id must be 1..=128 ASCII [A-Za-z0-9._-] characters (excluding '.' and '..')",
        ));
    }
    Ok(())
}

fn validate_workspace_field(val: &str, field: &str, allow_empty: bool) -> Result<(), Status> {
    if val.is_empty() {
        return if allow_empty {
            Ok(())
        } else {
            Err(Status::invalid_argument(format!(
                "{field} must not be empty"
            )))
        };
    }
    if val.len() > MAX_SEGMENT_LEN || val.trim().is_empty() || val.chars().any(char::is_control) {
        return Err(Status::invalid_argument(format!(
            "{field} must be <= {MAX_SEGMENT_LEN} non-control bytes and not whitespace-only"
        )));
    }
    Ok(())
}

fn validate_sparse_pattern(pat: &str) -> Result<(), Status> {
    if pat.is_empty() {
        return Ok(());
    }
    if pat.starts_with('/') || pat.ends_with('/') || pat.contains("//") || pat.contains('\0') {
        return Err(Status::invalid_argument(format!(
            "invalid RepoPath sparse pattern {pat:?}"
        )));
    }
    for comp in pat.split('/') {
        if comp.is_empty() || comp == "." || comp == ".." {
            return Err(Status::invalid_argument(format!(
                "invalid path component {comp:?} in sparse pattern {pat:?}"
            )));
        }
    }
    Ok(())
}

fn encode_workspace_cursor(workspace_name: &str) -> String {
    format!(
        "{WORKSPACE_CURSOR_PREFIX}{}",
        hex::encode(workspace_name.as_bytes())
    )
}

fn decode_workspace_cursor(token: &str) -> Result<String, Status> {
    // Version prefix distinguishes valid cursors from arbitrary unprefixed strings.
    let Some(hex_payload) = token.strip_prefix(WORKSPACE_CURSOR_PREFIX) else {
        return Err(Status::invalid_argument(
            "malformed ListWorkspaces page_token",
        ));
    };
    if hex_payload.is_empty() || hex_payload.len() > MAX_CURSOR_HEX_LEN {
        return Err(Status::invalid_argument(
            "malformed ListWorkspaces page_token",
        ));
    }
    let raw = hex::decode(hex_payload)
        .map_err(|_| Status::invalid_argument("malformed ListWorkspaces page_token"))?;
    let decoded = String::from_utf8(raw)
        .map_err(|_| Status::invalid_argument("malformed ListWorkspaces page_token"))?;
    // Reject NUL bytes up front so all metadata backends reject malformed cursors consistently.
    if decoded.is_empty() || decoded.contains('\0') {
        return Err(Status::invalid_argument(
            "malformed ListWorkspaces page_token",
        ));
    }
    Ok(decoded)
}

#[derive(Clone)]
pub struct JjServerWorkspaceService {
    authorizer: AuthorizedStoreFactory,
    metrics: ServerMetrics,
}

impl JjServerWorkspaceService {
    pub fn new(store: Arc<CompositeStore>) -> Self {
        Self::with_metrics(store, ServerMetrics::new())
    }

    pub fn with_metrics(store: Arc<CompositeStore>, metrics: ServerMetrics) -> Self {
        Self::with_authorized_store(AuthorizedStoreFactory::new(store), metrics)
    }

    pub fn with_authorized_store(
        authorizer: AuthorizedStoreFactory,
        metrics: ServerMetrics,
    ) -> Self {
        Self {
            authorizer,
            metrics,
        }
    }

    pub fn with_actor_repo_suffix_enforcement(mut self, enforce: bool) -> Self {
        self.authorizer = self.authorizer.with_actor_repo_suffix_enforcement(enforce);
        self
    }
}

#[tonic::async_trait]
impl WorkspaceService for JjServerWorkspaceService {
    async fn get_workspace(
        &self,
        request: Request<GetWorkspaceRequest>,
    ) -> Result<Response<GetWorkspaceResponse>, Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_repo_id(&req.repo_id)?;
        validate_workspace_field(&req.workspace_name, "workspace_name", false)?;
        let workspace = store
            .get_workspace(&req.repo_id, &req.workspace_name)
            .await?;
        Ok(Response::new(GetWorkspaceResponse { workspace }))
    }

    async fn update_workspace(
        &self,
        request: Request<UpdateWorkspaceRequest>,
    ) -> Result<Response<UpdateWorkspaceResponse>, Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        let expected_operation_id = req.expected_operation_id;
        if let Some(ref exp) = expected_operation_id
            && !exp.is_empty()
            && exp.len() != jj_server_common::OPERATION_ID_LENGTH
        {
            return Err(Status::invalid_argument(format!(
                "UpdateWorkspaceRequest expected_operation_id must be 0 or {} bytes (got {} bytes)",
                jj_server_common::OPERATION_ID_LENGTH,
                exp.len()
            )));
        }
        let mut ws = req
            .workspace
            .ok_or_else(|| Status::invalid_argument("WorkspaceState payload is required"))?;
        validate_repo_id(&ws.repo_id)?;
        store.ensure_repo_write_authorized(&ws.repo_id)?;
        validate_workspace_field(&ws.user, "user", true)?;
        validate_workspace_field(&ws.workspace_name, "workspace_name", false)?;

        if ws.tree_id.is_empty() && ws.tree_ids.is_empty() {
            return Err(Status::invalid_argument(
                "at least one of workspace tree_id or tree_ids must be populated",
            ));
        }
        if !ws.tree_ids.is_empty() {
            if ws.tree_ids.len() > MAX_WORKSPACE_TREE_TERMS {
                return Err(Status::invalid_argument(format!(
                    "workspace tree_ids count ({}) exceeds maximum ({MAX_WORKSPACE_TREE_TERMS})",
                    ws.tree_ids.len()
                )));
            }
            if ws.tree_ids.len().is_multiple_of(2) {
                return Err(Status::invalid_argument(format!(
                    "workspace tree_ids must have odd length (got {})",
                    ws.tree_ids.len()
                )));
            }
            for tid in &ws.tree_ids {
                if tid.len() != jj_server_common::TREE_ID_LENGTH {
                    return Err(Status::invalid_argument(format!(
                        "workspace tree_ids entry must be {} bytes (got {} bytes)",
                        jj_server_common::TREE_ID_LENGTH,
                        tid.len()
                    )));
                }
            }
            if !ws.tree_id.is_empty() && ws.tree_id != ws.tree_ids[0] {
                return Err(Status::invalid_argument(
                    "workspace tree_id does not match tree_ids[0]",
                ));
            }
            ws.tree_id = ws.tree_ids[0].clone();
        } else {
            if ws.tree_id.len() != jj_server_common::TREE_ID_LENGTH {
                return Err(Status::invalid_argument(format!(
                    "workspace tree_id must be {} bytes (got {} bytes)",
                    jj_server_common::TREE_ID_LENGTH,
                    ws.tree_id.len()
                )));
            }
            ws.tree_ids = vec![ws.tree_id.clone()];
        }

        let valid_label_len =
            ws.conflict_labels.is_empty() || ws.conflict_labels.len() == ws.tree_ids.len();
        if !valid_label_len {
            return Err(Status::invalid_argument(format!(
                "workspace conflict_labels count ({}) must be empty or match tree_ids count ({})",
                ws.conflict_labels.len(),
                ws.tree_ids.len()
            )));
        }
        let mut total_label_bytes = 0usize;
        for label in &ws.conflict_labels {
            if label.contains('\n') {
                return Err(Status::invalid_argument(
                    "workspace conflict_labels must not contain newline characters",
                ));
            }
            total_label_bytes = total_label_bytes.saturating_add(label.len());
            if total_label_bytes > MAX_CONFLICT_LABELS_BYTES {
                return Err(Status::invalid_argument(format!(
                    "workspace conflict_labels total bytes exceed maximum ({MAX_CONFLICT_LABELS_BYTES})"
                )));
            }
        }
        if ws.conflict_labels.iter().all(|l| l.is_empty()) {
            ws.conflict_labels.clear();
        } else if ws.tree_ids.len() == 1 {
            return Err(Status::invalid_argument(
                "workspace conflict_labels must be empty for a resolved single-tree workspace",
            ));
        }

        if ws.sparse_patterns.len() > MAX_SPARSE_PATTERNS {
            return Err(Status::invalid_argument(format!(
                "workspace sparse_patterns count ({}) exceeds maximum ({MAX_SPARSE_PATTERNS})",
                ws.sparse_patterns.len()
            )));
        }
        let mut total_sparse_bytes = 0usize;
        for pat in &ws.sparse_patterns {
            total_sparse_bytes = total_sparse_bytes.saturating_add(pat.len());
            if total_sparse_bytes > MAX_SPARSE_PATTERNS_BYTES {
                return Err(Status::invalid_argument(format!(
                    "workspace sparse_patterns total bytes exceed maximum ({MAX_SPARSE_PATTERNS_BYTES})"
                )));
            }
            validate_sparse_pattern(pat)?;
        }
        if ws.sparse_patterns.is_empty() && !ws.sparse_patterns_set {
            ws.sparse_patterns.push(String::new());
        }
        ws.sparse_patterns_set = true;

        if ws.operation_id.is_empty() {
            ws.operation_id = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        } else if ws.operation_id.len() != jj_server_common::OPERATION_ID_LENGTH {
            return Err(Status::invalid_argument(format!(
                "workspace operation_id must be {} bytes (got {} bytes)",
                jj_server_common::OPERATION_ID_LENGTH,
                ws.operation_id.len()
            )));
        }
        if !ws.commit_id.is_empty() && ws.commit_id.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(Status::invalid_argument(format!(
                "workspace commit_id must be {} bytes (got {} bytes)",
                jj_server_common::COMMIT_ID_LENGTH,
                ws.commit_id.len()
            )));
        }

        // Pin `project_id` before validating operation/view state so a concurrent delete and
        // re-register under a different project is rejected atomically at commit time.
        let project_id = store
            .resolve_repo_project(&ws.repo_id, "updating workspace")
            .await?;

        let mut derived_from_view: Option<Vec<u8>> = None;
        if !ws.operation_id.is_empty()
            && ws.operation_id.as_slice() != jj_server_common::ROOT_OPERATION_ID_BYTES
        {
            let op = match store
                .get_operation_for_project(&ws.repo_id, &project_id, &ws.operation_id)
                .await?
            {
                Some(op) => op,
                None => {
                    store
                        .verify_repo_project(&ws.repo_id, &project_id, "updating workspace")
                        .await?;
                    return Err(Status::failed_precondition(format!(
                        "workspace operation {} does not exist in repo '{}'; publish operation before updating workspace",
                        hex::encode(&ws.operation_id),
                        ws.repo_id
                    )));
                }
            };
            if op.view_id.as_slice() != jj_server_common::ROOT_VIEW_ID_BYTES {
                if ws.commit_id.is_empty() {
                    let view = match store
                        .get_view_for_project(&ws.repo_id, &project_id, &op.view_id)
                        .await?
                    {
                        Some(view) => view,
                        None => {
                            store
                                .verify_repo_project(&ws.repo_id, &project_id, "updating workspace")
                                .await?;
                            return Err(Status::failed_precondition(format!(
                                "view {} referenced by workspace operation {} does not exist in repo '{}'",
                                hex::encode(&op.view_id),
                                hex::encode(&ws.operation_id),
                                ws.repo_id
                            )));
                        }
                    };
                    derived_from_view = view.wc_commit_ids.get(&ws.workspace_name).cloned();
                } else if !store
                    .has_view_for_project(&ws.repo_id, &project_id, &op.view_id)
                    .await?
                {
                    store
                        .verify_repo_project(&ws.repo_id, &project_id, "updating workspace")
                        .await?;
                    return Err(Status::failed_precondition(format!(
                        "view {} referenced by workspace operation {} does not exist in repo '{}'",
                        hex::encode(&op.view_id),
                        hex::encode(&ws.operation_id),
                        ws.repo_id
                    )));
                }
            }
        }

        if ws.commit_id.is_empty() {
            if let Some(wc_id) = derived_from_view {
                ws.commit_id = wc_id;
            } else if ws.operation_id.is_empty()
                || ws.operation_id.as_slice() == jj_server_common::ROOT_OPERATION_ID_BYTES
            {
                ws.commit_id = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
            } else {
                return Err(Status::invalid_argument(format!(
                    "workspace commit_id is empty and operation {} has no wc_commit_ids entry for '{}'",
                    hex::encode(&ws.operation_id),
                    ws.workspace_name
                )));
            }
        }
        if ws.commit_id.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(Status::invalid_argument(format!(
                "workspace commit_id must be {} bytes (got {} bytes)",
                jj_server_common::COMMIT_ID_LENGTH,
                ws.commit_id.len()
            )));
        }

        if ws.commit_id.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES
            && !store.has_commit(&project_id, &ws.commit_id).await?
        {
            store
                .verify_repo_project(&ws.repo_id, &project_id, "updating workspace")
                .await?;
            return Err(Status::failed_precondition(format!(
                "workspace commit {} does not exist in project '{}'; write commit before updating workspace",
                hex::encode(&ws.commit_id),
                project_id
            )));
        }
        let mut seen_trees: HashSet<&[u8]> = HashSet::with_capacity(ws.tree_ids.len());
        let unique_trees: Vec<Vec<u8>> = ws
            .tree_ids
            .iter()
            .filter(|tid| {
                tid.as_slice() != jj_server_common::EMPTY_TREE_ID_BYTES
                    && seen_trees.insert(tid.as_slice())
            })
            .cloned()
            .collect();
        if !unique_trees.is_empty() {
            let existing_trees = store
                .find_existing_trees(&project_id, &unique_trees)
                .await?;
            for tid in &unique_trees {
                if !existing_trees.contains(tid.as_slice()) {
                    store
                        .verify_repo_project(&ws.repo_id, &project_id, "updating workspace")
                        .await?;
                    return Err(Status::failed_precondition(format!(
                        "workspace tree {} does not exist in project '{}'; write tree before updating workspace",
                        hex::encode(tid),
                        project_id
                    )));
                }
            }
        }

        info!(
            "Update workspace '{}' for user '{}' in repo '{}'",
            ws.workspace_name, ws.user, ws.repo_id
        );
        store
            .put_workspace_cas_for_project(&project_id, &ws, expected_operation_id.as_deref())
            .await?;
        self.metrics
            .record_workspace_upsert(&ws.repo_id, &ws.workspace_name);
        Ok(Response::new(UpdateWorkspaceResponse {
            success: true,
            workspace: Some(ws),
        }))
    }

    async fn list_workspaces(
        &self,
        request: Request<ListWorkspacesRequest>,
    ) -> Result<Response<ListWorkspacesResponse>, Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_repo_id(&req.repo_id)?;
        let cursor = if req.page_token.is_empty() {
            None
        } else {
            Some(decode_workspace_cursor(&req.page_token)?)
        };
        let limit = if req.page_size == 0 {
            DEFAULT_LIST_WORKSPACES_PAGE_SIZE
        } else {
            (req.page_size as usize).min(MAX_LIST_WORKSPACES_PAGE_SIZE)
        };

        let (workspaces, has_more) = store
            .list_workspaces_page(
                &req.repo_id,
                cursor.as_deref(),
                limit,
                Some(MAX_LIST_WORKSPACES_RESPONSE_BYTES),
            )
            .await?;
        let next_page_token = if has_more {
            let last = workspaces.last().expect("page has at least one record");
            encode_workspace_cursor(&last.workspace_name)
        } else {
            String::new()
        };

        Ok(Response::new(ListWorkspacesResponse {
            workspaces,
            next_page_token,
        }))
    }

    async fn check_working_copy_changes(
        &self,
        request: Request<CheckWorkingCopyChangesRequest>,
    ) -> Result<Response<CheckWorkingCopyChangesResponse>, Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_repo_id(&req.repo_id)?;
        validate_workspace_field(&req.workspace_name, "workspace_name", false)?;
        let (project_id, ws) = store
            .get_workspace_with_project(&req.repo_id, &req.workspace_name)
            .await?;
        let ws = ws.ok_or_else(|| {
            Status::not_found(format!(
                "workspace '{}' not found in repo '{}'",
                req.workspace_name, req.repo_id
            ))
        })?;

        let current_tree_ids = if !ws.tree_ids.is_empty() {
            ws.tree_ids
        } else if !ws.tree_id.is_empty() {
            vec![ws.tree_id.clone()]
        } else {
            vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()]
        };

        let commit_tree_ids = if ws.commit_id.is_empty()
            || ws.commit_id.as_slice() == jj_server_common::ROOT_COMMIT_ID_BYTES
        {
            vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()]
        } else {
            let commit = store.get_commit(&project_id, &ws.commit_id).await?;
            if commit.root_tree_id.is_empty() {
                vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()]
            } else {
                commit.root_tree_id
            }
        };

        let current_tree_id = current_tree_ids
            .first()
            .cloned()
            .unwrap_or_else(|| jj_server_common::EMPTY_TREE_ID_BYTES.to_vec());
        let commit_tree_id = commit_tree_ids
            .first()
            .cloned()
            .unwrap_or_else(|| jj_server_common::EMPTY_TREE_ID_BYTES.to_vec());
        let has_changes = current_tree_ids != commit_tree_ids;

        Ok(Response::new(CheckWorkingCopyChangesResponse {
            has_changes,
            current_tree_id,
            commit_tree_id,
            current_tree_ids,
            commit_tree_ids,
        }))
    }

    async fn delete_workspace(
        &self,
        request: Request<DeleteWorkspaceRequest>,
    ) -> Result<Response<DeleteWorkspaceResponse>, Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        validate_repo_id(&req.repo_id)?;
        store.ensure_repo_write_authorized(&req.repo_id)?;
        validate_workspace_field(&req.workspace_name, "workspace_name", false)?;
        info!(
            "Delete workspace '{}' in repo '{}'",
            req.workspace_name, req.repo_id
        );
        let existed = store
            .delete_workspace(&req.repo_id, &req.workspace_name)
            .await?;
        self.metrics
            .record_workspace_deleted(&req.repo_id, &req.workspace_name);
        Ok(Response::new(DeleteWorkspaceResponse { existed }))
    }
}

#[cfg(test)]
mod tests;
