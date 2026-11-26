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

//! Storage trait and shared workspace normalization / optimistic CAS helpers for
//! `jj-cc-server`.
//!
//! # Concurrency and Merge Invariants
//! [`verify_workspace_cas`] enforces `UpdateWorkspaceRequest.expected_operation_id`
//! preconditions uniformly across `MemoryStore`, `SqliteStore`, and `SpannerStore`
//! (`None` = unconditional upsert, `Some(b"")` = create-only, `Some(op_id)` = require
//! existing normalized `operation_id == op_id`, with idempotent `OK` on identical retries).

use std::collections::HashSet;

use async_trait::async_trait;
use cc_common::backend::*;
use cc_common::op_store::*;
use cc_common::workspace::WorkspaceState;
use prost::Message;

pub mod memorystore;
pub mod spannerstore;
pub mod sqlitestore;

pub use memorystore::{CommitId, FileId, MemoryStore, OpId, ProjectId, RepoId, TreeId, ViewId};
pub use spannerstore::SpannerStore;
pub use sqlitestore::SqliteStore;

// Error returned by fallible store operations.
// Kept independent of any transport type so store implementations
// Note: a read that finds nothing is not an error — that is reported as
// `Ok(None)`. `Read` is reserved for the backend actually failing.
#[derive(Debug)]
pub enum StoreError {
    // A read from the storage backend failed (e.g. query/statement error or I/O failure).
    Read(String),
    // A write to the storage backend failed.
    Write(String),
    // A Compare-And-Swap (CAS) optimistic concurrency conflict occurred.
    CasConflict(String),
    // An existing immutable binding conflicts with the requested registration.
    AlreadyExists(String),
    // Data failed to be encoded into protobuf format.
    Encode(String),
    // Data was retrieved but could not be decoded, indicating corruption.
    Decode(String),
    // The blocking storage task failed to run to completion (e.g. panicked or was cancelled).
    Task(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Read(msg) => write!(f, "storage read error: {msg}"),
            StoreError::Write(msg) => write!(f, "storage write error: {msg}"),
            StoreError::CasConflict(msg) => write!(f, "CAS conflict: {msg}"),
            StoreError::AlreadyExists(msg) => write!(f, "already exists: {msg}"),
            StoreError::Encode(msg) => write!(f, "storage encode error: {msg}"),
            StoreError::Decode(msg) => write!(f, "stored data is corrupt: {msg}"),
            StoreError::Task(msg) => write!(f, "storage task error: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {}

pub type StoreResult<T> = Result<T, StoreError>;

/// Canonicalizes a persisted `WorkspaceState` record so reads and CAS comparisons
/// observe consistent defaults.
#[allow(deprecated)]
pub fn normalize_workspace_record(mut ws: WorkspaceState) -> WorkspaceState {
    if ws.operation_id.is_empty() {
        ws.operation_id = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();
    }
    if ws.tree_ids.is_empty() && !ws.tree_id.is_empty() {
        ws.tree_ids.push(ws.tree_id.clone());
    } else if ws.tree_id.is_empty() && !ws.tree_ids.is_empty() {
        ws.tree_id = ws.tree_ids[0].clone();
    }
    if ws.conflict_labels.iter().all(|l| l.is_empty()) {
        ws.conflict_labels.clear();
    }
    if ws.sparse_patterns.is_empty() && !ws.sparse_patterns_set {
        ws.sparse_patterns.push(String::new());
    }
    ws.sparse_patterns_set = true;
    ws
}

/// Decodes a persisted workspace row directly from its serialized `proto_data`
/// payload, pinning the row's key/column identity (`repo_id`, `user`,
/// `workspace_name`) and normalizing defaults.
///
/// Missing, empty, corrupt, or invariant-violating `proto_data` fails closed
/// with [`StoreError::Decode`].
pub fn decode_workspace_row(
    repo_id: String,
    user: String,
    workspace_name: String,
    proto_data: Option<Vec<u8>>,
) -> StoreResult<WorkspaceState> {
    let data = match proto_data {
        Some(data) if !data.is_empty() => data,
        _ => {
            return Err(StoreError::Decode(format!(
                "workspace '{workspace_name}' in repo '{repo_id}' is missing required proto_data"
            )));
        }
    };
    let mut decoded =
        WorkspaceState::decode(data.as_slice()).map_err(|e| StoreError::Decode(e.to_string()))?;
    decoded.repo_id = repo_id;
    decoded.user = user;
    decoded.workspace_name = workspace_name;
    let normalized = normalize_workspace_record(decoded);
    if normalized.tree_ids.is_empty() || normalized.tree_ids.len().is_multiple_of(2) {
        return Err(StoreError::Decode(format!(
            "workspace '{}' in repo '{}' has invalid tree_ids length {} (expected odd >= 1)",
            normalized.workspace_name,
            normalized.repo_id,
            normalized.tree_ids.len()
        )));
    }
    Ok(normalized)
}

/// Evaluates `UpdateWorkspaceRequest.expected_operation_id` preconditions against the
/// currently persisted workspace record (`existing`) and incoming normalized record (`incoming`).
pub fn verify_workspace_cas(
    existing: Option<&WorkspaceState>,
    incoming: &WorkspaceState,
    expected_operation_id: Option<&[u8]>,
) -> StoreResult<()> {
    let Some(expected) = expected_operation_id else {
        return Ok(());
    };
    let existing_norm = existing.cloned().map(normalize_workspace_record);
    let incoming_norm = normalize_workspace_record(incoming.clone());
    if expected.is_empty() {
        match existing_norm {
            None => Ok(()),
            Some(ex) if ex == incoming_norm => Ok(()),
            Some(_) => Err(StoreError::CasConflict(format!(
                "workspace '{}' in repo '{}' already exists",
                incoming.workspace_name, incoming.repo_id
            ))),
        }
    } else {
        match existing_norm {
            Some(ex) if ex == incoming_norm || ex.operation_id.as_slice() == expected => Ok(()),
            Some(ex) => Err(StoreError::CasConflict(format!(
                "workspace '{}' in repo '{}' operation_id mismatch: expected {}, found {}",
                incoming.workspace_name,
                incoming.repo_id,
                hex::encode(expected),
                hex::encode(&ex.operation_id)
            ))),
            None => Err(StoreError::CasConflict(format!(
                "workspace '{}' in repo '{}' does not exist (expected operation_id {})",
                incoming.workspace_name,
                incoming.repo_id,
                hex::encode(expected)
            ))),
        }
    }
}

/// Estimated serialized size of a `WorkspaceState` entry inside `ListWorkspacesResponse`
/// (protobuf length-delimited field tag + varint length overhead plus payload).
pub fn workspace_list_entry_bytes(ws: &WorkspaceState) -> usize {
    ws.encoded_len().saturating_add(8)
}

#[async_trait]
pub trait Store: Send + Sync {
    async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool>;
    async fn register_project(&self, project_id: String, name: Option<String>) -> StoreResult<()>;

    async fn is_repo_registered(&self, repo_id: &str) -> StoreResult<bool>;
    async fn register_repo(
        &self,
        repo_id: String,
        project_id: String,
        name: Option<String>,
    ) -> StoreResult<()>;
    async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>>;

    async fn get_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<Option<Commit>>;
    async fn has_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<bool> {
        Ok(self.get_commit(project_id, commit_id).await?.is_some())
    }
    async fn list_project_commit_ids(&self, project_id: &str) -> StoreResult<Vec<CommitId>>;
    async fn put_commit(
        &self,
        project_id: String,
        commit_id: Vec<u8>,
        commit: Commit,
    ) -> StoreResult<()>;

    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>>;
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        let mut found = HashSet::new();
        for tid in tree_ids {
            if self.get_tree(project_id, tid).await?.is_some() {
                found.insert(tid.clone());
            }
        }
        Ok(found)
    }
    async fn put_tree(
        &self,
        project_id: String,
        tree_id: Vec<u8>,
        entries: Vec<TreeEntry>,
    ) -> StoreResult<()>;

    async fn get_file(&self, project_id: &str, file_id: &[u8]) -> StoreResult<Option<Vec<u8>>>;
    async fn put_file(
        &self,
        project_id: String,
        file_id: Vec<u8>,
        content: Vec<u8>,
    ) -> StoreResult<()>;

    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>>;
    async fn put_operation(
        &self,
        repo_id: String,
        op_id: Vec<u8>,
        op: Operation,
    ) -> StoreResult<()>;

    async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>>;
    async fn has_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<bool> {
        Ok(self.get_view(repo_id, view_id).await?.is_some())
    }
    async fn put_view(&self, repo_id: String, view_id: Vec<u8>, view: View) -> StoreResult<()>;

    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<Vec<u8>>>>;
    // Updates op heads by removing `ids_to_remove` (if present) and appending `id_to_add`.
    // Validates that `ids_to_remove` are currently active to prevent stale client overwrites.
    async fn update_op_heads_append_new_remove_old(
        &self,
        repo_id: String,
        ids_to_remove: &[Vec<u8>],
        id_to_add: Vec<u8>,
    ) -> StoreResult<Vec<Vec<u8>>>;

    // Atomically compares the full set of currently active op heads against `expected_exact_heads`
    // and replaces them entirely with `[new_id]`. Fails immediately with `StoreError::CasConflict`
    // if the active set does not match `expected_exact_heads`. Used during server-side reconciliation.
    async fn update_op_heads_compare_and_swap(
        &self,
        repo_id: String,
        expected_exact_heads: &[Vec<u8>],
        new_id: Vec<u8>,
    ) -> StoreResult<Vec<Vec<u8>>>;

    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>>;
    async fn put_workspace(&self, workspace: WorkspaceState) -> StoreResult<()> {
        self.put_workspace_cas(workspace, None).await
    }
    async fn put_workspace_cas(
        &self,
        workspace: WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()>;
    async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool>;
    async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>>;
    /// Returns up to `limit` workspaces strictly after `after_workspace_name` in
    /// `workspace_name` UTF-8 byte order, stopping early once adding another record would exceed
    /// `max_bytes` (always returning at least one record when one exists) alongside a `has_more`
    /// flag.
    async fn list_workspaces_page(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(deprecated)]
    fn decode_workspace_row_decodes_proto_data_pins_identity_and_normalizes() {
        let commit = vec![0x11; cc_common::COMMIT_ID_LENGTH];
        let op = vec![0x22; cc_common::OPERATION_ID_LENGTH];
        let t1 = vec![0x33; cc_common::EMPTY_TREE_ID_BYTES.len()];
        let t2 = vec![0x44; cc_common::EMPTY_TREE_ID_BYTES.len()];
        let t3 = vec![0x55; cc_common::EMPTY_TREE_ID_BYTES.len()];

        // Conflicted 3-term workspace decodes directly from proto_data while pinning
        // repo_id, user, and workspace_name from the row key/columns.
        let stored_ws = WorkspaceState {
            repo_id: "embedded-repo".to_string(),
            user: "embedded-user".to_string(),
            workspace_name: "embedded-ws".to_string(),
            commit_id: commit.clone(),
            operation_id: op.clone(),
            tree_id: Vec::new(),
            sparse_patterns: vec!["src".to_string()],
            tree_ids: vec![t1.clone(), t2.clone(), t3.clone()],
            conflict_labels: vec!["side-a".into(), "base".into(), "side-b".into()],
            sparse_patterns_set: true,
        };
        let decoded = decode_workspace_row(
            "repo-1".to_string(),
            "agent-42".to_string(),
            "default".to_string(),
            Some(stored_ws.encode_to_vec()),
        )
        .unwrap();

        assert_eq!(decoded.repo_id, "repo-1");
        assert_eq!(decoded.user, "agent-42");
        assert_eq!(decoded.workspace_name, "default");
        assert_eq!(decoded.commit_id, commit);
        assert_eq!(decoded.operation_id, op);
        assert_eq!(decoded.tree_id, t1);
        assert_eq!(decoded.tree_ids, vec![t1.clone(), t2, t3]);
        assert_eq!(
            decoded.conflict_labels,
            vec![
                "side-a".to_string(),
                "base".to_string(),
                "side-b".to_string()
            ]
        );
        assert_eq!(decoded.sparse_patterns, vec!["src".to_string()]);
        assert!(decoded.sparse_patterns_set);

        // Normalization fills default ROOT_OPERATION_ID, mirrors legacy tree_id -> tree_ids,
        // and defaults omitted sparse_patterns to [""].
        let legacy_shape = WorkspaceState {
            repo_id: "repo-1".to_string(),
            user: "alice".to_string(),
            workspace_name: "default".to_string(),
            commit_id: commit,
            operation_id: Vec::new(),
            tree_id: t1.clone(),
            sparse_patterns: Vec::new(),
            tree_ids: Vec::new(),
            conflict_labels: Vec::new(),
            sparse_patterns_set: false,
        };
        let normalized = decode_workspace_row(
            "repo-1".to_string(),
            "alice".to_string(),
            "default".to_string(),
            Some(legacy_shape.encode_to_vec()),
        )
        .unwrap();
        assert_eq!(
            normalized.operation_id,
            cc_common::ROOT_OPERATION_ID_BYTES.to_vec()
        );
        assert_eq!(normalized.tree_id, t1);
        assert_eq!(normalized.tree_ids, vec![t1]);
        assert_eq!(normalized.sparse_patterns, vec![String::new()]);
        assert!(normalized.sparse_patterns_set);
    }

    #[test]
    #[allow(deprecated)]
    fn decode_workspace_row_rejects_missing_empty_corrupt_or_invalid_tree_proto_data() {
        for bad_proto in [None, Some(Vec::new()), Some(vec![0xFF, 0xFF, 0xFF, 0xFF])] {
            let err = decode_workspace_row(
                "repo-1".to_string(),
                "alice".to_string(),
                "default".to_string(),
                bad_proto,
            )
            .unwrap_err();
            assert!(
                matches!(err, StoreError::Decode(_)),
                "expected StoreError::Decode, got {err:?}"
            );
        }

        // Valid protobuf encoding with empty tree_ids / tree_id violates the odd >= 1 contract.
        let empty_trees = WorkspaceState {
            repo_id: "repo-1".to_string(),
            user: "alice".to_string(),
            workspace_name: "default".to_string(),
            commit_id: cc_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: cc_common::ROOT_OPERATION_ID_BYTES.to_vec(),
            tree_id: Vec::new(),
            sparse_patterns: vec![String::new()],
            tree_ids: Vec::new(),
            conflict_labels: Vec::new(),
            sparse_patterns_set: true,
        };
        let err_empty = decode_workspace_row(
            "repo-1".to_string(),
            "alice".to_string(),
            "default".to_string(),
            Some(empty_trees.encode_to_vec()),
        )
        .unwrap_err();
        assert!(
            matches!(err_empty, StoreError::Decode(_)),
            "expected StoreError::Decode for empty tree_ids, got {err_empty:?}"
        );

        // Even-length tree_ids also violates the odd >= 1 Merge<TreeId> contract.
        let t1 = vec![0x11; cc_common::EMPTY_TREE_ID_BYTES.len()];
        let t2 = vec![0x22; cc_common::EMPTY_TREE_ID_BYTES.len()];
        let even_trees = WorkspaceState {
            tree_id: t1.clone(),
            tree_ids: vec![t1, t2],
            ..empty_trees
        };
        let err_even = decode_workspace_row(
            "repo-1".to_string(),
            "alice".to_string(),
            "default".to_string(),
            Some(even_trees.encode_to_vec()),
        )
        .unwrap_err();
        assert!(
            matches!(err_even, StoreError::Decode(_)),
            "expected StoreError::Decode for even tree_ids, got {err_even:?}"
        );
    }
}
