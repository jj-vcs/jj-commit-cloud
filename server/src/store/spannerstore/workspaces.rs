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

//! Repository-scoped workspace state CRUD, CAS updates, and pagination on Spanner.
//!
//! # Concurrency and Merge Invariants
//! Compare-and-swap workspace updates run in `Serializable` read-write transactions
//! using insert-only mutations for new rows and transactional DML deletes so
//! concurrent creates and updates surface as `StoreError::CasConflict`.

use google_cloud_gax::error::rpc::Code as RpcCode;
use google_cloud_spanner::mutation::Mutation;
use google_cloud_spanner::statement::Statement;
use jj_server_common::workspace::WorkspaceState;

use super::codec::{
    build_statement_with_deadline, decode_workspace_row, drain_first_row, is_already_exists,
    map_spanner_err, validate_workspace_tree_ids,
};
use super::{SpannerMetadataStore, TxAction};
use crate::store::{StoreError, StoreResult, verify_optional_repo_project};

impl SpannerMetadataStore {
    #[allow(deprecated)]
    pub(super) async fn put_workspace_cas_inner(
        &self,
        expected_project_id: Option<&str>,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> StoreResult<()> {
        let tree_ids = if workspace.tree_ids.is_empty() && !workspace.tree_id.is_empty() {
            vec![workspace.tree_id.clone()]
        } else {
            workspace.tree_ids.clone()
        };
        let build_workspace_mutation = |is_insert: bool| {
            let builder = if is_insert {
                Mutation::new_insert_builder("Workspaces")
            } else {
                Mutation::new_insert_or_update_builder("Workspaces")
            };
            builder
                .set("RepoId")
                .to(&workspace.repo_id)
                .set("WorkspaceName")
                .to(&workspace.workspace_name)
                .set("User")
                .to(&workspace.user)
                .set("CommitId")
                .to(&workspace.commit_id)
                .set("OperationId")
                .to(&workspace.operation_id)
                .set("TreeId")
                .to(&workspace.tree_id)
                .set("TreeIds")
                .to(&tree_ids)
                .set("ConflictLabels")
                .to(&workspace.conflict_labels)
                .set("SparsePatterns")
                .to(&workspace.sparse_patterns)
                .build()
        };

        let insert_mutation = build_workspace_mutation(true);
        let upsert_mutation = build_workspace_mutation(false);
        let ws = workspace.clone();
        let expected_proj = expected_project_id.map(ToOwned::to_owned);
        let exp_owned = expected_operation_id.map(|b| b.to_vec());
        let is_cas = exp_owned.is_some();
        let required_op_id = (require_operation_exists
            && !ws.operation_id.is_empty()
            && ws.operation_id.as_slice() != jj_server_common::ROOT_OPERATION_ID_BYTES)
            .then(|| ws.operation_id.clone());

        self.run_rw_tx(async move |tx| {
            let repo_stmt = Statement::builder(
                "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
            )
            .add_param("repo_id", &ws.repo_id)
            .build();
            let repo_rs = tx.execute_query(repo_stmt).await?;
            let actual_project_id: Option<String> =
                if let Some(row) = drain_first_row(repo_rs).await? {
                    let op_heads: Vec<Vec<u8>> = row.get("OpHeads")?;
                    if op_heads.is_empty() {
                        None
                    } else {
                        Some(row.get("ProjectId")?)
                    }
                } else {
                    None
                };
            if let Err(err) = verify_optional_repo_project(
                &ws.repo_id,
                actual_project_id.as_deref(),
                expected_proj.as_deref(),
                "updating workspace",
            ) {
                return Ok(TxAction::Rollback(Err(err)));
            }

            if let Some(op_id) = &required_op_id {
                let op_stmt = Statement::builder(
                    "SELECT 1 FROM Operations
                     WHERE RepoId = @repo_id AND OperationId = @op_id",
                )
                .add_param("repo_id", &ws.repo_id)
                .add_param("op_id", op_id)
                .build();
                let op_rs = tx.execute_query(op_stmt).await?;
                if drain_first_row(op_rs).await?.is_none() {
                    return Ok(TxAction::Rollback(Err(StoreError::MissingDependency {
                        parent_kind: "workspace",
                        missing_kind: "operation",
                        id_hex: hex::encode(op_id),
                    })));
                }
            }

            let Some(exp_slice) = exp_owned.as_deref() else {
                tx.buffer([upsert_mutation.clone()])?;
                return Ok(TxAction::Commit(()));
            };

            let stmt = Statement::builder(
                "SELECT User, CommitId, OperationId, TreeId, TreeIds, ConflictLabels, SparsePatterns
                 FROM Workspaces
                 WHERE RepoId = @repo_id AND WorkspaceName = @ws_name",
            )
            .add_param("repo_id", &ws.repo_id)
            .add_param("ws_name", &ws.workspace_name)
            .build();
            let rs = tx.execute_query(stmt).await?;
            let existing = match drain_first_row(rs).await? {
                Some(row) => {
                    let existing_user: String = row.get("User")?;
                    let commit_id: Vec<u8> = row.get("CommitId")?;
                    let operation_id: Vec<u8> = row.get("OperationId")?;
                    let tree_id: Vec<u8> = row.get("TreeId")?;
                    let mut row_tree_ids: Vec<Vec<u8>> = row.get("TreeIds")?;
                    if row_tree_ids.is_empty() && !tree_id.is_empty() {
                        row_tree_ids.push(tree_id.clone());
                    }
                    if let Err(err) =
                        validate_workspace_tree_ids(&ws.repo_id, &ws.workspace_name, &row_tree_ids)
                    {
                        return Ok(TxAction::Rollback(Err(err)));
                    }
                    let conflict_labels: Vec<String> = row.get("ConflictLabels")?;
                    let sparse_patterns: Vec<String> = row.get("SparsePatterns")?;
                    Some(WorkspaceState {
                        repo_id: ws.repo_id.clone(),
                        user: existing_user,
                        workspace_name: ws.workspace_name.clone(),
                        commit_id,
                        operation_id,
                        tree_id,
                        sparse_patterns,
                        tree_ids: row_tree_ids,
                        conflict_labels,
                        sparse_patterns_set: true,
                    })
                }
                None => None,
            };
            match crate::store::check_workspace_cas_precondition(
                existing.as_ref(),
                &ws,
                Some(exp_slice),
            ) {
                Ok(true) => return Ok(TxAction::Rollback(Ok(()))),
                Ok(false) => {}
                Err(err) => return Ok(TxAction::Rollback(Err(err))),
            }
            let mutation = if existing.is_none() {
                insert_mutation.clone()
            } else {
                upsert_mutation.clone()
            };
            tx.buffer([mutation])?;
            Ok(TxAction::Commit(()))
        })
        .await
        .map_err(|err| {
            if is_cas
                && (is_already_exists(&err)
                    || err.status().is_some_and(|s| s.code == RpcCode::Aborted))
            {
                tracing::debug!(
                    error = %err,
                    repo_id = %workspace.repo_id,
                    workspace_name = %workspace.workspace_name,
                    "Spanner workspace CAS conflict"
                );
                StoreError::CasConflict(format!(
                    "workspace '{}' updated concurrently in repo '{}'",
                    workspace.workspace_name, workspace.repo_id
                ))
            } else {
                map_spanner_err(err)
            }
        })?
    }

    pub(super) async fn get_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT w.User, w.CommitId, w.OperationId, w.TreeId, w.TreeIds, w.ConflictLabels, w.SparsePatterns
                 FROM Workspaces AS w
                 JOIN Repositories AS r ON r.RepoId = w.RepoId
                 WHERE w.RepoId = @repo_id
                   AND w.WorkspaceName = @ws
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("ws", workspace_name);

            let mut rs = self.single_use_query(stmt).await?;
            let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? else {
                return Ok(None);
            };
            let user: String = row.get("User").map_err(map_spanner_err)?;
            let commit_id: Vec<u8> = row.get("CommitId").map_err(map_spanner_err)?;
            let operation_id: Vec<u8> = row.get("OperationId").map_err(map_spanner_err)?;
            let tree_id: Vec<u8> = row.get("TreeId").map_err(map_spanner_err)?;
            let mut tree_ids: Vec<Vec<u8>> = row.get("TreeIds").map_err(map_spanner_err)?;
            if tree_ids.is_empty() && !tree_id.is_empty() {
                tree_ids.push(tree_id.clone());
            }
            validate_workspace_tree_ids(repo_id, workspace_name, &tree_ids)?;
            let conflict_labels: Vec<String> =
                row.get("ConflictLabels").map_err(map_spanner_err)?;
            let sparse_patterns: Vec<String> =
                row.get("SparsePatterns").map_err(map_spanner_err)?;

            #[allow(deprecated)]
            let ws = WorkspaceState {
                repo_id: repo_id.to_string(),
                user,
                workspace_name: workspace_name.to_string(),
                commit_id,
                operation_id,
                tree_id,
                sparse_patterns,
                tree_ids,
                conflict_labels,
                sparse_patterns_set: true,
            };
            Ok(Some(ws))
        })
        .await
    }

    pub(super) async fn get_repo_project_and_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT r.ProjectId,
                        w.User, w.CommitId, w.OperationId, w.TreeId,
                        w.TreeIds, w.ConflictLabels, w.SparsePatterns
                 FROM Repositories AS r
                 LEFT JOIN Workspaces AS w
                   ON w.RepoId = r.RepoId
                  AND w.WorkspaceName = @ws
                 WHERE r.RepoId = @repo_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("ws", workspace_name);

            let mut rs = self.single_use_query(stmt).await?;
            let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? else {
                return Ok(None);
            };
            let project_id: String = row.get("ProjectId").map_err(map_spanner_err)?;
            let user: Option<String> = row.get("User").map_err(map_spanner_err)?;
            let ws = match user {
                Some(user) => {
                    let commit_id: Vec<u8> = row.get("CommitId").map_err(map_spanner_err)?;
                    let operation_id: Vec<u8> = row.get("OperationId").map_err(map_spanner_err)?;
                    let tree_id: Vec<u8> = row.get("TreeId").map_err(map_spanner_err)?;
                    let mut tree_ids: Vec<Vec<u8>> = row.get("TreeIds").map_err(map_spanner_err)?;
                    if tree_ids.is_empty() && !tree_id.is_empty() {
                        tree_ids.push(tree_id.clone());
                    }
                    validate_workspace_tree_ids(repo_id, workspace_name, &tree_ids)?;
                    let conflict_labels: Vec<String> =
                        row.get("ConflictLabels").map_err(map_spanner_err)?;
                    let sparse_patterns: Vec<String> =
                        row.get("SparsePatterns").map_err(map_spanner_err)?;

                    #[allow(deprecated)]
                    Some(WorkspaceState {
                        repo_id: repo_id.to_string(),
                        user,
                        workspace_name: workspace_name.to_string(),
                        commit_id,
                        operation_id,
                        tree_id,
                        sparse_patterns,
                        tree_ids,
                        conflict_labels,
                        sparse_patterns_set: true,
                    })
                }
                None => None,
            };
            Ok(Some((project_id, ws)))
        })
        .await
    }

    pub(super) async fn list_workspaces_impl(
        &self,
        repo_id: &str,
    ) -> StoreResult<Vec<WorkspaceState>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT w.User, w.WorkspaceName, w.CommitId, w.OperationId, w.TreeId, w.TreeIds, w.ConflictLabels, w.SparsePatterns
                 FROM Workspaces AS w
                 JOIN Repositories AS r ON r.RepoId = w.RepoId
                 WHERE w.RepoId = @repo_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0
                 ORDER BY w.WorkspaceName ASC",
            )
            .add_param("repo_id", repo_id);

            let mut rs = self.single_use_query(stmt).await?;
            let mut out = Vec::new();
            while let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? {
                out.push(decode_workspace_row(repo_id, &row)?);
            }
            Ok(out)
        })
        .await
    }

    pub(super) async fn list_workspaces_page_impl(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
            let stmt = match after_workspace_name {
                Some(after_ws) => Statement::builder(
                    "SELECT w.User, w.WorkspaceName, w.CommitId, w.OperationId, w.TreeId, w.TreeIds, w.ConflictLabels, w.SparsePatterns
                     FROM Workspaces AS w
                     JOIN Repositories AS r ON r.RepoId = w.RepoId
                     WHERE w.RepoId = @repo_id
                       AND w.WorkspaceName > @after_ws
                       AND ARRAY_LENGTH(r.OpHeads) > 0
                     ORDER BY w.WorkspaceName ASC
                     LIMIT @limit",
                )
                .add_param("repo_id", repo_id)
                .add_param("after_ws", after_ws)
                .add_param("limit", fetch_limit),
                None => Statement::builder(
                    "SELECT w.User, w.WorkspaceName, w.CommitId, w.OperationId, w.TreeId, w.TreeIds, w.ConflictLabels, w.SparsePatterns
                     FROM Workspaces AS w
                     JOIN Repositories AS r ON r.RepoId = w.RepoId
                     WHERE w.RepoId = @repo_id
                       AND ARRAY_LENGTH(r.OpHeads) > 0
                     ORDER BY w.WorkspaceName ASC
                     LIMIT @limit",
                )
                .add_param("repo_id", repo_id)
                .add_param("limit", fetch_limit),
            };

            let mut rs = self.single_use_query(stmt).await?;
            let mut out = Vec::new();
            let mut response_bytes = 0usize;
            let mut has_more = false;
            while let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? {
                let ws = decode_workspace_row(repo_id, &row)?;
                let entry_bytes = crate::store::workspace_list_entry_bytes(&ws);
                if out.len() >= limit
                    || max_bytes.is_some_and(|cap| {
                        !out.is_empty() && response_bytes.saturating_add(entry_bytes) > cap
                    })
                {
                    has_more = true;
                    break;
                }
                response_bytes = response_bytes.saturating_add(entry_bytes);
                out.push(ws);
            }
            Ok((out, has_more))
        })
        .await
    }

    pub(super) async fn list_workspaces_page_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let ro_tx = self
                .ro_transaction()?
                .build()
                .await
                .map_err(map_spanner_err)?;

            let repo_stmt = build_statement_with_deadline(
                Statement::builder(
                    "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
                )
                .add_param("repo_id", repo_id),
            )?;
            let mut repo_rs = ro_tx
                .execute_query(repo_stmt)
                .await
                .map_err(map_spanner_err)?;
            let actual_project_id: Option<String> =
                if let Some(row) = repo_rs.next().await.transpose().map_err(map_spanner_err)? {
                    let op_heads: Vec<Vec<u8>> = row.get("OpHeads").map_err(map_spanner_err)?;
                    if op_heads.is_empty() {
                        None
                    } else {
                        Some(row.get("ProjectId").map_err(map_spanner_err)?)
                    }
                } else {
                    None
                };
            verify_optional_repo_project(
                repo_id,
                actual_project_id.as_deref(),
                Some(expected_project_id),
                "listing workspaces",
            )?;
            if limit == 0 {
                return Ok((Vec::new(), false));
            }

            let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
            let stmt = build_statement_with_deadline(match after_workspace_name {
                Some(after_ws) => Statement::builder(
                    "SELECT User, WorkspaceName, CommitId, OperationId, TreeId, TreeIds, ConflictLabels, SparsePatterns
                     FROM Workspaces
                     WHERE RepoId = @repo_id
                       AND WorkspaceName > @after_ws
                     ORDER BY WorkspaceName ASC
                     LIMIT @limit",
                )
                .add_param("repo_id", repo_id)
                .add_param("after_ws", after_ws)
                .add_param("limit", fetch_limit),
                None => Statement::builder(
                    "SELECT User, WorkspaceName, CommitId, OperationId, TreeId, TreeIds, ConflictLabels, SparsePatterns
                     FROM Workspaces
                     WHERE RepoId = @repo_id
                     ORDER BY WorkspaceName ASC
                     LIMIT @limit",
                )
                .add_param("repo_id", repo_id)
                .add_param("limit", fetch_limit),
            })?;

            let mut rs = ro_tx.execute_query(stmt).await.map_err(map_spanner_err)?;
            let mut out = Vec::new();
            let mut response_bytes = 0usize;
            let mut has_more = false;
            while let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? {
                let ws = decode_workspace_row(repo_id, &row)?;
                let entry_bytes = crate::store::workspace_list_entry_bytes(&ws);
                if out.len() >= limit
                    || max_bytes.is_some_and(|cap| {
                        !out.is_empty() && response_bytes.saturating_add(entry_bytes) > cap
                    })
                {
                    has_more = true;
                    break;
                }
                response_bytes = response_bytes.saturating_add(entry_bytes);
                out.push(ws);
            }
            Ok((out, has_more))
        })
        .await
    }

    pub(super) async fn delete_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        self.delete_workspace_inner(repo_id, None, workspace_name)
            .await
    }

    pub(super) async fn delete_workspace_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        self.delete_workspace_inner(repo_id, Some(expected_project_id), workspace_name)
            .await
    }

    async fn delete_workspace_inner(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        let repo_id = repo_id.to_string();
        let expected_project_id = expected_project_id.map(ToOwned::to_owned);
        let workspace_name = workspace_name.to_string();

        self.run_rw_tx(async move |tx| {
            let repo_stmt = Statement::builder(
                "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
            )
            .add_param("repo_id", &repo_id)
            .build();
            let repo_rs = tx.execute_query(repo_stmt).await?;
            let actual_project_id: Option<String> =
                if let Some(repo_row) = drain_first_row(repo_rs).await? {
                    let op_heads: Vec<Vec<u8>> = repo_row.get("OpHeads")?;
                    if op_heads.is_empty() {
                        None
                    } else {
                        Some(repo_row.get("ProjectId")?)
                    }
                } else {
                    None
                };

            if let Some(expected_proj) = expected_project_id.as_deref() {
                if let Err(err) = verify_optional_repo_project(
                    &repo_id,
                    actual_project_id.as_deref(),
                    Some(expected_proj),
                    "deleting workspaces",
                ) {
                    return Ok(TxAction::Rollback(Err(err)));
                }
            } else if actual_project_id.is_none() {
                return Ok(TxAction::Rollback(Ok(false)));
            }

            let stmt = Statement::builder(
                "DELETE FROM Workspaces
                 WHERE RepoId = @repo_id AND WorkspaceName = @ws",
            )
            .add_param("repo_id", &repo_id)
            .add_param("ws", &workspace_name)
            .build();
            let rows_deleted = tx.execute_update(stmt).await?;
            if rows_deleted > 0 {
                Ok(TxAction::Commit(true))
            } else {
                Ok(TxAction::Rollback(Ok(false)))
            }
        })
        .await
        .map_err(map_spanner_err)?
    }
}
