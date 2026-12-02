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

//! Workspace state storage, keyset pagination, and CAS updates for `SqliteMetadataStore`.
//!
//! # Authority and Crash-Safety Ordering
//! `put_workspace_cas` evaluates optional expected operation preconditions inside a
//! `TransactionBehavior::Immediate` transaction before inserting or replacing workspace
//! metadata, while `CompositeStore` validates repository registration and dependencies.
//!
//! # Concurrency and Merge Invariants
//! Workspace compare-and-swap updates serialize under the SQLite writer lock without
//! read-modify-write races, and paginated listings return deterministic keyset order.

use jj_server_common::workspace::WorkspaceState;
use rusqlite::{OptionalExtension, TransactionBehavior, params};

use super::SqliteMetadataStore;
use super::ops::{decode_hex_id_list_json, encode_hex_id_list_json};
use crate::store::{StoreError, StoreResult, verify_optional_repo_project};

type SqliteWorkspaceTuple = (
    String,
    String,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    String,
    String,
    String,
);

#[allow(deprecated)]
#[allow(clippy::too_many_arguments)]
fn build_sqlite_workspace_state(
    repo_id: String,
    user: String,
    workspace_name: String,
    commit_id: Vec<u8>,
    operation_id: Vec<u8>,
    tree_id: Vec<u8>,
    tree_ids_json: &str,
    conflict_labels_json: &str,
    sparse_json: &str,
) -> StoreResult<WorkspaceState> {
    let mut tree_ids = decode_hex_id_list_json(tree_ids_json, "tree_ids_json")?;
    if tree_ids.is_empty() && !tree_id.is_empty() {
        tree_ids.push(tree_id.clone());
    }
    if tree_ids.is_empty() || tree_ids.len().is_multiple_of(2) {
        return Err(StoreError::Corruption(format!(
            "workspace '{workspace_name}' in repo '{repo_id}' has invalid tree_ids length {} (expected odd >= 1)",
            tree_ids.len()
        )));
    }
    let conflict_labels: Vec<String> = serde_json::from_str(conflict_labels_json)
        .map_err(|e| StoreError::Corruption(format!("invalid conflict_labels_json: {e}")))?;
    let sparse_patterns: Vec<String> = serde_json::from_str(sparse_json)
        .map_err(|e| StoreError::Corruption(format!("invalid sparse_patterns_json: {e}")))?;
    Ok(WorkspaceState {
        repo_id,
        user,
        workspace_name,
        commit_id,
        operation_id,
        tree_id,
        sparse_patterns,
        tree_ids,
        conflict_labels,
        sparse_patterns_set: true,
    })
}

fn decode_sqlite_workspace_row(
    repo_id: &str,
    row: rusqlite::Result<SqliteWorkspaceTuple>,
) -> StoreResult<WorkspaceState> {
    let (
        user,
        workspace_name,
        commit_id,
        operation_id,
        tree_id,
        tree_ids_json,
        conflict_labels_json,
        sparse_json,
    ) = row.map_err(|e| StoreError::Backend(format!("SQLite read workspace row failed: {e}")))?;
    build_sqlite_workspace_state(
        repo_id.to_string(),
        user,
        workspace_name,
        commit_id,
        operation_id,
        tree_id,
        &tree_ids_json,
        &conflict_labels_json,
        &sparse_json,
    )
}

fn decode_sqlite_workspace_rows<I>(repo_id: &str, rows: I) -> StoreResult<Vec<WorkspaceState>>
where
    I: IntoIterator<Item = rusqlite::Result<SqliteWorkspaceTuple>>,
{
    let mut out = Vec::new();
    for row in rows {
        out.push(decode_sqlite_workspace_row(repo_id, row)?);
    }
    Ok(out)
}

fn decode_sqlite_workspace_rows_page<I>(
    repo_id: &str,
    rows: I,
    limit: usize,
    max_bytes: Option<usize>,
) -> StoreResult<(Vec<WorkspaceState>, bool)>
where
    I: IntoIterator<Item = rusqlite::Result<SqliteWorkspaceTuple>>,
{
    let mut out = Vec::new();
    let mut response_bytes = 0usize;
    let mut has_more = false;
    for row in rows {
        let ws = decode_sqlite_workspace_row(repo_id, row)?;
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
}

impl SqliteMetadataStore {
    #[allow(deprecated)]
    async fn put_workspace_cas_inner(
        &self,
        expected_project_id: Option<&str>,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> StoreResult<()> {
        let expected_project_id = expected_project_id.map(ToOwned::to_owned);
        let ws = workspace.clone();
        let expected_op = expected_operation_id.map(|b| b.to_vec());
        let required_op_id = (require_operation_exists
            && !ws.operation_id.is_empty()
            && ws.operation_id.as_slice() != jj_server_common::ROOT_OPERATION_ID_BYTES)
            .then(|| ws.operation_id.clone());
        self.with_write_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite begin put_workspace_cas failed: {e}"))
                })?;
            let actual_project: Option<String> = tx
                .query_row(
                    "SELECT project_id FROM repositories WHERE repo_id = ?1",
                    params![ws.repo_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite put_workspace_cas repo lookup failed: {e}"))
                })?;
            verify_optional_repo_project(
                &ws.repo_id,
                actual_project.as_deref(),
                expected_project_id.as_deref(),
                "updating workspace",
            )?;
            if let Some(op_id) = &required_op_id {
                let op_exists: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM operations WHERE repo_id = ?1 AND op_id = ?2",
                        params![ws.repo_id, op_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| {
                        StoreError::Backend(format!(
                            "SQLite check workspace operation failed: {e}"
                        ))
                    })?;
                if op_exists.is_none() {
                    return Err(StoreError::MissingDependency {
                        parent_kind: "workspace",
                        missing_kind: "operation",
                        id_hex: hex::encode(op_id),
                    });
                }
            }
            if expected_op.is_some() {
                let row = tx
                    .query_row(
                        "SELECT user, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json
                         FROM workspaces
                         WHERE repo_id = ?1 AND workspace_name = ?2",
                        params![ws.repo_id, ws.workspace_name],
                        |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, Vec<u8>>(1)?,
                                r.get::<_, Vec<u8>>(2)?,
                                r.get::<_, Vec<u8>>(3)?,
                                r.get::<_, String>(4)?,
                                r.get::<_, String>(5)?,
                                r.get::<_, String>(6)?,
                            ))
                        },
                    )
                    .optional()
                    .map_err(|e| {
                        StoreError::Backend(format!("SQLite query workspace CAS failed: {e}"))
                    })?;
                let existing = match row {
                    Some((
                        existing_user,
                        commit_id,
                        operation_id,
                        tree_id,
                        tree_ids_json,
                        conflict_labels_json,
                        sparse_json,
                    )) => Some(build_sqlite_workspace_state(
                        ws.repo_id.clone(),
                        existing_user,
                        ws.workspace_name.clone(),
                        commit_id,
                        operation_id,
                        tree_id,
                        &tree_ids_json,
                        &conflict_labels_json,
                        &sparse_json,
                    )?),
                    None => None,
                };
                if crate::store::check_workspace_cas_precondition(
                    existing.as_ref(),
                    &ws,
                    expected_op.as_deref(),
                )? {
                    return Ok(());
                }
            }
            let tree_ids_json = encode_hex_id_list_json(&ws.tree_ids, "tree_ids_json")?;
            let conflict_labels_json = serde_json::to_string(&ws.conflict_labels).map_err(|e| {
                StoreError::Corruption(format!("failed to serialize conflict_labels: {e}"))
            })?;
            let sparse_json = serde_json::to_string(&ws.sparse_patterns).map_err(|e| {
                StoreError::Corruption(format!("failed to serialize sparse_patterns: {e}"))
            })?;
            tx.execute(
                "INSERT OR REPLACE INTO workspaces
                 (repo_id, workspace_name, user, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    ws.repo_id,
                    ws.workspace_name,
                    ws.user,
                    ws.commit_id,
                    ws.operation_id,
                    ws.tree_id,
                    tree_ids_json,
                    conflict_labels_json,
                    sparse_json
                ],
            )
            .map_err(|e| StoreError::Backend(format!("SQLite put_workspace failed: {e}")))?;
            tx.commit()
                .map_err(|e| StoreError::Backend(format!("SQLite commit put_workspace failed: {e}")))
        })
        .await
    }

    pub(super) async fn get_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        let repo_id = repo_id.to_string();
        let workspace_name = workspace_name.to_string();
        self.with_read_conn(move |conn| {
            let row = conn
                .query_row(
                    "SELECT user, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json
                     FROM workspaces
                     WHERE repo_id = ?1 AND workspace_name = ?2",
                    params![repo_id, workspace_name],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, Vec<u8>>(1)?,
                            r.get::<_, Vec<u8>>(2)?,
                            r.get::<_, Vec<u8>>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, String>(5)?,
                            r.get::<_, String>(6)?,
                        ))
                    },
                )
                .optional()
                .map_err(|e| StoreError::Backend(format!("SQLite get_workspace failed: {e}")))?;

            row.map(
                |(
                    user,
                    commit_id,
                    operation_id,
                    tree_id,
                    tree_ids_json,
                    conflict_labels_json,
                    sparse_json,
                )| {
                    build_sqlite_workspace_state(
                        repo_id,
                        user,
                        workspace_name,
                        commit_id,
                        operation_id,
                        tree_id,
                        &tree_ids_json,
                        &conflict_labels_json,
                        &sparse_json,
                    )
                },
            )
            .transpose()
        })
        .await
    }

    pub(super) async fn get_repo_project_and_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
        let repo_id = repo_id.to_string();
        let workspace_name = workspace_name.to_string();
        self.with_read_conn(move |conn| {
            let row = conn
                .query_row(
                    "SELECT r.project_id,
                            w.user, w.commit_id, w.operation_id, w.tree_id,
                            w.tree_ids_json, w.conflict_labels_json, w.sparse_patterns_json
                     FROM repositories r
                     LEFT JOIN workspaces w
                       ON w.repo_id = r.repo_id AND w.workspace_name = ?2
                     WHERE r.repo_id = ?1",
                    params![repo_id, workspace_name],
                    |r| {
                        let project_id: String = r.get(0)?;
                        let user: Option<String> = r.get(1)?;
                        let ws_cols = match user {
                            Some(user) => Some((
                                user,
                                r.get::<_, Vec<u8>>(2)?,
                                r.get::<_, Vec<u8>>(3)?,
                                r.get::<_, Vec<u8>>(4)?,
                                r.get::<_, String>(5)?,
                                r.get::<_, String>(6)?,
                                r.get::<_, String>(7)?,
                            )),
                            None => None,
                        };
                        Ok((project_id, ws_cols))
                    },
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite get_repo_project_and_workspace failed: {e}"
                    ))
                })?;

            row.map(|(project_id, ws_cols)| {
                let ws = ws_cols
                    .map(
                        |(
                            user,
                            commit_id,
                            operation_id,
                            tree_id,
                            tree_ids_json,
                            conflict_labels_json,
                            sparse_json,
                        )| {
                            build_sqlite_workspace_state(
                                repo_id,
                                user,
                                workspace_name,
                                commit_id,
                                operation_id,
                                tree_id,
                                &tree_ids_json,
                                &conflict_labels_json,
                                &sparse_json,
                            )
                        },
                    )
                    .transpose()?;
                Ok((project_id, ws))
            })
            .transpose()
        })
        .await
    }

    pub(super) async fn put_workspace_cas_impl(
        &self,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        self.put_workspace_cas_inner(None, workspace, expected_operation_id, false)
            .await
    }

    pub(super) async fn put_workspace_cas_for_project_impl(
        &self,
        expected_project_id: &str,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> StoreResult<()> {
        self.put_workspace_cas_inner(
            Some(expected_project_id),
            workspace,
            expected_operation_id,
            require_operation_exists,
        )
        .await
    }

    #[allow(deprecated)]
    pub(super) async fn list_workspaces_impl(
        &self,
        repo_id: &str,
    ) -> StoreResult<Vec<WorkspaceState>> {
        let repo_id = repo_id.to_string();
        self.with_read_conn(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT user, workspace_name, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json
                     FROM workspaces
                     WHERE repo_id = ?1
                     ORDER BY workspace_name ASC",
                )
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite prepare list_workspaces failed: {e}"))
                })?;

            let rows = stmt
                .query_map(params![repo_id], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Vec<u8>>(2)?,
                        r.get::<_, Vec<u8>>(3)?,
                        r.get::<_, Vec<u8>>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, String>(7)?,
                    ))
                })
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite query list_workspaces failed: {e}"))
                })?;

            decode_sqlite_workspace_rows(&repo_id, rows)
        })
        .await
    }

    #[allow(deprecated)]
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
        let repo_id = repo_id.to_string();
        let after = after_workspace_name.map(ToOwned::to_owned);
        let limit_i64 = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        self.with_read_conn(move |conn| match after {
            Some(after_ws) => {
                let mut stmt = conn
                    .prepare(
                        "SELECT user, workspace_name, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json
                         FROM workspaces
                         WHERE repo_id = ?1
                           AND workspace_name > ?2
                         ORDER BY workspace_name ASC
                         LIMIT ?3",
                    )
                    .map_err(|e| {
                        StoreError::Backend(format!(
                            "SQLite prepare list_workspaces_page failed: {e}"
                        ))
                    })?;
                let rows = stmt
                    .query_map(params![repo_id, after_ws, limit_i64], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, Vec<u8>>(2)?,
                            r.get::<_, Vec<u8>>(3)?,
                            r.get::<_, Vec<u8>>(4)?,
                            r.get::<_, String>(5)?,
                            r.get::<_, String>(6)?,
                            r.get::<_, String>(7)?,
                        ))
                    })
                    .map_err(|e| {
                        StoreError::Backend(format!(
                            "SQLite query list_workspaces_page failed: {e}"
                        ))
                    })?;
                decode_sqlite_workspace_rows_page(&repo_id, rows, limit, max_bytes)
            }
            None => {
                let mut stmt = conn
                    .prepare(
                        "SELECT user, workspace_name, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json
                         FROM workspaces
                         WHERE repo_id = ?1
                         ORDER BY workspace_name ASC
                         LIMIT ?2",
                    )
                    .map_err(|e| {
                        StoreError::Backend(format!(
                            "SQLite prepare list_workspaces_page failed: {e}"
                        ))
                    })?;
                let rows = stmt
                    .query_map(params![repo_id, limit_i64], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, Vec<u8>>(2)?,
                            r.get::<_, Vec<u8>>(3)?,
                            r.get::<_, Vec<u8>>(4)?,
                            r.get::<_, String>(5)?,
                            r.get::<_, String>(6)?,
                            r.get::<_, String>(7)?,
                        ))
                    })
                    .map_err(|e| {
                        StoreError::Backend(format!(
                            "SQLite query list_workspaces_page failed: {e}"
                        ))
                    })?;
                decode_sqlite_workspace_rows_page(&repo_id, rows, limit, max_bytes)
            }
        })
        .await
    }

    #[allow(deprecated)]
    pub(super) async fn list_workspaces_page_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        let repo_id = repo_id.to_string();
        let expected_project_id = expected_project_id.to_string();
        let after = after_workspace_name.map(ToOwned::to_owned);
        let limit_i64 = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        self.with_read_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite begin list_workspaces_page_for_project tx failed: {e}"
                    ))
                })?;
            let actual_project: Option<String> = tx
                .query_row(
                    "SELECT project_id FROM repositories WHERE repo_id = ?1",
                    params![repo_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite list_workspaces_page_for_project repo lookup failed: {e}"
                    ))
                })?;
            verify_optional_repo_project(
                &repo_id,
                actual_project.as_deref(),
                Some(expected_project_id.as_str()),
                "listing workspaces",
            )?;
            if limit == 0 {
                return Ok((Vec::new(), false));
            }
            match after {
                Some(after_ws) => {
                    let mut stmt = tx
                        .prepare(
                            "SELECT user, workspace_name, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json
                             FROM workspaces
                             WHERE repo_id = ?1
                               AND workspace_name > ?2
                             ORDER BY workspace_name ASC
                             LIMIT ?3",
                        )
                        .map_err(|e| {
                            StoreError::Backend(format!(
                                "SQLite prepare list_workspaces_page_for_project failed: {e}"
                            ))
                        })?;
                    let rows = stmt
                        .query_map(params![repo_id, after_ws, limit_i64], |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, Vec<u8>>(2)?,
                                r.get::<_, Vec<u8>>(3)?,
                                r.get::<_, Vec<u8>>(4)?,
                                r.get::<_, String>(5)?,
                                r.get::<_, String>(6)?,
                                r.get::<_, String>(7)?,
                            ))
                        })
                        .map_err(|e| {
                            StoreError::Backend(format!(
                                "SQLite query list_workspaces_page_for_project failed: {e}"
                            ))
                        })?;
                    decode_sqlite_workspace_rows_page(&repo_id, rows, limit, max_bytes)
                }
                None => {
                    let mut stmt = tx
                        .prepare(
                            "SELECT user, workspace_name, commit_id, operation_id, tree_id, tree_ids_json, conflict_labels_json, sparse_patterns_json
                             FROM workspaces
                             WHERE repo_id = ?1
                             ORDER BY workspace_name ASC
                             LIMIT ?2",
                        )
                        .map_err(|e| {
                            StoreError::Backend(format!(
                                "SQLite prepare list_workspaces_page_for_project failed: {e}"
                            ))
                        })?;
                    let rows = stmt
                        .query_map(params![repo_id, limit_i64], |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, Vec<u8>>(2)?,
                                r.get::<_, Vec<u8>>(3)?,
                                r.get::<_, Vec<u8>>(4)?,
                                r.get::<_, String>(5)?,
                                r.get::<_, String>(6)?,
                                r.get::<_, String>(7)?,
                            ))
                        })
                        .map_err(|e| {
                            StoreError::Backend(format!(
                                "SQLite query list_workspaces_page_for_project failed: {e}"
                            ))
                        })?;
                    decode_sqlite_workspace_rows_page(&repo_id, rows, limit, max_bytes)
                }
            }
        })
        .await
    }

    pub(super) async fn delete_workspace_impl(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        let repo_id = repo_id.to_string();
        let workspace_name = workspace_name.to_string();
        self.with_write_conn(move |conn| {
            let removed = conn
                .execute(
                    "DELETE FROM workspaces WHERE repo_id = ?1 AND workspace_name = ?2",
                    params![repo_id, workspace_name],
                )
                .map_err(|e| StoreError::Backend(format!("SQLite delete_workspace failed: {e}")))?;
            Ok(removed > 0)
        })
        .await
    }

    pub(super) async fn delete_workspace_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
    ) -> StoreResult<bool> {
        let repo_id = repo_id.to_string();
        let expected_project_id = expected_project_id.to_string();
        let workspace_name = workspace_name.to_string();
        self.with_write_conn(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite begin delete_workspace_for_project tx failed: {e}"
                    ))
                })?;
            let actual_project: Option<String> = tx
                .query_row(
                    "SELECT project_id FROM repositories WHERE repo_id = ?1",
                    params![repo_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| {
                    StoreError::Backend(format!(
                        "SQLite delete_workspace_for_project repo lookup failed: {e}"
                    ))
                })?;
            verify_optional_repo_project(
                &repo_id,
                actual_project.as_deref(),
                Some(expected_project_id.as_str()),
                "deleting workspaces",
            )?;
            let removed = tx
                .execute(
                    "DELETE FROM workspaces WHERE repo_id = ?1 AND workspace_name = ?2",
                    params![repo_id, workspace_name],
                )
                .map_err(|e| {
                    StoreError::Backend(format!("SQLite delete_workspace_for_project failed: {e}"))
                })?;
            tx.commit().map_err(|e| {
                StoreError::Backend(format!(
                    "SQLite commit delete_workspace_for_project failed: {e}"
                ))
            })?;
            Ok(removed > 0)
        })
        .await
    }
}
