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

//! Repository-scoped view, operation, and operation-head storage on Cloud Spanner.
//!
//! # Concurrency and Merge Invariants
//! Immutable content-addressed `Views` and `Operations` payloads use first-writer-wins
//! insert-only semantics. Operation-head updates, atomic operation publication, and
//! compare-and-swap transitions execute in `Serializable` read-write transactions; once an
//! operation is marked `Published`, retries do not resurrect it into `Repositories.OpHeads`.

use std::collections::HashSet;

use google_cloud_spanner::mutation::Mutation;
use google_cloud_spanner::statement::Statement;
use jj_server_common::op_store::{Operation, View};
use prost::Message;

use super::codec::{drain_first_row, is_already_exists, map_spanner_err};
use super::{SpannerMetadataStore, TxAction, UNNEST_BATCH_SIZE};
use crate::store::{
    OpId, StoreError, StoreResult, apply_op_heads_mutation, collect_non_root_op_parents,
    op_heads_sets_equal, verify_optional_repo_project,
};

const MAX_INSERT_RACE_RETRIES: usize = 3;

impl SpannerMetadataStore {
    pub(super) async fn put_operation_inner(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
        op_id: &[u8],
        op: &Operation,
        require_dependencies_exist: bool,
    ) -> StoreResult<()> {
        let proto_bytes = op.encode_to_vec();
        let required_view_id = (require_dependencies_exist
            && op.view_id.as_slice() != jj_server_common::ROOT_VIEW_ID_BYTES)
            .then(|| op.view_id.clone());
        let required_parents = if require_dependencies_exist {
            collect_non_root_op_parents(op)
        } else {
            Vec::new()
        };

        for attempt in 0..MAX_INSERT_RACE_RETRIES {
            let repo_id = repo_id.to_string();
            let expected_project_id = expected_project_id.map(ToOwned::to_owned);
            let op_id = op_id.to_vec();
            let proto_bytes = proto_bytes.clone();
            let required_view_id = required_view_id.clone();
            let required_parents = required_parents.clone();

            let res = self
                .run_rw_tx(async move |tx| {
                    let repo_stmt = Statement::builder(
                        "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
                    )
                    .add_param("repo_id", &repo_id)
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
                        &repo_id,
                        actual_project_id.as_deref(),
                        expected_project_id.as_deref(),
                        "writing operations",
                    ) {
                        return Ok(TxAction::Rollback(Err(err)));
                    }

                    // Preserve existing `Published` state and first-writer bytes on idempotent
                    // re-writes.
                    let op_stmt = Statement::builder(
                        "SELECT 1 FROM Operations
                         WHERE RepoId = @repo_id AND OperationId = @op_id",
                    )
                    .add_param("repo_id", &repo_id)
                    .add_param("op_id", &op_id)
                    .build();
                    let op_rs = tx.execute_query(op_stmt).await?;
                    if drain_first_row(op_rs).await?.is_some() {
                        return Ok(TxAction::Rollback(Ok(())));
                    }

                    if let Some(req_view_id) = &required_view_id {
                        let view_stmt = Statement::builder(
                            "SELECT 1 FROM Views
                             WHERE RepoId = @repo_id AND ViewId = @view_id",
                        )
                        .add_param("repo_id", &repo_id)
                        .add_param("view_id", req_view_id)
                        .build();
                        let view_rs = tx.execute_query(view_stmt).await?;
                        if drain_first_row(view_rs).await?.is_none() {
                            return Ok(TxAction::Rollback(Err(StoreError::MissingDependency {
                                parent_kind: "operation",
                                missing_kind: "view",
                                id_hex: hex::encode(req_view_id),
                            })));
                        }
                    }

                    if !required_parents.is_empty() {
                        let mut existing_parents: HashSet<Vec<u8>> =
                            HashSet::with_capacity(required_parents.len());
                        for chunk in required_parents.chunks(UNNEST_BATCH_SIZE) {
                            let ids_vec = chunk.to_vec();
                            let parent_stmt = Statement::builder(
                                "SELECT OperationId FROM Operations
                                 WHERE RepoId = @repo_id AND OperationId IN UNNEST(@ids)",
                            )
                            .add_param("repo_id", &repo_id)
                            .add_param("ids", ids_vec)
                            .build();
                            let mut parent_rs = tx.execute_query(parent_stmt).await?;
                            while let Some(parent_row) = parent_rs.next().await.transpose()? {
                                let pid: Vec<u8> = parent_row.get("OperationId")?;
                                existing_parents.insert(pid);
                            }
                        }
                        for parent_id in &required_parents {
                            if !existing_parents.contains(parent_id) {
                                return Ok(TxAction::Rollback(Err(
                                    StoreError::MissingDependency {
                                        parent_kind: "operation",
                                        missing_kind: "parent operation",
                                        id_hex: hex::encode(parent_id),
                                    },
                                )));
                            }
                        }
                    }

                    let mutation = Mutation::new_insert_builder("Operations")
                        .set("RepoId")
                        .to(&repo_id)
                        .set("OperationId")
                        .to(&op_id)
                        .set("ProtoBytes")
                        .to(&proto_bytes)
                        .set("Published")
                        .to(false)
                        .build();
                    tx.buffer([mutation])?;
                    Ok(TxAction::Commit(()))
                })
                .await;

            match res {
                Ok(outcome) => return outcome,
                // Concurrent `put_operation`/`publish_operation` writes can race with the
                // existence check; retrying re-verifies repo binding and observes the row.
                Err(err) if is_already_exists(&err) && attempt + 1 < MAX_INSERT_RACE_RETRIES => {
                    continue;
                }
                Err(err) => return Err(map_spanner_err(err)),
            }
        }
        unreachable!("loop returns on final attempt")
    }

    pub(super) async fn put_view_inner(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
        view_id: &[u8],
        view: &View,
    ) -> StoreResult<()> {
        let proto_bytes = view.encode_to_vec();

        for attempt in 0..MAX_INSERT_RACE_RETRIES {
            let repo_id = repo_id.to_string();
            let expected_project_id = expected_project_id.map(ToOwned::to_owned);
            let view_id = view_id.to_vec();
            let proto_bytes = proto_bytes.clone();

            let res = self
                .run_rw_tx(async move |tx| {
                    let repo_stmt = Statement::builder(
                        "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
                    )
                    .add_param("repo_id", &repo_id)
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
                        &repo_id,
                        actual_project_id.as_deref(),
                        expected_project_id.as_deref(),
                        "writing views",
                    ) {
                        return Ok(TxAction::Rollback(Err(err)));
                    }

                    // Preserve first-writer bytes on idempotent re-writes.
                    let view_stmt = Statement::builder(
                        "SELECT 1 FROM Views
                         WHERE RepoId = @repo_id AND ViewId = @view_id",
                    )
                    .add_param("repo_id", &repo_id)
                    .add_param("view_id", &view_id)
                    .build();
                    let view_rs = tx.execute_query(view_stmt).await?;
                    if drain_first_row(view_rs).await?.is_some() {
                        return Ok(TxAction::Rollback(Ok(())));
                    }

                    let mutation = Mutation::new_insert_builder("Views")
                        .set("RepoId")
                        .to(&repo_id)
                        .set("ViewId")
                        .to(&view_id)
                        .set("ProtoBytes")
                        .to(&proto_bytes)
                        .build();
                    tx.buffer([mutation])?;
                    Ok(TxAction::Commit(()))
                })
                .await;

            match res {
                Ok(outcome) => return outcome,
                // Concurrent `put_view`/`publish_operation` writes can race with the existence
                // check; retrying re-verifies repo binding and preserves the committed row.
                Err(err) if is_already_exists(&err) && attempt + 1 < MAX_INSERT_RACE_RETRIES => {
                    continue;
                }
                Err(err) => return Err(map_spanner_err(err)),
            }
        }
        unreachable!("loop returns on final attempt")
    }

    pub(super) async fn update_op_heads_inner(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<Vec<OpId>> {
        let repo_id = repo_id.to_string();
        let expected_project_id = expected_project_id.map(ToOwned::to_owned);
        let old_ids = old_ids.to_vec();
        let new_id = new_id.to_vec();

        self.run_rw_tx(async move |tx| {
            let stmt = Statement::builder(
                "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
            )
            .add_param("repo_id", &repo_id)
            .build();
            let rs = tx.execute_query(stmt).await?;
            let Some(row) = drain_first_row(rs).await? else {
                return Ok(TxAction::Rollback(Err(StoreError::RepoNotFound {
                    repo_id: repo_id.clone(),
                    action: "updating op heads".to_string(),
                })));
            };
            let mut current_heads: Vec<Vec<u8>> = row.get("OpHeads")?;
            if current_heads.is_empty() {
                return Ok(TxAction::Rollback(Err(StoreError::RepoNotFound {
                    repo_id: repo_id.clone(),
                    action: "updating op heads".to_string(),
                })));
            }
            let actual_project_id: String = row.get("ProjectId")?;
            if let Err(err) = verify_optional_repo_project(
                &repo_id,
                Some(actual_project_id.as_str()),
                expected_project_id.as_deref(),
                "updating op heads",
            ) {
                return Ok(TxAction::Rollback(Err(err)));
            }

            let op_stmt = Statement::builder(
                "SELECT Published FROM Operations
                 WHERE RepoId = @repo_id AND OperationId = @op_id",
            )
            .add_param("repo_id", &repo_id)
            .add_param("op_id", &new_id)
            .build();
            let op_rs = tx.execute_query(op_stmt).await?;
            let op_row = drain_first_row(op_rs).await?;
            if require_op_exists && op_row.is_none() {
                return Ok(TxAction::Rollback(Err(StoreError::MissingDependency {
                    parent_kind: "op_heads",
                    missing_kind: "operation",
                    id_hex: hex::encode(&new_id),
                })));
            }
            let already_published = match &op_row {
                Some(op_row) => {
                    let published: Option<bool> = op_row.get("Published")?;
                    published == Some(true)
                }
                None => false,
            };
            if already_published
                && !current_heads
                    .iter()
                    .any(|h| h.as_slice() == new_id.as_slice())
            {
                return Ok(TxAction::Rollback(Ok(current_heads)));
            }

            apply_op_heads_mutation(&mut current_heads, &old_ids, &new_id);

            let mut mutations = Vec::with_capacity(2);
            mutations.push(
                Mutation::new_update_builder("Repositories")
                    .set("RepoId")
                    .to(&repo_id)
                    .set("OpHeads")
                    .to(&current_heads)
                    .build(),
            );
            if op_row.is_some() && !already_published {
                mutations.push(
                    Mutation::new_update_builder("Operations")
                        .set("RepoId")
                        .to(&repo_id)
                        .set("OperationId")
                        .to(&new_id)
                        .set("Published")
                        .to(true)
                        .build(),
                );
            }
            tx.buffer(mutations)?;
            Ok(TxAction::Commit(current_heads))
        })
        .await
        .map_err(map_spanner_err)?
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn publish_operation_inner(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> StoreResult<Vec<OpId>> {
        let view_bytes = view.encode_to_vec();
        let op_bytes = op.encode_to_vec();
        let external_view_id = (require_dependencies_exist
            && op.view_id.as_slice() != view_id
            && op.view_id.as_slice() != jj_server_common::ROOT_VIEW_ID_BYTES)
            .then(|| op.view_id.clone());
        let required_parents = if require_dependencies_exist {
            collect_non_root_op_parents(op)
        } else {
            Vec::new()
        };
        for attempt in 0..MAX_INSERT_RACE_RETRIES {
            let repo_id = repo_id.to_string();
            let expected_project_id = expected_project_id.map(ToOwned::to_owned);
            let view_id = view_id.to_vec();
            let view_bytes = view_bytes.clone();
            let op_id = op_id.to_vec();
            let op_bytes = op_bytes.clone();
            let old_ids = old_ids.to_vec();
            let external_view_id = external_view_id.clone();
            let required_parents = required_parents.clone();

            let res = self
                .run_rw_tx(async move |tx| {
                    let stmt = Statement::builder(
                        "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
                    )
                    .add_param("repo_id", &repo_id)
                    .build();
                    let rs = tx.execute_query(stmt).await?;
                    let Some(row) = drain_first_row(rs).await? else {
                        return Ok(TxAction::Rollback(Err(StoreError::RepoNotFound {
                            repo_id: repo_id.clone(),
                            action: "publishing operation".to_string(),
                        })));
                    };
                    let mut current_heads: Vec<Vec<u8>> = row.get("OpHeads")?;
                    if current_heads.is_empty() {
                        return Ok(TxAction::Rollback(Err(StoreError::RepoNotFound {
                            repo_id: repo_id.clone(),
                            action: "publishing operation".to_string(),
                        })));
                    }
                    let actual_project_id: String = row.get("ProjectId")?;
                    if let Err(err) = verify_optional_repo_project(
                        &repo_id,
                        Some(actual_project_id.as_str()),
                        expected_project_id.as_deref(),
                        "publishing operation",
                    ) {
                        return Ok(TxAction::Rollback(Err(err)));
                    }

                    let op_check_stmt = Statement::builder(
                        "SELECT Published FROM Operations
                         WHERE RepoId = @repo_id AND OperationId = @op_id",
                    )
                    .add_param("repo_id", &repo_id)
                    .add_param("op_id", &op_id)
                    .build();
                    let op_rs = tx.execute_query(op_check_stmt).await?;
                    let op_row = drain_first_row(op_rs).await?;
                    let op_exists = op_row.is_some();
                    let already_published = match op_row {
                        Some(op_row) => {
                            let published: Option<bool> = op_row.get("Published")?;
                            published.unwrap_or(false)
                        }
                        None => false,
                    };

                    if already_published {
                        return Ok(TxAction::Rollback(Ok(current_heads)));
                    }

                    if let Some(ext_view_id) = &external_view_id {
                        let view_stmt = Statement::builder(
                            "SELECT 1 FROM Views
                             WHERE RepoId = @repo_id AND ViewId = @view_id",
                        )
                        .add_param("repo_id", &repo_id)
                        .add_param("view_id", ext_view_id)
                        .build();
                        let view_rs = tx.execute_query(view_stmt).await?;
                        if drain_first_row(view_rs).await?.is_none() {
                            return Ok(TxAction::Rollback(Err(StoreError::MissingDependency {
                                parent_kind: "operation",
                                missing_kind: "view",
                                id_hex: hex::encode(ext_view_id),
                            })));
                        }
                    }

                    if !required_parents.is_empty() {
                        let mut existing_parents: HashSet<Vec<u8>> =
                            HashSet::with_capacity(required_parents.len());
                        for chunk in required_parents.chunks(UNNEST_BATCH_SIZE) {
                            let ids_vec = chunk.to_vec();
                            let parent_stmt = Statement::builder(
                                "SELECT OperationId FROM Operations
                                 WHERE RepoId = @repo_id AND OperationId IN UNNEST(@ids)",
                            )
                            .add_param("repo_id", &repo_id)
                            .add_param("ids", ids_vec)
                            .build();
                            let mut parent_rs = tx.execute_query(parent_stmt).await?;
                            while let Some(parent_row) = parent_rs.next().await.transpose()? {
                                let pid: Vec<u8> = parent_row.get("OperationId")?;
                                existing_parents.insert(pid);
                            }
                        }
                        for parent_id in &required_parents {
                            if !existing_parents.contains(parent_id) {
                                return Ok(TxAction::Rollback(Err(
                                    StoreError::MissingDependency {
                                        parent_kind: "operation",
                                        missing_kind: "parent operation",
                                        id_hex: hex::encode(parent_id),
                                    },
                                )));
                            }
                        }
                    }

                    let view_check_stmt = Statement::builder(
                        "SELECT 1 FROM Views
                         WHERE RepoId = @repo_id AND ViewId = @view_id",
                    )
                    .add_param("repo_id", &repo_id)
                    .add_param("view_id", &view_id)
                    .build();
                    let view_rs = tx.execute_query(view_check_stmt).await?;
                    let view_exists = drain_first_row(view_rs).await?.is_some();

                    apply_op_heads_mutation(&mut current_heads, &old_ids, &op_id);

                    // Preserve first-writer bytes for existing Views and Operations rows while
                    // still marking an existing unpublished operation `Published = true`.
                    let mut mutations = Vec::with_capacity(3);
                    if !view_exists {
                        mutations.push(
                            Mutation::new_insert_builder("Views")
                                .set("RepoId")
                                .to(&repo_id)
                                .set("ViewId")
                                .to(&view_id)
                                .set("ProtoBytes")
                                .to(&view_bytes)
                                .build(),
                        );
                    }
                    if op_exists {
                        mutations.push(
                            Mutation::new_update_builder("Operations")
                                .set("RepoId")
                                .to(&repo_id)
                                .set("OperationId")
                                .to(&op_id)
                                .set("Published")
                                .to(true)
                                .build(),
                        );
                    } else {
                        mutations.push(
                            Mutation::new_insert_builder("Operations")
                                .set("RepoId")
                                .to(&repo_id)
                                .set("OperationId")
                                .to(&op_id)
                                .set("ProtoBytes")
                                .to(&op_bytes)
                                .set("Published")
                                .to(true)
                                .build(),
                        );
                    }
                    mutations.push(
                        Mutation::new_update_builder("Repositories")
                            .set("RepoId")
                            .to(&repo_id)
                            .set("OpHeads")
                            .to(&current_heads)
                            .build(),
                    );
                    tx.buffer(mutations)?;
                    Ok(TxAction::Commit(current_heads))
                })
                .await;

            match res {
                Ok(outcome) => return outcome,
                // Concurrent `put_view`/`put_operation` writes can race with the existence checks;
                // retrying observes the committed row and preserves its bytes.
                Err(err) if is_already_exists(&err) && attempt + 1 < MAX_INSERT_RACE_RETRIES => {
                    continue;
                }
                Err(err) => return Err(map_spanner_err(err)),
            }
        }
        unreachable!("loop returns on final attempt")
    }

    pub(super) async fn compare_and_swap_op_heads_inner(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
        require_op_exists: bool,
    ) -> StoreResult<()> {
        let repo_id = repo_id.to_string();
        let expected_project_id = expected_project_id.map(ToOwned::to_owned);
        let expected_old_ids = expected_old_ids.to_vec();
        let new_id = new_id.to_vec();

        self.run_rw_tx(async move |tx| {
            let stmt = Statement::builder(
                "SELECT ProjectId, OpHeads FROM Repositories WHERE RepoId = @repo_id",
            )
            .add_param("repo_id", &repo_id)
            .build();
            let rs = tx.execute_query(stmt).await?;
            let Some(row) = drain_first_row(rs).await? else {
                return Ok(TxAction::Rollback(Err(StoreError::RepoNotFound {
                    repo_id: repo_id.clone(),
                    action: "comparing and swapping op heads".to_string(),
                })));
            };
            let current_heads: Vec<Vec<u8>> = row.get("OpHeads")?;
            if current_heads.is_empty() {
                return Ok(TxAction::Rollback(Err(StoreError::RepoNotFound {
                    repo_id: repo_id.clone(),
                    action: "comparing and swapping op heads".to_string(),
                })));
            }
            let actual_project_id: String = row.get("ProjectId")?;
            if let Err(err) = verify_optional_repo_project(
                &repo_id,
                Some(actual_project_id.as_str()),
                expected_project_id.as_deref(),
                "comparing and swapping op heads",
            ) {
                return Ok(TxAction::Rollback(Err(err)));
            }

            let op_stmt = Statement::builder(
                "SELECT Published FROM Operations
                 WHERE RepoId = @repo_id AND OperationId = @op_id",
            )
            .add_param("repo_id", &repo_id)
            .add_param("op_id", &new_id)
            .build();
            let op_rs = tx.execute_query(op_stmt).await?;
            let op_row = drain_first_row(op_rs).await?;
            if require_op_exists && op_row.is_none() {
                return Ok(TxAction::Rollback(Err(StoreError::MissingDependency {
                    parent_kind: "op_heads",
                    missing_kind: "operation",
                    id_hex: hex::encode(&new_id),
                })));
            }

            if !op_heads_sets_equal(&current_heads, &expected_old_ids) {
                return Ok(TxAction::Rollback(Err(StoreError::CasConflict(format!(
                    "op heads changed concurrently in repo '{repo_id}'"
                )))));
            }

            let updated = vec![new_id.clone()];
            let mut mutations = Vec::with_capacity(2);
            mutations.push(
                Mutation::new_update_builder("Repositories")
                    .set("RepoId")
                    .to(&repo_id)
                    .set("OpHeads")
                    .to(&updated)
                    .build(),
            );
            if let Some(op_row) = op_row {
                let published: Option<bool> = op_row.get("Published")?;
                if published != Some(true) {
                    mutations.push(
                        Mutation::new_update_builder("Operations")
                            .set("RepoId")
                            .to(&repo_id)
                            .set("OperationId")
                            .to(&new_id)
                            .set("Published")
                            .to(true)
                            .build(),
                    );
                }
            }
            tx.buffer(mutations)?;
            Ok(TxAction::Commit(()))
        })
        .await
        .map_err(map_spanner_err)?
    }

    pub(super) async fn get_operation_impl(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT o.ProtoBytes
                 FROM Operations AS o
                 JOIN Repositories AS r ON r.RepoId = o.RepoId
                 WHERE o.RepoId = @repo_id
                   AND o.OperationId = @op_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("op_id", op_id);
            let mut rs = self.single_use_query(stmt).await?;
            let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? else {
                return Ok(None);
            };
            let proto_bytes: Vec<u8> = row.get("ProtoBytes").map_err(map_spanner_err)?;
            let op = Operation::decode(proto_bytes.as_slice()).map_err(|e| {
                StoreError::Corruption(format!("failed to decode Spanner Operation: {e}"))
            })?;
            Ok(Some(op))
        })
        .await
    }

    pub(super) async fn get_operation_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT r.ProjectId, o.ProtoBytes
                 FROM Repositories AS r
                 LEFT JOIN Operations AS o
                   ON o.RepoId = r.RepoId
                  AND r.ProjectId = @expected_project_id
                  AND o.OperationId = @op_id
                 WHERE r.RepoId = @repo_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("expected_project_id", expected_project_id)
            .add_param("op_id", op_id);
            let mut rs = self.single_use_query(stmt).await?;
            let (actual_project, raw) =
                match rs.next().await.transpose().map_err(map_spanner_err)? {
                    Some(row) => {
                        let proj: String = row.get("ProjectId").map_err(map_spanner_err)?;
                        let bytes: Option<Vec<u8>> =
                            row.get("ProtoBytes").map_err(map_spanner_err)?;
                        (Some(proj), bytes)
                    }
                    None => (None, None),
                };
            verify_optional_repo_project(
                repo_id,
                actual_project.as_deref(),
                Some(expected_project_id),
                "reading operations",
            )?;
            raw.map(|proto_bytes| {
                Operation::decode(proto_bytes.as_slice()).map_err(|e| {
                    StoreError::Corruption(format!("failed to decode Spanner Operation: {e}"))
                })
            })
            .transpose()
        })
        .await
    }

    pub(super) async fn resolve_operation_id_prefix_impl(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT o.OperationId
                 FROM Operations AS o
                 JOIN Repositories AS r ON r.RepoId = o.RepoId
                 WHERE o.RepoId = @repo_id
                   AND o.OperationId >= @min_id
                   AND o.OperationId <= @max_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0
                 ORDER BY o.OperationId ASC
                 LIMIT 2",
            )
            .add_param("repo_id", repo_id)
            .add_param("min_id", min_id)
            .add_param("max_id", max_id);

            let mut rs = self.single_use_query(stmt).await?;
            let mut matches = Vec::new();
            while let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? {
                let op_id: Vec<u8> = row.get("OperationId").map_err(map_spanner_err)?;
                matches.push(op_id);
            }
            Ok(matches)
        })
        .await
    }

    pub(super) async fn resolve_operation_id_prefix_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT r.ProjectId,
                        ARRAY(
                          SELECT o.OperationId
                          FROM Operations AS o
                          WHERE o.RepoId = r.RepoId
                            AND r.ProjectId = @expected_project_id
                            AND o.OperationId >= @min_id
                            AND o.OperationId <= @max_id
                          ORDER BY o.OperationId ASC
                          LIMIT 2
                        ) AS OpIds
                 FROM Repositories AS r
                 WHERE r.RepoId = @repo_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("expected_project_id", expected_project_id)
            .add_param("min_id", min_id)
            .add_param("max_id", max_id);

            let mut rs = self.single_use_query(stmt).await?;
            let (actual_project, matches) =
                match rs.next().await.transpose().map_err(map_spanner_err)? {
                    Some(row) => {
                        let proj: String = row.get("ProjectId").map_err(map_spanner_err)?;
                        let ids: Vec<Vec<u8>> = row.get("OpIds").map_err(map_spanner_err)?;
                        (Some(proj), ids)
                    }
                    None => (None, Vec::new()),
                };
            verify_optional_repo_project(
                repo_id,
                actual_project.as_deref(),
                Some(expected_project_id),
                "resolving operation prefixes",
            )?;
            Ok(matches)
        })
        .await
    }

    pub(super) async fn get_view_impl(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT v.ProtoBytes
                 FROM Views AS v
                 JOIN Repositories AS r ON r.RepoId = v.RepoId
                 WHERE v.RepoId = @repo_id
                   AND v.ViewId = @view_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("view_id", view_id);
            let mut rs = self.single_use_query(stmt).await?;
            let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? else {
                return Ok(None);
            };
            let proto_bytes: Vec<u8> = row.get("ProtoBytes").map_err(map_spanner_err)?;
            let view = View::decode(proto_bytes.as_slice()).map_err(|e| {
                StoreError::Corruption(format!("failed to decode Spanner View: {e}"))
            })?;
            Ok(Some(view))
        })
        .await
    }

    pub(super) async fn get_view_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT r.ProjectId, v.ProtoBytes
                 FROM Repositories AS r
                 LEFT JOIN Views AS v
                   ON v.RepoId = r.RepoId
                  AND r.ProjectId = @expected_project_id
                  AND v.ViewId = @view_id
                 WHERE r.RepoId = @repo_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("expected_project_id", expected_project_id)
            .add_param("view_id", view_id);
            let mut rs = self.single_use_query(stmt).await?;
            let (actual_project, raw) =
                match rs.next().await.transpose().map_err(map_spanner_err)? {
                    Some(row) => {
                        let proj: String = row.get("ProjectId").map_err(map_spanner_err)?;
                        let bytes: Option<Vec<u8>> =
                            row.get("ProtoBytes").map_err(map_spanner_err)?;
                        (Some(proj), bytes)
                    }
                    None => (None, None),
                };
            verify_optional_repo_project(
                repo_id,
                actual_project.as_deref(),
                Some(expected_project_id),
                "reading views",
            )?;
            raw.map(|proto_bytes| {
                View::decode(proto_bytes.as_slice()).map_err(|e| {
                    StoreError::Corruption(format!("failed to decode Spanner View: {e}"))
                })
            })
            .transpose()
        })
        .await
    }

    pub(super) async fn has_view_impl(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<bool> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT 1
                 FROM Views AS v
                 JOIN Repositories AS r ON r.RepoId = v.RepoId
                 WHERE v.RepoId = @repo_id
                   AND v.ViewId = @view_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0
                 LIMIT 1",
            )
            .add_param("repo_id", repo_id)
            .add_param("view_id", view_id);
            let mut rs = self.single_use_query(stmt).await?;
            Ok(rs
                .next()
                .await
                .transpose()
                .map_err(map_spanner_err)?
                .is_some())
        })
        .await
    }

    pub(super) async fn has_view_for_project_impl(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<bool> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt = Statement::builder(
                "SELECT r.ProjectId,
                        EXISTS(
                          SELECT 1
                          FROM Views AS v
                          WHERE v.RepoId = r.RepoId
                            AND r.ProjectId = @expected_project_id
                            AND v.ViewId = @view_id
                        ) AS HasView
                 FROM Repositories AS r
                 WHERE r.RepoId = @repo_id
                   AND ARRAY_LENGTH(r.OpHeads) > 0",
            )
            .add_param("repo_id", repo_id)
            .add_param("expected_project_id", expected_project_id)
            .add_param("view_id", view_id);
            let mut rs = self.single_use_query(stmt).await?;
            let (actual_project, exists) =
                match rs.next().await.transpose().map_err(map_spanner_err)? {
                    Some(row) => {
                        let proj: String = row.get("ProjectId").map_err(map_spanner_err)?;
                        let has: bool = row.get("HasView").map_err(map_spanner_err)?;
                        (Some(proj), has)
                    }
                    None => (None, false),
                };
            verify_optional_repo_project(
                repo_id,
                actual_project.as_deref(),
                Some(expected_project_id),
                "checking views",
            )?;
            Ok(exists)
        })
        .await
    }

    pub(super) async fn get_op_heads_impl(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
        crate::resilience::run_with_rpc_deadline("Spanner read", async {
            let stmt =
                Statement::builder("SELECT OpHeads FROM Repositories WHERE RepoId = @repo_id")
                    .add_param("repo_id", repo_id);
            let mut rs = self.single_use_query(stmt).await?;
            let Some(row) = rs.next().await.transpose().map_err(map_spanner_err)? else {
                return Ok(None);
            };
            let heads: Vec<Vec<u8>> = row.get("OpHeads").map_err(map_spanner_err)?;
            if heads.is_empty() {
                return Ok(None);
            }
            Ok(Some(heads))
        })
        .await
    }
}
