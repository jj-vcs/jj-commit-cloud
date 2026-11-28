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

//! PostgreSQL commit storage, lock-free `xid8` MVCC watermarks, and ID prefix resolution.
//!
//! # Concurrency and Merge Invariants
//! Commits insert lock-free with `commit_xid DEFAULT pg_current_xact_id()` (no `projects` row
//! lock) and `ON CONFLICT (project_id, commit_id) DO NOTHING`. Incremental sync reads under a
//! `REPEATABLE READ READ ONLY` snapshot and emits `pg_snapshot_xmin(pg_current_snapshot())` on
//! the final page so concurrent out-of-order commits are never skipped.

use std::collections::HashMap;

use cc_common::backend::Commit;
use prost::Message as _;
use tokio_postgres::IsolationLevel;
use tokio_postgres::error::SqlState;

use super::codec::{
    CommitSyncCursor, decode_commit_sync_cursor, encode_commit_sync_cursor,
    encode_commit_watermark, map_pg_err, parse_pg_xid8,
};
use super::pool::{
    RollbackOutcome, apply_tx_statement_timeout, is_healthy_pg_result, rollback_with_deadline,
    run_pg_bounded,
};
use super::{PostgresMetadataStore, UNNEST_BATCH_SIZE};
use crate::store::{CommitId, StoreError, StoreResult};

impl PostgresMetadataStore {
    pub(super) async fn has_commit_impl(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<bool> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT 1 FROM commits WHERE project_id = $1 AND commit_id = $2 LIMIT 1",
                &[&project_id, &commit_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        Ok(row.is_some())
    }

    pub(super) async fn get_commit_impl(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<Commit>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT proto_bytes FROM commits WHERE project_id = $1 AND commit_id = $2",
                &[&project_id, &commit_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        row.map(|r| {
            let bytes: Vec<u8> = r.get(0);
            Commit::decode(bytes.as_slice()).map_err(|e| {
                StoreError::Corruption(format!("failed to decode PostgreSQL Commit protobuf: {e}"))
            })
        })
        .transpose()
    }

    pub(super) async fn get_commit_with_generation_impl(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<(Commit, u64)>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT proto_bytes, generation FROM commits WHERE project_id = $1 AND commit_id = $2",
                &[&project_id, &commit_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        row.map(|r| {
            let bytes: Vec<u8> = r.get(0);
            let gen_i64: i64 = r.get(1);
            let gen_u64 = u64::try_from(gen_i64).map_err(|_| {
                StoreError::Corruption(format!("negative PostgreSQL commit generation {gen_i64}"))
            })?;
            let commit = Commit::decode(bytes.as_slice()).map_err(|e| {
                StoreError::Corruption(format!("failed to decode PostgreSQL Commit protobuf: {e}"))
            })?;
            Ok((commit, gen_u64))
        })
        .transpose()
    }

    pub(super) async fn get_commit_generation_impl(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<u64>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query_opt(
                "SELECT generation FROM commits WHERE project_id = $1 AND commit_id = $2",
                &[&project_id, &commit_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        row.map(|r| {
            let gen_i64: i64 = r.get(0);
            u64::try_from(gen_i64).map_err(|_| {
                StoreError::Corruption(format!("negative PostgreSQL commit generation {gen_i64}"))
            })
        })
        .transpose()
    }

    pub(super) async fn get_commit_generations_impl(
        &self,
        project_id: &str,
        commit_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        if commit_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut conn = self.checkout_guarded_client().await?;
        let mut out = HashMap::with_capacity(commit_ids.len());
        for chunk in commit_ids.chunks(UNNEST_BATCH_SIZE) {
            conn.arm_for_query("PostgreSQL read")?;
            let res = run_pg_bounded(
                "PostgreSQL read",
                conn.client().query(
                    "SELECT commit_id, generation FROM commits
                     WHERE project_id = $1 AND commit_id IN (SELECT UNNEST($2::BYTEA[]))",
                    &[&project_id, &chunk],
                ),
            )
            .await?;
            let rows = match res {
                Ok(rows) => {
                    conn.disarm_cancel_on_drop();
                    rows
                }
                Err(err) => {
                    conn.mark_clean_if_db_error(&err);
                    return Err(map_pg_err(err));
                }
            };
            for row in rows {
                let cid: Vec<u8> = row.get(0);
                let gen_i64: i64 = row.get(1);
                let Ok(gen_u64) = u64::try_from(gen_i64) else {
                    conn.mark_clean();
                    return Err(StoreError::Corruption(format!(
                        "negative PostgreSQL commit generation {gen_i64}"
                    )));
                };
                out.insert(cid, gen_u64);
            }
        }
        conn.mark_clean();
        Ok(out)
    }

    pub(super) async fn put_commit_impl(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &Commit,
        generation: u64,
    ) -> StoreResult<()> {
        let gen_i64 = i64::try_from(generation).map_err(|_| {
            StoreError::InvalidArgument(format!("commit generation {generation} exceeds i64::MAX"))
        })?;
        let proto_bytes = commit.encode_to_vec();
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL write")?;
        // Lock-free insert: PostgreSQL assigns `commit_xid = pg_current_xact_id()` via column
        // default without locking the parent `projects` row (FK check takes only `FOR KEY SHARE`).
        let res = run_pg_bounded(
            "PostgreSQL write",
            conn.client().execute(
                "INSERT INTO commits (project_id, commit_id, change_id, generation, proto_bytes)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (project_id, commit_id) DO NOTHING",
                &[
                    &project_id,
                    &commit_id,
                    &commit.change_id,
                    &gen_i64,
                    &proto_bytes,
                ],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        if let Err(err) = res {
            if err.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) {
                return Err(StoreError::RepoNotFound {
                    repo_id: project_id.to_string(),
                    action: "writing commit".to_string(),
                });
            }
            return Err(map_pg_err(err));
        }
        Ok(())
    }

    pub(super) async fn list_commit_ids_impl(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<CommitId>> {
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = match after_commit_id.filter(|c| !c.is_empty()) {
            Some(after) => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT commit_id FROM commits
                         WHERE project_id = $1 AND commit_id > $2
                         ORDER BY commit_id ASC
                         LIMIT $3",
                        &[&project_id, &after, &limit_i64],
                    ),
                )
                .await?
            }
            None => {
                run_pg_bounded(
                    "PostgreSQL read",
                    conn.client().query(
                        "SELECT commit_id FROM commits
                         WHERE project_id = $1
                         ORDER BY commit_id ASC
                         LIMIT $2",
                        &[&project_id, &limit_i64],
                    ),
                )
                .await?
            }
        };
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
    }

    pub(super) async fn current_commit_watermark_impl(
        &self,
        _project_id: &str,
    ) -> StoreResult<Vec<u8>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        // Every transaction with `commit_xid < xmin` is already visible; any transaction in flight
        // or starting later receives `commit_xid >= xmin`.
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client()
                .query_one("SELECT pg_snapshot_xmin(pg_current_snapshot())::TEXT", &[]),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let row = res.map_err(map_pg_err)?;
        let xmin_text: String = row.get(0);
        let xmin = parse_pg_xid8(&xmin_text, "pg_snapshot_xmin")?;
        Ok(encode_commit_watermark(xmin))
    }

    pub(super) async fn list_commit_ids_since_impl(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
        let cursor = decode_commit_sync_cursor(since_token)?;
        if limit == 0 {
            return Ok((Vec::new(), since_token.to_vec(), false));
        }
        let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read-only transaction")?;
        let (res, finish) = 'tx_block: {
            let tx_res = run_pg_bounded(
                "PostgreSQL read-only transaction start",
                conn.client_mut()
                    .build_transaction()
                    .read_only(true)
                    .isolation_level(IsolationLevel::RepeatableRead)
                    .start(),
            )
            .await?;
            let tx = match tx_res {
                Ok(tx) => tx,
                Err(err) => {
                    let finish = if err.as_db_error().is_some() {
                        RollbackOutcome::Clean
                    } else {
                        RollbackOutcome::EvictOnly
                    };
                    break 'tx_block (Err(map_pg_err(err)), finish);
                }
            };

            let tx_outcome: StoreResult<(
                StoreResult<(u64, Vec<tokio_postgres::Row>)>,
                RollbackOutcome,
            )> = async {
                if let Some(rem) = crate::resilience::remaining_rpc_deadline() {
                    if rem.is_zero() {
                        drop(tx);
                        return Ok((
                            Err(StoreError::DeadlineExceeded(
                                "gRPC deadline expired in PostgreSQL read-only transaction"
                                    .to_string(),
                            )),
                            RollbackOutcome::EvictOnly,
                        ));
                    }
                    let timeout_res = run_pg_bounded(
                        "PostgreSQL read-only transaction timeout",
                        apply_tx_statement_timeout(&tx, rem),
                    )
                    .await?;
                    if let Err(err) = timeout_res {
                        let finish = rollback_with_deadline(tx).await;
                        return Ok((Err(map_pg_err(err)), finish));
                    }
                }

                let (resume_xmin, rows) = match cursor {
                    CommitSyncCursor::Watermark(since_xid) => {
                        let xmin_res = run_pg_bounded(
                            "PostgreSQL read",
                            tx.query_one(
                                "SELECT pg_snapshot_xmin(pg_current_snapshot())::TEXT",
                                &[],
                            ),
                        )
                        .await?;
                        let xmin_row = match xmin_res {
                            Ok(row) => row,
                            Err(err) => {
                                let finish = rollback_with_deadline(tx).await;
                                return Ok((Err(map_pg_err(err)), finish));
                            }
                        };
                        let xmin_text: String = xmin_row.get(0);
                        let snapshot_xmin = match parse_pg_xid8(&xmin_text, "pg_snapshot_xmin") {
                            Ok(v) => v,
                            Err(err) => {
                                let finish = rollback_with_deadline(tx).await;
                                return Ok((Err(err), finish));
                            }
                        };
                        let resume_xmin = snapshot_xmin.max(since_xid);
                        let since_xid_text = since_xid.to_string();
                        let rows_res = run_pg_bounded(
                            "PostgreSQL read",
                            tx.query(
                                "SELECT commit_xid::TEXT, commit_id FROM commits
                                 WHERE project_id = $1 AND commit_xid >= $2::TEXT::xid8
                                 ORDER BY commit_xid ASC, commit_id ASC
                                 LIMIT $3",
                                &[&project_id, &since_xid_text, &fetch_limit],
                            ),
                        )
                        .await?;
                        let rows = match rows_res {
                            Ok(rows) => rows,
                            Err(err) => {
                                let finish = rollback_with_deadline(tx).await;
                                return Ok((Err(map_pg_err(err)), finish));
                            }
                        };
                        (resume_xmin, rows)
                    }
                    CommitSyncCursor::Page {
                        resume_xmin,
                        after_xid,
                        after_commit_id,
                    } => {
                        let after_xid_text = after_xid.to_string();
                        let rows_res = run_pg_bounded(
                            "PostgreSQL read",
                            tx.query(
                                "SELECT commit_xid::TEXT, commit_id FROM commits
                                 WHERE project_id = $1
                                   AND (commit_xid, commit_id) > ($2::TEXT::xid8, $3)
                                 ORDER BY commit_xid ASC, commit_id ASC
                                 LIMIT $4",
                                &[&project_id, &after_xid_text, &after_commit_id, &fetch_limit],
                            ),
                        )
                        .await?;
                        let rows = match rows_res {
                            Ok(rows) => rows,
                            Err(err) => {
                                let finish = rollback_with_deadline(tx).await;
                                return Ok((Err(map_pg_err(err)), finish));
                            }
                        };
                        (resume_xmin, rows)
                    }
                };

                let commit_res = run_pg_bounded("PostgreSQL commit", tx.commit()).await?;
                let finish = if is_healthy_pg_result(&commit_res) {
                    RollbackOutcome::Clean
                } else {
                    RollbackOutcome::EvictOnly
                };
                Ok((
                    commit_res.map(|()| (resume_xmin, rows)).map_err(map_pg_err),
                    finish,
                ))
            }
            .await;

            tx_outcome?
        };
        conn.finish_tx(finish);
        let (resume_xmin, rows) = res?;

        let mut items: Vec<(u64, CommitId)> = Vec::with_capacity(rows.len());
        for row in rows {
            let xid_text: String = row.get(0);
            let xid = parse_pg_xid8(&xid_text, "commits.commit_xid")?;
            let cid: Vec<u8> = row.get(1);
            items.push((xid, cid));
        }
        let has_more = items.len() > limit;
        if has_more {
            items.truncate(limit);
            let (last_xid, last_cid) = items
                .last()
                .expect("truncated non-empty page must have a final commit");
            let next_cursor = encode_commit_sync_cursor(resume_xmin, *last_xid, last_cid);
            let ids = items.into_iter().map(|(_, cid)| cid).collect();
            return Ok((ids, next_cursor, true));
        }
        let ids = items.into_iter().map(|(_, cid)| cid).collect();
        Ok((ids, encode_commit_watermark(resume_xmin), false))
    }

    pub(super) async fn resolve_commit_id_prefix_impl(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<CommitId>> {
        let mut conn = self.checkout_guarded_client().await?;
        conn.arm_for_query("PostgreSQL read")?;
        let res = run_pg_bounded(
            "PostgreSQL read",
            conn.client().query(
                "SELECT commit_id FROM commits
                 WHERE project_id = $1 AND commit_id >= $2 AND commit_id <= $3
                 ORDER BY commit_id ASC
                 LIMIT 2",
                &[&project_id, &min_id, &max_id],
            ),
        )
        .await?;
        conn.mark_clean_if_healthy(&res);
        let rows = res.map_err(map_pg_err)?;
        Ok(rows.into_iter().map(|r| r.get::<_, Vec<u8>>(0)).collect())
    }
}
