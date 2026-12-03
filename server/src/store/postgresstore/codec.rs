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

//! PostgreSQL row decoders, advisory lock key hashing, watermarks, and error mapping.
//!
//! # Cross-Process and RPC Boundaries
//! Maps `tokio-postgres` `SQLSTATE` codes and `deadpool-postgres` pool errors deterministically
//! into [`StoreError`] variants (logging backend auth/permission SQLSTATEs `28xxx` and `42501`
//! server-side and returning sanitized `StoreError::Backend` rather than client auth codes),
//! encodes cluster-scoped commit watermarks and pagination cursors bound to live
//! `pg_control_system().system_identifier` and validated against `pg_snapshot_xmax`, and decodes
//! blob and workspace rows while rejecting negative integer lengths as corruption.

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use deadpool_postgres::{HookError, PoolError};
use jj_server_common::workspace::WorkspaceState;
use sha2::{Digest as _, Sha256};
use tokio_postgres::error::SqlState;

use crate::store::{BlobRecord, StoreError, StoreResult};

const NAMESPACE_LOCK_DOMAIN: &[u8] = b"jj-server:namespace:";

pub(super) fn namespace_lock_key(id: &str) -> i64 {
    let mut hasher = Sha256::new();
    hasher.update(NAMESPACE_LOCK_DOMAIN);
    hasher.update(id.as_bytes());
    let digest = hasher.finalize();
    let mut key_bytes = [0u8; 8];
    key_bytes.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(key_bytes)
}

/// Versioned prefix for cluster-scoped PostgreSQL commit watermarks:
/// `b"pg2:" || cluster_system_id (8 BE) || xid (8 BE)` (20 bytes).
pub(super) const COMMIT_WATERMARK_PREFIX: &[u8; 4] = b"pg2:";
/// Versioned prefix for cluster-scoped PostgreSQL incremental sync page cursors:
/// `b"pg2p" || cluster_system_id (8 BE) || resume_xmin (8 BE) || after_xid (8 BE) || after_commit_id`.
pub(super) const COMMIT_PAGE_CURSOR_PREFIX: &[u8; 4] = b"pg2p";
const COMMIT_WATERMARK_LEN: usize = 4 + 8 + 8;
const COMMIT_PAGE_CURSOR_HEADER_LEN: usize = 4 + 8 + 8 + 8;
const MAX_COMMIT_SYNC_CURSOR_ID_LEN: usize = 64;

const CLUSTER_MISMATCH_ERR: &str =
    "PostgreSQL commit sync token belongs to a different database cluster; restart full sync";
const FUTURE_XID_ERR: &str =
    "PostgreSQL commit sync token is ahead of current cluster snapshot; restart full sync";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum CommitSyncCursor {
    Watermark(u64),
    Page {
        resume_xmin: u64,
        after_xid: u64,
        after_commit_id: Vec<u8>,
    },
}

pub(super) fn encode_commit_watermark(cluster_system_id: u64, xid: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(COMMIT_WATERMARK_LEN);
    out.extend_from_slice(COMMIT_WATERMARK_PREFIX);
    out.extend_from_slice(&cluster_system_id.to_be_bytes());
    out.extend_from_slice(&xid.to_be_bytes());
    out
}

pub(super) fn encode_commit_sync_cursor(
    cluster_system_id: u64,
    resume_xmin: u64,
    after_xid: u64,
    after_commit_id: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(COMMIT_PAGE_CURSOR_HEADER_LEN + after_commit_id.len());
    out.extend_from_slice(COMMIT_PAGE_CURSOR_PREFIX);
    out.extend_from_slice(&cluster_system_id.to_be_bytes());
    out.extend_from_slice(&resume_xmin.to_be_bytes());
    out.extend_from_slice(&after_xid.to_be_bytes());
    out.extend_from_slice(after_commit_id);
    out
}

pub(super) fn decode_commit_sync_token(token: &[u8]) -> StoreResult<(u64, CommitSyncCursor)> {
    if token.len() == COMMIT_WATERMARK_LEN && token.starts_with(COMMIT_WATERMARK_PREFIX) {
        let cluster_system_id = u64::from_be_bytes(token[4..12].try_into().unwrap());
        let xid = u64::from_be_bytes(token[12..20].try_into().unwrap());
        return Ok((cluster_system_id, CommitSyncCursor::Watermark(xid)));
    }
    if token.len() > COMMIT_PAGE_CURSOR_HEADER_LEN
        && token.len() <= COMMIT_PAGE_CURSOR_HEADER_LEN + MAX_COMMIT_SYNC_CURSOR_ID_LEN
        && token.starts_with(COMMIT_PAGE_CURSOR_PREFIX)
    {
        let cluster_system_id = u64::from_be_bytes(token[4..12].try_into().unwrap());
        let resume_xmin = u64::from_be_bytes(token[12..20].try_into().unwrap());
        let after_xid = u64::from_be_bytes(token[20..28].try_into().unwrap());
        let after_commit_id = token[28..].to_vec();
        return Ok((
            cluster_system_id,
            CommitSyncCursor::Page {
                resume_xmin,
                after_xid,
                after_commit_id,
            },
        ));
    }
    Err(StoreError::InvalidArgument(
        "invalid PostgreSQL commit sync token; restart full sync".to_string(),
    ))
}

pub(super) fn validate_commit_sync_cluster(
    token_cluster_system_id: u64,
    live_cluster_system_id: u64,
) -> StoreResult<()> {
    if token_cluster_system_id != live_cluster_system_id {
        return Err(StoreError::InvalidArgument(
            CLUSTER_MISMATCH_ERR.to_string(),
        ));
    }
    Ok(())
}

pub(super) fn validate_commit_sync_cursor_snapshot(
    cursor: &CommitSyncCursor,
    snapshot_xmax: u64,
) -> StoreResult<()> {
    match cursor {
        CommitSyncCursor::Watermark(since_xid) => {
            // `pg_snapshot_xmin` equals `pg_snapshot_xmax` on an idle cluster, so only a
            // strictly greater `since_xid` indicates an xid rewind (e.g. PITR) or foreign cluster.
            if *since_xid > snapshot_xmax {
                return Err(StoreError::InvalidArgument(FUTURE_XID_ERR.to_string()));
            }
        }
        CommitSyncCursor::Page {
            resume_xmin,
            after_xid,
            ..
        } => {
            // `resume_xmin` may equal `snapshot_xmax` when idle, whereas `after_xid` came from an
            // already-committed row and must always be strictly less than `snapshot_xmax`.
            if *resume_xmin > snapshot_xmax || *after_xid >= snapshot_xmax {
                return Err(StoreError::InvalidArgument(FUTURE_XID_ERR.to_string()));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn decode_commit_sync_cursor(
    token: &[u8],
    expected_cluster_system_id: u64,
) -> StoreResult<CommitSyncCursor> {
    let (cluster_system_id, cursor) = decode_commit_sync_token(token)?;
    validate_commit_sync_cluster(cluster_system_id, expected_cluster_system_id)?;
    Ok(cursor)
}

pub(super) fn parse_pg_system_identifier(raw: &str) -> StoreResult<u64> {
    // `pg_control_system().system_identifier` is exposed as signed SQL `bigint` even though the
    // underlying cluster identifier in `pg_control` is an unsigned 64-bit integer.
    if let Ok(signed) = raw.parse::<i64>() {
        return Ok(signed as u64);
    }
    raw.parse::<u64>().map_err(|e| {
        StoreError::Corruption(format!(
            "invalid PostgreSQL system_identifier value {raw:?}: {e}"
        ))
    })
}

pub(super) fn parse_pg_xid8(raw: &str, context: &str) -> StoreResult<u64> {
    raw.parse::<u64>().map_err(|e| {
        StoreError::Corruption(format!(
            "invalid PostgreSQL xid8 value {raw:?} in {context}: {e}"
        ))
    })
}

pub(super) fn classify_query_canceled(
    msg: String,
    rpc_deadline_expired: bool,
    rpc_statement_timeout_applied: bool,
) -> StoreError {
    if rpc_deadline_expired
        || (rpc_statement_timeout_applied && msg.to_ascii_lowercase().contains("statement timeout"))
    {
        StoreError::DeadlineExceeded(msg)
    } else {
        StoreError::Unavailable(msg)
    }
}

pub(super) fn is_retryable_sqlstate(code: &SqlState) -> bool {
    *code == SqlState::T_R_SERIALIZATION_FAILURE || *code == SqlState::T_R_DEADLOCK_DETECTED
}

pub(super) fn is_retryable_pg_error(err: &tokio_postgres::Error) -> bool {
    err.code().is_some_and(is_retryable_sqlstate)
}

pub(super) fn map_pool_err(err: PoolError) -> StoreError {
    match err {
        PoolError::Backend(pg_err) | PoolError::PostCreateHook(HookError::Backend(pg_err)) => {
            map_pg_err(pg_err)
        }
        PoolError::PostCreateHook(HookError::Message(msg)) => {
            StoreError::Unavailable(format!("PostgreSQL connection pool hook failed: {msg}"))
        }
        PoolError::Timeout(kind) => {
            StoreError::Unavailable(format!("PostgreSQL connection pool timed out ({kind:?})"))
        }
        PoolError::Closed => StoreError::Unavailable("PostgreSQL connection pool closed".into()),
        other => StoreError::Unavailable(format!("PostgreSQL connection pool error: {other}")),
    }
}

pub(super) fn map_pool_err_with_context(err: PoolError, context: &str) -> StoreError {
    match err {
        PoolError::Backend(pg_err) | PoolError::PostCreateHook(HookError::Backend(pg_err)) => {
            map_pg_err_with_context(pg_err, context)
        }
        other => match map_pool_err(other) {
            StoreError::Unavailable(msg) => StoreError::Unavailable(format!("{context}: {msg}")),
            StoreError::ResourceExhausted(msg) => {
                StoreError::ResourceExhausted(format!("{context}: {msg}"))
            }
            other_err => other_err,
        },
    }
}

pub(super) fn map_pg_err(err: tokio_postgres::Error) -> StoreError {
    map_pg_err_inner(err, None, false)
}

pub(super) fn map_pg_err_with_tx_timeout(
    err: tokio_postgres::Error,
    rpc_statement_timeout_applied: bool,
) -> StoreError {
    map_pg_err_inner(err, None, rpc_statement_timeout_applied)
}

pub(super) fn map_pg_err_with_context(err: tokio_postgres::Error, context: &str) -> StoreError {
    map_pg_err_inner(err, Some(context), false)
}

pub(super) fn map_sqlstate(code: &SqlState, msg: String) -> Option<StoreError> {
    if code.code().starts_with("28") || *code == SqlState::INSUFFICIENT_PRIVILEGE {
        tracing::error!(
            sqlstate = code.code(),
            detail = ?msg,
            "PostgreSQL backend authentication/authorization failure"
        );
        return Some(StoreError::Backend(
            "PostgreSQL backend authentication or authorization error".to_string(),
        ));
    }
    if *code == SqlState::TOO_MANY_CONNECTIONS
        || *code == SqlState::CONFIGURATION_LIMIT_EXCEEDED
        || *code == SqlState::DISK_FULL
        || *code == SqlState::OUT_OF_MEMORY
    {
        return Some(StoreError::ResourceExhausted(msg));
    }
    if is_retryable_sqlstate(code)
        || *code == SqlState::QUERY_CANCELED
        || *code == SqlState::LOCK_NOT_AVAILABLE
        || *code == SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT
        || *code == SqlState::ADMIN_SHUTDOWN
        || *code == SqlState::CRASH_SHUTDOWN
        || *code == SqlState::CANNOT_CONNECT_NOW
        || *code == SqlState::CONNECTION_EXCEPTION
        || *code == SqlState::CONNECTION_FAILURE
        || *code == SqlState::SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION
        || *code == SqlState::SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION
    {
        return Some(StoreError::Unavailable(msg));
    }
    if *code == SqlState::INVALID_TEXT_REPRESENTATION
        || *code == SqlState::CHARACTER_NOT_IN_REPERTOIRE
        || *code == SqlState::STRING_DATA_RIGHT_TRUNCATION
    {
        tracing::warn!(
            sqlstate = code.code(),
            error = %msg,
            "PostgreSQL rejected request argument"
        );
        return Some(StoreError::InvalidArgument(
            "invalid request argument rejected by storage backend".to_string(),
        ));
    }
    None
}

fn map_pg_err_inner(
    err: tokio_postgres::Error,
    context: Option<&str>,
    rpc_statement_timeout_applied: bool,
) -> StoreError {
    let msg = match context {
        Some(ctx) => format!("{ctx}: {err}"),
        None => err.to_string(),
    };
    if let Some(code) = err.code() {
        if *code == SqlState::QUERY_CANCELED {
            return classify_query_canceled(
                msg,
                crate::resilience::remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()),
                rpc_statement_timeout_applied,
            );
        }
        if let Some(mapped) = map_sqlstate(code, msg.clone()) {
            return mapped;
        }
    }
    if err.is_closed() {
        return StoreError::Unavailable(msg);
    }
    if let Some(source) = std::error::Error::source(&err)
        && source.is::<std::io::Error>()
    {
        return StoreError::Unavailable(msg);
    }
    StoreError::Backend(msg)
}

pub(super) fn current_unix_millis() -> i64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    i64::try_from(millis).unwrap_or(i64::MAX)
}

pub(super) fn decode_blob_row(row: &tokio_postgres::Row) -> StoreResult<BlobRecord> {
    let blob_id: Vec<u8> = row.get(0);
    let size_i64: i64 = row.get(1);
    let content_size = u64::try_from(size_i64).map_err(|_| {
        StoreError::Corruption(format!("negative PostgreSQL blob content_size {size_i64}"))
    })?;
    let inline_content: Option<Vec<u8>> = row.get(2);
    let primary_location: Option<String> = row.get(3);
    let replicated_locations: Vec<String> = row.get(4);
    Ok(BlobRecord {
        blob_id,
        content_size,
        inline_content: inline_content.map(Bytes::from),
        primary_location,
        replicated_locations,
    })
}

pub(super) fn decode_workspace_row(
    repo_id: String,
    user: String,
    workspace_name: String,
    row: &tokio_postgres::Row,
    col_offset: usize,
) -> WorkspaceState {
    let operation_id: Vec<u8> = row.get(col_offset);
    let commit_id: Vec<u8> = row.get(col_offset + 1);
    let tree_ids: Vec<Vec<u8>> = row.get(col_offset + 2);
    let conflict_labels: Vec<String> = row.get(col_offset + 3);
    let sparse_patterns: Vec<String> = row.get(col_offset + 4);
    let sparse_patterns_set: bool = row.get(col_offset + 5);
    let tree_id = tree_ids.first().cloned().unwrap_or_default();
    #[allow(deprecated)]
    WorkspaceState {
        repo_id,
        user,
        workspace_name,
        commit_id,
        operation_id,
        tree_id,
        sparse_patterns,
        tree_ids,
        conflict_labels,
        sparse_patterns_set,
    }
}
