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

//! SQLite connection setup, WAL pragma configuration, file permissions, and schema initialization.
//!
//! # Authority and Crash-Safety Ordering
//! `configure_writer_connection` enables `WAL` with `PRAGMA synchronous = FULL` so acknowledged
//! metadata commits remain durable across OS crashes and power loss, matching fsynced local blobs,
//! and applies schema DDL inside explicit transactions while rejecting incompatible legacy layouts.
//!
//! # Concurrency and Merge Invariants
//! Pragma and schema initialization retry on transient `SQLITE_BUSY` or `SQLITE_LOCKED`
//! errors so concurrent processes opening the same database converge.

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, ErrorCode, OptionalExtension, TransactionBehavior};

use crate::store::{StoreError, StoreResult};

pub(super) const SQLITE_SCHEMA: &str = include_str!("../../../sql/sqlite_schema.sql");

const WORKSPACES_REQUIRED_COLUMNS: &[&str] = &[
    "repo_id",
    "workspace_name",
    "user",
    "commit_id",
    "operation_id",
    "tree_id",
    "tree_ids_json",
    "conflict_labels_json",
    "sparse_patterns_json",
];

const SQLITE_PRAGMA_MAX_RETRIES: usize = 40;

const SQLITE_PRAGMA_RETRY_DELAY: Duration = Duration::from_millis(25);

#[cfg(unix)]
pub(super) fn create_dir_all_private(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

#[cfg(not(unix))]
pub(super) fn create_dir_all_private(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)
}

/// Atomically creates a missing database file with mode `0o600` before `rusqlite` opens it,
/// avoiding a world-readable window and allowing SQLite to inherit `0o600` on WAL/SHM files.
#[cfg(unix)]
pub(super) fn precreate_private_file(path: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::OpenOptionsExt as _;
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e),
    }
}

#[cfg(not(unix))]
pub(super) fn precreate_private_file(_path: &Path) -> std::io::Result<bool> {
    Ok(false)
}

#[cfg(unix)]
pub(super) fn restrict_sqlite_sidecar_permissions(db_path: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    for suffix in ["-wal", "-shm"] {
        let mut sidecar = db_path.as_os_str().to_os_string();
        sidecar.push(suffix);
        let _ = std::fs::set_permissions(sidecar, std::fs::Permissions::from_mode(0o600));
    }
}

#[cfg(not(unix))]
pub(super) fn restrict_sqlite_sidecar_permissions(_db_path: &Path) {}

fn is_sqlite_busy_or_locked(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if matches!(
                ffi_err.code,
                ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked
            )
    )
}

fn retry_on_sqlite_busy<T, F>(mut op: F) -> Result<T, rusqlite::Error>
where
    F: FnMut() -> Result<T, rusqlite::Error>,
{
    let mut attempt = 0;
    loop {
        match op() {
            Ok(val) => return Ok(val),
            Err(err) if is_sqlite_busy_or_locked(&err) && attempt < SQLITE_PRAGMA_MAX_RETRIES => {
                attempt += 1;
                std::thread::sleep(SQLITE_PRAGMA_RETRY_DELAY);
            }
            Err(err) => return Err(err),
        }
    }
}

pub(super) fn configure_reader_connection(conn: &Connection) -> StoreResult<()> {
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(|e| {
            StoreError::Backend(format!("failed to set SQLite reader busy_timeout: {e}"))
        })?;
    retry_on_sqlite_busy(|| conn.execute_batch("PRAGMA query_only = ON;")).map_err(|e| {
        StoreError::Backend(format!("failed to configure SQLite reader pragmas: {e}"))
    })?;
    Ok(())
}

pub(super) fn configure_writer_connection(conn: &mut Connection) -> StoreResult<()> {
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(|e| StoreError::Backend(format!("failed to set SQLite busy_timeout: {e}")))?;
    // Transitioning a fresh or legacy rollback-journal DB into WAL mode can return
    // SQLITE_BUSY/SQLITE_LOCKED immediately despite busy_timeout when concurrent openers
    // race to upgrade SHARED locks to EXCLUSIVE on the database header.
    retry_on_sqlite_busy(|| conn.execute_batch("PRAGMA journal_mode = WAL;")).map_err(|e| {
        StoreError::Backend(format!("failed to enable SQLite WAL journal_mode: {e}"))
    })?;
    // Use FULL rather than WAL's NORMAL so every committed transaction fsyncs the WAL before
    // returning, preserving acknowledged metadata across OS crashes and power loss to match
    // fsynced `LocalFsBlobStore` writes.
    retry_on_sqlite_busy(|| {
        conn.execute_batch(
            "PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;",
        )
    })
    .map_err(|e| StoreError::Backend(format!("failed to configure SQLite pragmas: {e}")))?;

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| StoreError::Backend(format!("failed to begin SQLite schema tx: {e}")))?;

    // Reject pre-split PoC databases before mutating any schema objects so legacy files are
    // neither partially migrated nor left in a half-upgraded state.
    let legacy_repos_exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'repos')",
            [],
            |row| row.get(0),
        )
        .map_err(|e| StoreError::Backend(format!("failed to inspect SQLite schema: {e}")))?;
    if legacy_repos_exists {
        return Err(StoreError::InvalidArgument(
            "detected incompatible pre-split PoC SQLite database (found legacy 'repos' table); \
             use a new --sqlite-path or remove the legacy database before starting jj-cc-server"
                .to_string(),
        ));
    }

    let commits_table_exists: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'commits')",
            [],
            |row| row.get(0),
        )
        .map_err(|e| StoreError::Backend(format!("failed to inspect SQLite schema: {e}")))?;
    if commits_table_exists {
        let has_proto_bytes: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('commits') WHERE name = 'proto_bytes')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| {
                StoreError::Backend(format!("failed to inspect SQLite commits columns: {e}"))
            })?;
        if !has_proto_bytes {
            return Err(StoreError::InvalidArgument(
                "detected incompatible pre-split PoC SQLite database ('commits' table lacks \
                 'proto_bytes' column); use a new --sqlite-path or remove the legacy database \
                 before starting jj-cc-server"
                    .to_string(),
            ));
        }
    }

    // Reject pre-split or incompatible `workspaces` objects before `CREATE TABLE IF NOT EXISTS`
    // leaves a stale schema intact (e.g. a shadowing view, a 3-column
    // `PRIMARY KEY(repo_id, user, workspace_name)` that would let `INSERT OR REPLACE` insert
    // duplicate rows for the same `(repo_id, workspace_name)` whenever `user` changes, or any
    // missing/nullable required column).
    let workspaces_obj_type: Option<String> = tx
        .query_row(
            "SELECT type FROM sqlite_master WHERE type IN ('table', 'view') AND LOWER(name) = 'workspaces' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| {
            StoreError::Backend(format!("failed to inspect SQLite workspaces table: {e}"))
        })?;
    if let Some(obj_type) = workspaces_obj_type {
        if !obj_type.eq_ignore_ascii_case("table") {
            return Err(StoreError::InvalidArgument(format!(
                "detected incompatible SQLite database ('workspaces' object has type '{obj_type}', \
                 expected table); use a new --sqlite-path or replace 'workspaces' before starting jj-cc-server"
            )));
        }

        let mut stmt = tx
            .prepare("SELECT name, \"notnull\", pk FROM pragma_table_info('workspaces')")
            .map_err(|e| {
                StoreError::Backend(format!("failed to inspect SQLite workspaces columns: {e}"))
            })?;
        let mut columns: HashMap<String, bool> = HashMap::new();
        let mut pk_cols: Vec<(i64, String)> = Vec::new();
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .map_err(|e| {
                StoreError::Backend(format!("failed to query SQLite workspaces columns: {e}"))
            })?;
        for row in rows {
            let (name, notnull, pk) = row.map_err(|e| {
                StoreError::Backend(format!("failed to read SQLite workspaces column info: {e}"))
            })?;
            let lower = name.to_ascii_lowercase();
            columns.insert(lower.clone(), notnull != 0);
            if pk > 0 {
                pk_cols.push((pk, lower));
            }
        }
        drop(stmt);

        pk_cols.sort_by_key(|(pk, _)| *pk);
        let pk_names: Vec<&str> = pk_cols.iter().map(|(_, name)| name.as_str()).collect();
        if pk_names != ["repo_id", "workspace_name"] {
            return Err(StoreError::InvalidArgument(format!(
                "detected incompatible SQLite database ('workspaces' table has PRIMARY KEY({}), \
                 expected PRIMARY KEY(repo_id, workspace_name)); use a new --sqlite-path or \
                 migrate 'workspaces' before starting jj-cc-server",
                pk_names.join(", ")
            )));
        }

        let mut missing_cols: Vec<&str> = Vec::new();
        let mut nullable_cols: Vec<&str> = Vec::new();
        for &col in WORKSPACES_REQUIRED_COLUMNS {
            match columns.get(col) {
                None => missing_cols.push(col),
                Some(false) => nullable_cols.push(col),
                Some(true) => {}
            }
        }
        if !missing_cols.is_empty() {
            return Err(StoreError::InvalidArgument(format!(
                "detected incompatible SQLite database ('workspaces' table lacks required column(s): {}); \
                 use a new --sqlite-path or migrate 'workspaces' to PRIMARY KEY(repo_id, workspace_name) \
                 with all required NOT NULL columns before starting jj-cc-server",
                missing_cols.join(", ")
            )));
        }
        if !nullable_cols.is_empty() {
            return Err(StoreError::InvalidArgument(format!(
                "detected incompatible SQLite database ('workspaces' table has nullable required column(s): {} must be NOT NULL); \
                 use a new --sqlite-path or migrate 'workspaces' before starting jj-cc-server",
                nullable_cols.join(", ")
            )));
        }
    }

    tx.execute_batch(SQLITE_SCHEMA)
        .map_err(|e| StoreError::Backend(format!("failed to initialize SQLite schema: {e}")))?;

    // Drop the removed project-wide ChangeId secondary index idempotently on existing DBs;
    // ResolveChangePrefix scopes resolution to reachable repository/visible-head commits.
    tx.execute_batch("DROP INDEX IF EXISTS idx_commits_change_id;")
        .map_err(|e| {
            StoreError::Backend(format!(
                "failed to drop legacy idx_commits_change_id index: {e}"
            ))
        })?;

    tx.commit()
        .map_err(|e| StoreError::Backend(format!("failed to commit SQLite schema tx: {e}")))?;
    Ok(())
}
