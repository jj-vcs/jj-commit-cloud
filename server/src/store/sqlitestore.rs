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

//! SQLite [`Store`] backend for local and single-node deployments.
//!
//! # Authority and Crash-Safety Ordering
//! `ensure_workspace_schema` validates that `workspaces` uses `PRIMARY KEY (repo_id, workspace_name)`
//! with required `user`, `commit_id`, `operation_id`, `tree_id`, and `NOT NULL` `proto_data`
//! columns, failing closed on legacy or incompatible schemas before serving reads or writes.
//! Workspace CAS writes hold the connection mutex across read-verify-upsert and return
//! `StoreError::CasConflict` on mismatch.

use async_trait::async_trait;
use cc_common::backend::*;
use cc_common::op_store::*;
use cc_common::workspace::WorkspaceState;
use prost::Message;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use super::{CommitId, Store, StoreError, StoreResult};

// Path to the SQLite database schema file relative to this source file.
pub const SQLITE_DATABASE_SCHEMA_PATH: &str = "../../db/schema_sqlite.sql";
// SQLite database schema definition embedded from the schema SQL file.
pub const SQLITE_DATABASE_SCHEMA: &str = include_str!("../../db/schema_sqlite.sql");

#[derive(Clone)]
pub struct SqliteStore {
    // Stored path to the SQLite database file on disk.
    // We use Option<PathBuf> because the store can either be backed by a real file on disk
    // (Some(path)), or running completely in RAM for fast unit testing (None).
    // Storing this path allows the server to know where its database file lives for diagnostics,
    // logging, and re-opening/reconnecting if the database connection drops or encounters an error.
    path: Option<std::path::PathBuf>,
    conn: Arc<Mutex<Connection>>,
}

// SqliteStore startup and constructor methods return Result<Self, Error>
// while the methods on the Store trait return StoreResult<T>. This will
// match the startup method return type for the rest of the storage methods.
impl SqliteStore {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, rusqlite::Error> {
        let path_buf = path.as_ref().to_path_buf();
        let conn = Connection::open(&path_buf)?;
        let store = Self {
            path: Some(path_buf),
            conn: Arc::new(Mutex::new(conn)),
        };
        store.init_tables()?;
        Ok(store)
    }

    pub fn in_memory() -> Result<Self, rusqlite::Error> {
        let conn = Connection::open_in_memory()?;
        let store = Self {
            path: None,
            conn: Arc::new(Mutex::new(conn)),
        };
        store.init_tables()?;
        Ok(store)
    }

    // Returns the path to the database file on disk, or None if running in memory.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    // Reconnects to the SQLite database using the stored path if the connection drops or fails.
    pub fn reconnect(&self) -> Result<(), rusqlite::Error> {
        let new_conn = match &self.path {
            Some(path) => Connection::open(path)?,
            None => Connection::open_in_memory()?,
        };
        new_conn.execute_batch(SQLITE_DATABASE_SCHEMA)?;
        Self::ensure_workspace_schema(&new_conn)?;
        let mut conn = self.conn.lock().unwrap();
        *conn = new_conn;
        Ok(())
    }

    #[cfg(test)]
    pub fn open_readonly<P: AsRef<Path>>(path: P) -> Result<Self, rusqlite::Error> {
        let path_buf = path.as_ref().to_path_buf();
        let conn =
            Connection::open_with_flags(&path_buf, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(Self {
            path: Some(path_buf),
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn init_tables(&self) -> Result<(), rusqlite::Error> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(SQLITE_DATABASE_SCHEMA)?;
        Self::ensure_workspace_schema(&conn)?;
        Ok(())
    }

    fn ensure_workspace_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
        const REQUIRED_COLUMNS: &[&str] =
            &["user", "commit_id", "operation_id", "tree_id", "proto_data"];

        let (columns, mut pk_cols) = {
            let mut stmt = conn.prepare("PRAGMA table_info(workspaces)")?;
            let mut rows = stmt.query([])?;
            let mut columns: std::collections::HashMap<String, bool> =
                std::collections::HashMap::new();
            let mut pk_cols: Vec<(i64, String)> = Vec::new();
            while let Some(row) = rows.next()? {
                let name: String = row.get(1)?;
                let not_null: i64 = row.get(3)?;
                let pk_ordinal: i64 = row.get(5)?;
                let lower = name.to_ascii_lowercase();
                columns.insert(lower.clone(), not_null != 0);
                if pk_ordinal > 0 {
                    pk_cols.push((pk_ordinal, lower));
                }
            }
            (columns, pk_cols)
        };
        pk_cols.sort_by_key(|(ordinal, _)| *ordinal);
        let pk_names: Vec<&str> = pk_cols.iter().map(|(_, name)| name.as_str()).collect();
        if pk_names != ["repo_id", "workspace_name"] {
            return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "incompatible SQLite 'workspaces' primary key ({}): expected PRIMARY KEY (repo_id, workspace_name); recreate or migrate the workspaces table before starting the server",
                        pk_names.join(", "),
                    ),
                ),
            )));
        }
        for col in REQUIRED_COLUMNS {
            let Some(&not_null) = columns.get(*col) else {
                return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "incompatible SQLite 'workspaces' schema: missing required '{col}' column; recreate or migrate the workspaces table before starting the server"
                        ),
                    ),
                )));
            };
            if *col == "proto_data" && !not_null {
                return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "incompatible SQLite 'workspaces' schema: 'proto_data' column must be NOT NULL; recreate or migrate the workspaces table before starting the server",
                    ),
                )));
            }
        }
        Ok(())
    }
}

#[derive(prost::Message)]
struct TreeEntryList {
    #[prost(message, repeated, tag = "1")]
    pub entries: Vec<TreeEntry>,
}

#[async_trait]
impl Store for SqliteStore {
    async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        let conn = self.conn.clone();
        let project_id = project_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT 1 FROM projects WHERE project_id = ?1")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            stmt.exists(params![project_id])
                .map_err(|e| StoreError::Read(e.to_string()))
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn register_project(&self, project_id: String, name: Option<String>) -> StoreResult<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT OR IGNORE INTO projects (project_id, name) VALUES (?1, ?2)",
                params![project_id, name],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn is_repo_registered(&self, repo_id: &str) -> StoreResult<bool> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT 1 FROM repos WHERE repo_id = ?1")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            stmt.exists(params![repo_id])
                .map_err(|e| StoreError::Read(e.to_string()))
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn register_repo(
        &self,
        repo_id: String,
        project_id: String,
        name: Option<String>,
    ) -> StoreResult<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap();
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| StoreError::Write(e.to_string()))?;
            let existing: Option<String> = tx
                .query_row(
                    "SELECT project_id FROM repos WHERE repo_id = ?1",
                    params![repo_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))?;
            if let Some(existing_project_id) = existing {
                if existing_project_id != project_id {
                    return Err(StoreError::AlreadyExists(format!(
                        "repository '{repo_id}' is already registered under project '{existing_project_id}', not '{project_id}'"
                    )));
                }
                return Ok(());
            }
            tx.execute(
                "INSERT OR IGNORE INTO projects (project_id) VALUES (?1)",
                params![project_id],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            tx.execute(
                "INSERT INTO repos (repo_id, project_id, name) VALUES (?1, ?2, ?3)",
                params![repo_id, project_id, name],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            tx.commit().map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT project_id FROM repos WHERE repo_id = ?1")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            stmt.query_row(params![repo_id], |row| row.get(0))
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<Option<Commit>> {
        let conn = self.conn.clone();
        let project_id = project_id.to_string();
        let commit_id = commit_id.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT data FROM commits WHERE project_id = ?1 AND commit_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let data: Option<Vec<u8>> = stmt
                .query_row(params![project_id, commit_id], |row| row.get(0))
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))?;
            match data {
                Some(bytes) => Ok(Some(
                    Commit::decode(bytes.as_slice())
                        .map_err(|e| StoreError::Decode(e.to_string()))?,
                )),
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn has_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<bool> {
        let conn = self.conn.clone();
        let project_id = project_id.to_string();
        let commit_id = commit_id.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT 1 FROM commits WHERE project_id = ?1 AND commit_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            stmt.exists(params![project_id, commit_id])
                .map_err(|e| StoreError::Read(e.to_string()))
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn list_project_commit_ids(&self, project_id: &str) -> StoreResult<Vec<CommitId>> {
        let conn = self.conn.clone();
        let project_id = project_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT commit_id FROM commits WHERE project_id = ?1")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let rows = stmt
                .query_map(params![project_id], |row| row.get(0))
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let mut commit_ids = Vec::new();
            for row in rows {
                commit_ids.push(row.map_err(|e| StoreError::Read(e.to_string()))?);
            }
            Ok(commit_ids)
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn put_commit(
        &self,
        project_id: String,
        commit_id: Vec<u8>,
        commit: Commit,
    ) -> StoreResult<()> {
        let conn = self.conn.clone();
        let mut buf = Vec::new();
        commit
            .encode(&mut buf)
            .map_err(|e| StoreError::Encode(e.to_string()))?;
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO commits (project_id, commit_id, data) VALUES (?1, ?2, ?3)",
                params![project_id, commit_id, buf],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        let conn = self.conn.clone();
        let project_id = project_id.to_string();
        let tree_id = tree_id.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT data FROM trees WHERE project_id = ?1 AND tree_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let data: Option<Vec<u8>> = stmt
                .query_row(params![project_id, tree_id], |row| row.get(0))
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))?;
            match data {
                Some(bytes) => {
                    let list = TreeEntryList::decode(bytes.as_slice())
                        .map_err(|e| StoreError::Decode(e.to_string()))?;
                    Ok(Some(list.entries))
                }
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        if tree_ids.is_empty() {
            return Ok(HashSet::new());
        }
        let conn = self.conn.clone();
        let project_id = project_id.to_string();
        let ids = tree_ids.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT 1 FROM trees WHERE project_id = ?1 AND tree_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let mut found = HashSet::with_capacity(ids.len());
            for id in ids {
                if stmt
                    .exists(params![&project_id, &id])
                    .map_err(|e| StoreError::Read(e.to_string()))?
                {
                    found.insert(id);
                }
            }
            Ok(found)
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn put_tree(
        &self,
        project_id: String,
        tree_id: Vec<u8>,
        entries: Vec<TreeEntry>,
    ) -> StoreResult<()> {
        let conn = self.conn.clone();
        let list = TreeEntryList { entries };
        let mut buf = Vec::new();
        list.encode(&mut buf)
            .map_err(|e| StoreError::Encode(e.to_string()))?;
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO trees (project_id, tree_id, data) VALUES (?1, ?2, ?3)",
                params![project_id, tree_id, buf],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_file(&self, project_id: &str, file_id: &[u8]) -> StoreResult<Option<Vec<u8>>> {
        let conn = self.conn.clone();
        let project_id = project_id.to_string();
        let file_id = file_id.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT data FROM files WHERE project_id = ?1 AND file_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            stmt.query_row(params![project_id, file_id], |row| row.get(0))
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn put_file(
        &self,
        project_id: String,
        file_id: Vec<u8>,
        content: Vec<u8>,
    ) -> StoreResult<()> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO files (project_id, file_id, data) VALUES (?1, ?2, ?3)",
                params![project_id, file_id, content],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        let op_id = op_id.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT data FROM operations WHERE repo_id = ?1 AND op_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let data: Option<Vec<u8>> = stmt
                .query_row(params![repo_id, op_id], |row| row.get(0))
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))?;
            match data {
                Some(bytes) => Ok(Some(
                    Operation::decode(bytes.as_slice())
                        .map_err(|e| StoreError::Decode(e.to_string()))?,
                )),
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn put_operation(
        &self,
        repo_id: String,
        op_id: Vec<u8>,
        op: Operation,
    ) -> StoreResult<()> {
        let conn = self.conn.clone();
        let mut buf = Vec::new();
        op.encode(&mut buf)
            .map_err(|e| StoreError::Encode(e.to_string()))?;
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO operations (repo_id, op_id, data) VALUES (?1, ?2, ?3)",
                params![repo_id, op_id, buf],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        let view_id = view_id.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT data FROM views WHERE repo_id = ?1 AND view_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let data: Option<Vec<u8>> = stmt
                .query_row(params![repo_id, view_id], |row| row.get(0))
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))?;
            match data {
                Some(bytes) => Ok(Some(
                    View::decode(bytes.as_slice())
                        .map_err(|e| StoreError::Decode(e.to_string()))?,
                )),
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn has_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<bool> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        let view_id = view_id.to_vec();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT 1 FROM views WHERE repo_id = ?1 AND view_id = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            stmt.exists(params![repo_id, view_id])
                .map_err(|e| StoreError::Read(e.to_string()))
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn put_view(&self, repo_id: String, view_id: Vec<u8>, view: View) -> StoreResult<()> {
        let conn = self.conn.clone();
        let mut buf = Vec::new();
        view.encode(&mut buf)
            .map_err(|e| StoreError::Encode(e.to_string()))?;
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO views (repo_id, view_id, data) VALUES (?1, ?2, ?3)",
                params![repo_id, view_id, buf],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<Vec<u8>>>> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT op_id FROM op_heads WHERE repo_id = ?1")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let rows = stmt
                .query_map(params![repo_id], |row| row.get(0))
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let mut heads = Vec::new();
            for r in rows {
                heads.push(r.map_err(|e| StoreError::Read(e.to_string()))?);
            }
            if heads.is_empty() {
                Ok(None)
            } else {
                Ok(Some(heads))
            }
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn update_op_heads_append_new_remove_old(
        &self,
        repo_id: String,
        ids_to_remove: &[Vec<u8>],
        id_to_add: Vec<u8>,
    ) -> StoreResult<Vec<Vec<u8>>> {
        let conn = self.conn.clone();
        let ids_to_remove = ids_to_remove.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap();
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| StoreError::Write(e.to_string()))?;

            let current_heads = {
                let mut stmt = tx
                    .prepare("SELECT op_id FROM op_heads WHERE repo_id = ?1")
                    .map_err(|e| StoreError::Read(e.to_string()))?;
                let rows = stmt
                    .query_map(params![repo_id], |row| row.get(0))
                    .map_err(|e| StoreError::Read(e.to_string()))?;
                let mut current_heads = Vec::new();
                for r in rows {
                    current_heads.push(r.map_err(|e| StoreError::Read(e.to_string()))?);
                }

                if current_heads.is_empty() {
                    current_heads.push(cc_common::ROOT_OPERATION_ID_BYTES.to_vec());
                }
                current_heads
            };

            if !ids_to_remove.is_empty() {
                for old in &ids_to_remove {
                    // A workspace joining an existing repo starts from the root op;
                    // let it fork and leave the merge to reconcile.
                    if old.as_slice() == cc_common::ROOT_OPERATION_ID_BYTES.as_slice() {
                        continue;
                    }
                    if !current_heads.contains(old) {
                        return Err(StoreError::CasConflict(format!(
                            "write race detected on stale old_op_head_ids: head {} no longer active in repo {}",
                            hex::encode(old),
                            repo_id
                        )));
                    }
                }
                for old in &ids_to_remove {
                    tx.execute(
                        "DELETE FROM op_heads WHERE repo_id = ?1 AND op_id = ?2",
                        params![repo_id, old],
                    )
                    .map_err(|e| StoreError::Write(e.to_string()))?;
                }
            }

            tx.execute(
                "INSERT OR REPLACE INTO op_heads (repo_id, op_id) VALUES (?1, ?2)",
                params![repo_id, id_to_add],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            tx.commit()
                .map_err(|e| StoreError::Write(e.to_string()))?;

            let mut stmt = conn
                .prepare("SELECT op_id FROM op_heads WHERE repo_id = ?1")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let rows = stmt
                .query_map(params![repo_id], |row| row.get(0))
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let mut heads = Vec::new();
            for r in rows {
                heads.push(r.map_err(|e| StoreError::Read(e.to_string()))?);
            }
            Ok(heads)
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn update_op_heads_compare_and_swap(
        &self,
        repo_id: String,
        expected_exact_heads: &[Vec<u8>],
        new_id: Vec<u8>,
    ) -> StoreResult<Vec<Vec<u8>>> {
        let conn = self.conn.clone();
        let expected_exact_heads = expected_exact_heads.to_vec();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap();
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| StoreError::Write(e.to_string()))?;

            let current_heads = {
                let mut stmt = tx
                    .prepare("SELECT op_id FROM op_heads WHERE repo_id = ?1")
                    .map_err(|e| StoreError::Read(e.to_string()))?;
                let rows = stmt
                    .query_map(params![repo_id], |row| row.get(0))
                    .map_err(|e| StoreError::Read(e.to_string()))?;
                let mut current_heads = Vec::new();
                for r in rows {
                    current_heads.push(r.map_err(|e| StoreError::Read(e.to_string()))?);
                }

                if current_heads.is_empty() {
                    current_heads.push(cc_common::ROOT_OPERATION_ID_BYTES.to_vec());
                }
                current_heads
            };

            let current_set: std::collections::HashSet<Vec<u8>> =
                current_heads.into_iter().collect();
            let expected_set: std::collections::HashSet<Vec<u8>> =
                expected_exact_heads.into_iter().collect();

            if current_set != expected_set {
                return Err(StoreError::CasConflict(format!(
                    "reconciliation CAS conflict for repo {repo_id}: expected heads {expected_set:?}, found {current_set:?}"
                )));
            }

            for old in &expected_set {
                tx.execute(
                    "DELETE FROM op_heads WHERE repo_id = ?1 AND op_id = ?2",
                    params![repo_id, old],
                )
                .map_err(|e| StoreError::Write(e.to_string()))?;
            }

            tx.execute(
                "INSERT OR REPLACE INTO op_heads (repo_id, op_id) VALUES (?1, ?2)",
                params![repo_id, new_id],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;

            tx.commit()
                .map_err(|e| StoreError::Write(e.to_string()))?;

            Ok(vec![new_id])
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        let workspace_name = workspace_name.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT user, proto_data FROM workspaces WHERE repo_id = ?1 AND workspace_name = ?2")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let res: Option<(String, Option<Vec<u8>>)> = stmt
                .query_row(params![repo_id, workspace_name], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .optional()
                .map_err(|e| StoreError::Read(e.to_string()))?;
            match res {
                Some((user, proto_data)) => Ok(Some(super::decode_workspace_row(
                    repo_id,
                    user,
                    workspace_name,
                    proto_data,
                )?)),
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    #[allow(deprecated)]
    async fn put_workspace_cas(
        &self,
        workspace: WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        let conn = self.conn.clone();
        let expected = expected_operation_id.map(|b| b.to_vec());
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap();
            let normalized = super::normalize_workspace_record(workspace);
            let proto_data = normalized.encode_to_vec();
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| StoreError::Write(e.to_string()))?;
            if expected.is_some() {
                let existing: Option<(String, Option<Vec<u8>>)> = tx
                    .query_row(
                        "SELECT user, proto_data FROM workspaces WHERE repo_id = ?1 AND workspace_name = ?2",
                        params![normalized.repo_id, normalized.workspace_name],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                    .map_err(|e| StoreError::Read(e.to_string()))?;
                let existing_ws = match existing {
                    Some((existing_user, data)) => Some(super::decode_workspace_row(
                        normalized.repo_id.clone(),
                        existing_user,
                        normalized.workspace_name.clone(),
                        data,
                    )?),
                    None => None,
                };
                super::verify_workspace_cas(existing_ws.as_ref(), &normalized, expected.as_deref())?;
                if existing_ws.as_ref() == Some(&normalized) {
                    return Ok(());
                }
            }
            tx.execute(
                "INSERT OR REPLACE INTO workspaces (repo_id, workspace_name, user, commit_id, operation_id, tree_id, proto_data) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    normalized.repo_id,
                    normalized.workspace_name,
                    normalized.user,
                    normalized.commit_id,
                    normalized.operation_id,
                    normalized.tree_id,
                    proto_data,
                ],
            )
            .map_err(|e| StoreError::Write(e.to_string()))?;
            tx.commit().map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        let workspace_name = workspace_name.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let count = conn
                .execute(
                    "DELETE FROM workspaces WHERE repo_id = ?1 AND workspace_name = ?2",
                    params![repo_id, workspace_name],
                )
                .map_err(|e| StoreError::Write(e.to_string()))?;
            Ok(count > 0)
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = conn
                .prepare("SELECT user, workspace_name, proto_data FROM workspaces WHERE repo_id = ?1 ORDER BY workspace_name ASC")
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let rows = stmt
                .query_map(params![repo_id], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<Vec<u8>>>(2)?,
                    ))
                })
                .map_err(|e| StoreError::Read(e.to_string()))?;
            let mut workspaces = Vec::new();
            for r in rows {
                let (user, workspace_name, proto_data) =
                    r.map_err(|e| StoreError::Read(e.to_string()))?;
                workspaces.push(super::decode_workspace_row(
                    repo_id.clone(),
                    user,
                    workspace_name,
                    proto_data,
                )?);
            }
            Ok(workspaces)
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }

    async fn list_workspaces_page(
        &self,
        repo_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        let conn = self.conn.clone();
        let repo_id = repo_id.to_string();
        let after = after_workspace_name.map(ToOwned::to_owned);
        let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap();
            let mut stmt = match &after {
                Some(_) => conn.prepare(
                    "SELECT user, workspace_name, proto_data \
                     FROM workspaces \
                     WHERE repo_id = ?1 AND workspace_name > ?2 \
                     ORDER BY workspace_name ASC \
                     LIMIT ?3",
                ),
                None => conn.prepare(
                    "SELECT user, workspace_name, proto_data \
                     FROM workspaces \
                     WHERE repo_id = ?1 \
                     ORDER BY workspace_name ASC \
                     LIMIT ?2",
                ),
            }
            .map_err(|e| StoreError::Read(e.to_string()))?;
            let mut rows = match &after {
                Some(after_ws) => stmt.query(params![repo_id, after_ws, fetch_limit]),
                None => stmt.query(params![repo_id, fetch_limit]),
            }
            .map_err(|e| StoreError::Read(e.to_string()))?;

            let mut workspaces = Vec::new();
            let mut response_bytes = 0usize;
            let mut has_more = false;
            while let Some(row) = rows.next().map_err(|e| StoreError::Read(e.to_string()))? {
                if workspaces.len() >= limit {
                    has_more = true;
                    break;
                }
                let user: String = row.get(0).map_err(|e| StoreError::Read(e.to_string()))?;
                let workspace_name: String =
                    row.get(1).map_err(|e| StoreError::Read(e.to_string()))?;
                let proto_data: Option<Vec<u8>> =
                    row.get(2).map_err(|e| StoreError::Read(e.to_string()))?;
                let ws =
                    super::decode_workspace_row(repo_id.clone(), user, workspace_name, proto_data)?;
                let entry_bytes = super::workspace_list_entry_bytes(&ws);
                if let Some(budget) = max_bytes
                    && !workspaces.is_empty()
                    && response_bytes.saturating_add(entry_bytes) > budget
                {
                    has_more = true;
                    break;
                }
                response_bytes = response_bytes.saturating_add(entry_bytes);
                workspaces.push(ws);
            }
            Ok((workspaces, has_more))
        })
        .await
        .map_err(|e| StoreError::Task(e.to_string()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn sample_commit() -> Commit {
        Commit {
            commit_id: vec![1, 2, 3],
            change_id: vec![4, 5, 6],
            parent_commit_ids: vec![vec![7, 8, 9]],
            root_tree_id: vec![vec![10, 11, 12]],
            description: "test commit description".to_string(),
            author: Some(Signature {
                name: "Author Name".to_string(),
                email: "author@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 123456789,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "Committer Name".to_string(),
                email: "committer@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 123456790,
                    tz_offset: 0,
                }),
            }),
            predecessors: vec![vec![13, 14, 15]],
            conflict_labels: vec!["label1".to_string()],
            secure_sig: None,
            raw_git_commit: vec![],
            external_ids: Default::default(),
        }
    }

    fn sample_tree_entries() -> Vec<TreeEntry> {
        vec![
            TreeEntry {
                name: "file1.txt".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: vec![1, 2, 3],
                        executable: false,
                        copy_id: vec![],
                        size_bytes: None,
                    })),
                }),
            },
            TreeEntry {
                name: "dir1".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::TreeId(vec![4, 5, 6])),
                }),
            },
        ]
    }

    fn sample_operation() -> Operation {
        Operation {
            view_id: vec![1, 2, 3],
            parents: vec![vec![4, 5, 6]],
            metadata: Some(OperationMetadata {
                start_time_millis: 1000,
                end_time_millis: 2000,
                description: "test operation".to_string(),
                is_snapshot: false,
                workspace_name: Some("default".to_string()),
                hostname: "localhost".to_string(),
                username: "user".to_string(),
                attributes: HashMap::new(),
            }),
            commit_predecessors: vec![],
            commit_predecessors_set: false,
        }
    }

    fn sample_view() -> View {
        let mut wc_commit_ids = HashMap::new();
        wc_commit_ids.insert("default".to_string(), vec![1, 2, 3]);

        let mut local_bookmarks = HashMap::new();
        local_bookmarks.insert(
            "main".to_string(),
            RefTarget {
                removes: vec![],
                adds: vec![RefTargetTerm {
                    commit_id: vec![4, 5, 6],
                }],
            },
        );

        let mut remote_bookmarks = HashMap::new();
        remote_bookmarks.insert(
            "origin/main".to_string(),
            RemoteRef {
                target: Some(RefTarget {
                    removes: vec![],
                    adds: vec![RefTargetTerm {
                        commit_id: vec![7, 8, 9],
                    }],
                }),
                is_tracked: true,
            },
        );

        View {
            head_ids: vec![vec![1, 2], vec![3, 4]],
            wc_commit_ids,
            local_bookmarks,
            remote_bookmarks,
        }
    }

    fn create_readonly_store() -> (tempfile::TempDir, SqliteStore) {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("readonly_test.db");
        // Create database and initialize schema tables
        let init_store = SqliteStore::open(&file_path).unwrap();
        drop(init_store);

        let readonly_store = SqliteStore::open_readonly(&file_path).unwrap();
        (temp_dir, readonly_store)
    }

    #[tokio::test]
    async fn test_sqlite_register_and_check_repo_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo".to_string();

        assert_eq!(store.is_repo_registered(&repo_id).await.unwrap(), false);
        store
            .register_repo(
                repo_id.clone(),
                "default".to_string(),
                Some("my-repo".to_string()),
            )
            .await
            .unwrap();
        assert_eq!(store.is_repo_registered(&repo_id).await.unwrap(), true);
        assert!(
            store
                .register_repo(repo_id.clone(), "default".to_string(), None)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn test_sqlite_put_and_read_file_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let file_id = vec![1, 2, 3, 4];
        let content = b"hello file content".to_vec();

        assert_eq!(store.get_file(&repo_id, &file_id).await.unwrap(), None);
        store
            .put_file(repo_id.clone(), file_id.clone(), content.clone())
            .await
            .unwrap();
        let read = store.get_file(&repo_id, &file_id).await.unwrap();
        assert_eq!(read, Some(content));
    }

    #[tokio::test]
    async fn test_sqlite_put_and_read_commit_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let commit = sample_commit();
        let commit_id = commit.commit_id.clone();

        assert_eq!(store.get_commit(&repo_id, &commit_id).await.unwrap(), None);
        store
            .put_commit(repo_id.clone(), commit_id.clone(), commit.clone())
            .await
            .unwrap();
        let read = store.get_commit(&repo_id, &commit_id).await.unwrap();
        assert_eq!(read, Some(commit));
    }

    #[tokio::test]
    async fn test_sqlite_put_and_read_tree_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let tree_entries = sample_tree_entries();
        let tree_id = vec![10, 20, 30];

        assert_eq!(store.get_tree(&repo_id, &tree_id).await.unwrap(), None);
        store
            .put_tree(repo_id.clone(), tree_id.clone(), tree_entries.clone())
            .await
            .unwrap();
        let read = store.get_tree(&repo_id, &tree_id).await.unwrap();
        assert_eq!(read, Some(tree_entries));
    }

    #[tokio::test]
    async fn test_sqlite_put_and_read_operation_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let op = sample_operation();
        let op_id = vec![40, 50, 60];

        assert_eq!(store.get_operation(&repo_id, &op_id).await.unwrap(), None);
        store
            .put_operation(repo_id.clone(), op_id.clone(), op.clone())
            .await
            .unwrap();
        let read = store.get_operation(&repo_id, &op_id).await.unwrap();
        assert_eq!(read, Some(op));
    }

    #[tokio::test]
    async fn test_sqlite_put_and_read_view_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let view = sample_view();
        let view_id = vec![70, 80, 90];

        assert_eq!(store.get_view(&repo_id, &view_id).await.unwrap(), None);
        store
            .put_view(repo_id.clone(), view_id.clone(), view.clone())
            .await
            .unwrap();
        let read = store.get_view(&repo_id, &view_id).await.unwrap();
        assert_eq!(read, Some(view));
    }

    #[tokio::test]
    async fn test_sqlite_put_and_read_op_heads_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        assert_eq!(store.get_op_heads(&repo_id).await.unwrap(), None);
        let head1 = vec![101];
        let heads = store
            .update_op_heads_append_new_remove_old(repo_id.clone(), &[], head1.clone())
            .await
            .unwrap();
        assert_eq!(heads, vec![head1.clone()]);
        assert_eq!(
            store.get_op_heads(&repo_id).await.unwrap(),
            Some(vec![head1.clone()])
        );

        let head2 = vec![102];
        let heads = store
            .update_op_heads_append_new_remove_old(repo_id.clone(), &[head1], head2.clone())
            .await
            .unwrap();
        assert_eq!(heads, vec![head2.clone()]);
        assert_eq!(
            store.get_op_heads(&repo_id).await.unwrap(),
            Some(vec![head2])
        );
    }

    #[tokio::test]
    async fn test_sqlite_compare_and_swap_op_heads_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo-exact".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let head1 = vec![201];
        let head2 = vec![202];
        store
            .update_op_heads_append_new_remove_old(repo_id.clone(), &[], head1.clone())
            .await
            .unwrap();
        store
            .update_op_heads_append_new_remove_old(repo_id.clone(), &[], head2.clone())
            .await
            .unwrap();

        let merged_head = vec![203];
        let res = store
            .update_op_heads_compare_and_swap(
                repo_id.clone(),
                &[head1.clone(), head2.clone()],
                merged_head.clone(),
            )
            .await
            .unwrap();
        assert_eq!(res, vec![merged_head.clone()]);
        assert_eq!(
            store.get_op_heads(&repo_id).await.unwrap(),
            Some(vec![merged_head])
        );
    }

    #[tokio::test]
    async fn test_sqlite_compare_and_swap_op_heads_fails_on_mismatch() {
        let store = SqliteStore::in_memory().unwrap();
        let repo_id = "test-repo-exact-mismatch".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let head1 = vec![201];
        let head2 = vec![202];
        let head3 = vec![203];
        store
            .update_op_heads_append_new_remove_old(repo_id.clone(), &[], head1.clone())
            .await
            .unwrap();
        store
            .update_op_heads_append_new_remove_old(repo_id.clone(), &[], head2.clone())
            .await
            .unwrap();
        store
            .update_op_heads_append_new_remove_old(repo_id.clone(), &[], head3.clone())
            .await
            .unwrap();

        // Attempt exact update expecting only [head1, head2] when head3 is also in DB
        let err = store
            .update_op_heads_compare_and_swap(
                repo_id.clone(),
                &[head1.clone(), head2.clone()],
                vec![204],
            )
            .await
            .unwrap_err();
        match &err {
            StoreError::CasConflict(_) => {}
            _ => panic!("expected StoreError::CasConflict, got {err:?}"),
        }
    }

    #[tokio::test]
    async fn test_sqlite_path_getter() {
        let mem_store = SqliteStore::in_memory().unwrap();
        assert_eq!(mem_store.path(), None);

        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("test.db");
        let file_store = SqliteStore::open(&file_path).unwrap();
        assert_eq!(file_store.path(), Some(file_path.as_path()));
    }

    #[tokio::test]
    async fn test_sqlite_reconnect_preserves_disk_data() {
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("reconnect_test.db");
        let store = SqliteStore::open(&file_path).unwrap();

        let repo_id = "test-reconnect-repo".to_string();
        store
            .register_repo(repo_id.clone(), "default".to_string(), None)
            .await
            .unwrap();

        let file_id = vec![10, 20, 30];
        let content = b"persisted content".to_vec();
        store
            .put_file(repo_id.clone(), file_id.clone(), content.clone())
            .await
            .unwrap();

        // Reconnect to the database using the stored path
        assert!(store.reconnect().is_ok());

        // Verify data is still readable after reconnection
        let read = store.get_file(&repo_id, &file_id).await.unwrap();
        assert_eq!(read, Some(content));
    }

    // Write error tests
    #[tokio::test]
    async fn test_sqlite_register_repo_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let err = store
            .register_repo("repo1".to_string(), "default".to_string(), None)
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    #[tokio::test]
    async fn test_sqlite_put_commit_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let err = store
            .put_commit("repo1".to_string(), vec![1u8], sample_commit())
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    #[tokio::test]
    async fn test_sqlite_put_tree_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let err = store
            .put_tree("repo1".to_string(), vec![1u8], sample_tree_entries())
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    #[tokio::test]
    async fn test_sqlite_put_file_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let err = store
            .put_file("repo1".to_string(), vec![1u8], b"data".to_vec())
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    #[tokio::test]
    async fn test_sqlite_put_operation_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let err = store
            .put_operation("repo1".to_string(), vec![1u8], sample_operation())
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    #[tokio::test]
    async fn test_sqlite_put_view_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let err = store
            .put_view("repo1".to_string(), vec![1u8], sample_view())
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    #[tokio::test]
    async fn test_sqlite_update_op_heads_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let err = store
            .update_op_heads_append_new_remove_old("repo1".to_string(), &[], vec![1u8])
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    #[tokio::test]
    async fn test_sqlite_compare_and_swap_op_heads_fails_on_readonly_store() {
        let (_dir, store) = create_readonly_store();
        let root_head = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let err = store
            .update_op_heads_compare_and_swap("repo1".to_string(), &[root_head], vec![1u8])
            .await
            .unwrap_err();
        match &err {
            StoreError::Write(msg) => {
                assert_eq!(msg, "attempt to write a readonly database");
            }
            _ => panic!("expected StoreError::Write, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage write error: attempt to write a readonly database"
        );
    }

    // Read error tests (missing tables)
    #[tokio::test]
    async fn test_sqlite_is_repo_registered_fails_on_missing_table() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("DROP TABLE repos", [])
            .unwrap();
        let err = store.is_repo_registered("r1").await.unwrap_err();
        match &err {
            StoreError::Read(msg) => {
                assert_eq!(msg, "no such table: repos");
            }
            _ => panic!("expected StoreError::Read, got {err:?}"),
        }
        assert_eq!(err.to_string(), "storage read error: no such table: repos");
    }

    #[tokio::test]
    async fn test_sqlite_get_commit_fails_on_missing_table() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("DROP TABLE commits", [])
            .unwrap();
        let err = store.get_commit("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Read(msg) => {
                assert_eq!(msg, "no such table: commits");
            }
            _ => panic!("expected StoreError::Read, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage read error: no such table: commits"
        );
    }

    #[tokio::test]
    async fn test_sqlite_get_tree_fails_on_missing_table() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("DROP TABLE trees", [])
            .unwrap();
        let err = store.get_tree("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Read(msg) => {
                assert_eq!(msg, "no such table: trees");
            }
            _ => panic!("expected StoreError::Read, got {err:?}"),
        }
        assert_eq!(err.to_string(), "storage read error: no such table: trees");
    }

    #[tokio::test]
    async fn test_sqlite_get_file_fails_on_missing_table() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("DROP TABLE files", [])
            .unwrap();
        let err = store.get_file("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Read(msg) => {
                assert_eq!(msg, "no such table: files");
            }
            _ => panic!("expected StoreError::Read, got {err:?}"),
        }
        assert_eq!(err.to_string(), "storage read error: no such table: files");
    }

    #[tokio::test]
    async fn test_sqlite_get_operation_fails_on_missing_table() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("DROP TABLE operations", [])
            .unwrap();
        let err = store.get_operation("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Read(msg) => {
                assert_eq!(msg, "no such table: operations");
            }
            _ => panic!("expected StoreError::Read, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage read error: no such table: operations"
        );
    }

    #[tokio::test]
    async fn test_sqlite_get_view_fails_on_missing_table() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("DROP TABLE views", [])
            .unwrap();
        let err = store.get_view("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Read(msg) => {
                assert_eq!(msg, "no such table: views");
            }
            _ => panic!("expected StoreError::Read, got {err:?}"),
        }
        assert_eq!(err.to_string(), "storage read error: no such table: views");
    }

    #[tokio::test]
    async fn test_sqlite_get_op_heads_fails_on_missing_table() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute("DROP TABLE op_heads", [])
            .unwrap();
        let err = store.get_op_heads("r1").await.unwrap_err();
        match &err {
            StoreError::Read(msg) => {
                assert_eq!(msg, "no such table: op_heads");
            }
            _ => panic!("expected StoreError::Read, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage read error: no such table: op_heads"
        );
    }

    // Decode error tests (corrupted data)
    #[tokio::test]
    async fn test_sqlite_get_commit_fails_on_corrupted_data() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO commits (project_id, commit_id, data) VALUES (?1, ?2, ?3)",
                params!["r1", vec![1u8], vec![0xFFu8, 0xFFu8, 0xFFu8, 0xFFu8]],
            )
            .unwrap();
        let err = store.get_commit("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Decode(msg) => {
                assert_eq!(msg, "failed to decode Protobuf message: invalid varint");
            }
            _ => panic!("expected StoreError::Decode, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "stored data is corrupt: failed to decode Protobuf message: invalid varint"
        );
    }

    #[tokio::test]
    async fn test_sqlite_get_tree_fails_on_corrupted_data() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO trees (project_id, tree_id, data) VALUES (?1, ?2, ?3)",
                params!["r1", vec![1u8], vec![0xFFu8, 0xFFu8, 0xFFu8, 0xFFu8]],
            )
            .unwrap();
        let err = store.get_tree("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Decode(msg) => {
                assert_eq!(msg, "failed to decode Protobuf message: invalid varint");
            }
            _ => panic!("expected StoreError::Decode, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "stored data is corrupt: failed to decode Protobuf message: invalid varint"
        );
    }

    #[tokio::test]
    async fn test_sqlite_get_operation_fails_on_corrupted_data() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO operations (repo_id, op_id, data) VALUES (?1, ?2, ?3)",
                params!["r1", vec![1u8], vec![0xFFu8, 0xFFu8, 0xFFu8, 0xFFu8]],
            )
            .unwrap();
        let err = store.get_operation("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Decode(msg) => {
                assert_eq!(msg, "failed to decode Protobuf message: invalid varint");
            }
            _ => panic!("expected StoreError::Decode, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "stored data is corrupt: failed to decode Protobuf message: invalid varint"
        );
    }

    #[tokio::test]
    async fn test_sqlite_get_view_fails_on_corrupted_data() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO views (repo_id, view_id, data) VALUES (?1, ?2, ?3)",
                params!["r1", vec![1u8], vec![0xFFu8, 0xFFu8, 0xFFu8, 0xFFu8]],
            )
            .unwrap();
        let err = store.get_view("r1", &[1]).await.unwrap_err();
        match &err {
            StoreError::Decode(msg) => {
                assert_eq!(msg, "failed to decode Protobuf message: invalid varint");
            }
            _ => panic!("expected StoreError::Decode, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "stored data is corrupt: failed to decode Protobuf message: invalid varint"
        );
    }

    // Encode error test
    #[test]
    fn test_sqlite_store_encode_error() {
        let err = StoreError::Encode("test protobuf encode error".to_string());
        match &err {
            StoreError::Encode(msg) => {
                assert_eq!(msg, "test protobuf encode error");
            }
            _ => panic!("expected StoreError::Encode, got {err:?}"),
        }
        assert_eq!(
            err.to_string(),
            "storage encode error: test protobuf encode error"
        );
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_sqlite_put_and_read_workspace_succeeds() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .register_project(
                "shared-proj".to_string(),
                Some("Shared Project".to_string()),
            )
            .await
            .unwrap();
        store
            .register_repo(
                "repo-1".to_string(),
                "shared-proj".to_string(),
                Some("Repo 1".to_string()),
            )
            .await
            .unwrap();

        let ws = WorkspaceState {
            repo_id: "repo-1".to_string(),
            user: "client_1@example.com".to_string(),
            workspace_name: "default".to_string(),
            commit_id: vec![1, 2, 3, 4],
            operation_id: vec![5, 6, 7, 8],
            tree_id: vec![9, 10, 11, 12],
            sparse_patterns: vec!["".to_string()],
            tree_ids: vec![vec![9, 10, 11, 12]],
            conflict_labels: Vec::new(),
            sparse_patterns_set: true,
        };

        store.put_workspace(ws.clone()).await.unwrap();

        let fetched = store
            .get_workspace("repo-1", "default")
            .await
            .unwrap()
            .expect("workspace should be found");
        assert_eq!(fetched.user, ws.user);
        assert_eq!(fetched.commit_id, ws.commit_id);
        assert_eq!(fetched.operation_id, ws.operation_id);
        assert_eq!(fetched.tree_id, ws.tree_id);

        // Updating the same workspace under a different user modifies the single row in place.
        let mut updated = ws.clone();
        updated.user = "agent-42".to_string();
        store.put_workspace(updated).await.unwrap();
        let refetched = store
            .get_workspace("repo-1", "default")
            .await
            .unwrap()
            .expect("workspace should still exist");
        assert_eq!(refetched.user, "agent-42");

        let all = store.list_workspaces("repo-1").await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].workspace_name, "default");
        assert_eq!(all[0].user, "agent-42");
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_sqlite_workspace_requires_valid_proto_data() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("strict_proto.db");
        let store = SqliteStore::open(&db_path).unwrap();
        store
            .register_repo("repo-strict".to_string(), "proj-strict".to_string(), None)
            .await
            .unwrap();

        // Schema enforces NOT NULL on proto_data at the SQLite constraint level.
        {
            let conn = store.conn.lock().unwrap();
            let null_insert_err = conn
                .execute(
                    "INSERT INTO workspaces (repo_id, workspace_name, user, commit_id, operation_id, tree_id, proto_data)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL)",
                    params![
                        "repo-strict",
                        "null-proto",
                        "alice",
                        vec![0x11u8; cc_common::COMMIT_ID_LENGTH],
                        vec![0x22u8; cc_common::OPERATION_ID_LENGTH],
                        vec![0x33u8; cc_common::EMPTY_TREE_ID_BYTES.len()],
                    ],
                )
                .expect_err("inserting NULL proto_data must violate NOT NULL constraint");
            assert!(
                null_insert_err.to_string().contains("NOT NULL")
                    && null_insert_err.to_string().contains("proto_data"),
                "unexpected NOT NULL error: {null_insert_err}"
            );

            // Empty or corrupt non-NULL proto_data rows fail closed with StoreError::Decode
            // instead of silently falling back to scalar columns.
            conn.execute(
                "INSERT INTO workspaces (repo_id, workspace_name, user, commit_id, operation_id, tree_id, proto_data)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    "repo-strict",
                    "empty-proto",
                    "alice",
                    vec![0x11u8; cc_common::COMMIT_ID_LENGTH],
                    vec![0x22u8; cc_common::OPERATION_ID_LENGTH],
                    vec![0x33u8; cc_common::EMPTY_TREE_ID_BYTES.len()],
                    Vec::<u8>::new(),
                ],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO workspaces (repo_id, workspace_name, user, commit_id, operation_id, tree_id, proto_data)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    "repo-strict",
                    "corrupt-proto",
                    "alice",
                    vec![0x11u8; cc_common::COMMIT_ID_LENGTH],
                    vec![0x22u8; cc_common::OPERATION_ID_LENGTH],
                    vec![0x33u8; cc_common::EMPTY_TREE_ID_BYTES.len()],
                    vec![0xFFu8, 0xFF, 0xFF, 0xFF],
                ],
            )
            .unwrap();
        }
        for bad_ws in ["empty-proto", "corrupt-proto"] {
            let err = store
                .get_workspace("repo-strict", bad_ws)
                .await
                .unwrap_err();
            assert!(
                matches!(err, StoreError::Decode(_)),
                "expected StoreError::Decode for {bad_ws}, got {err:?}"
            );
        }
        let list_err = store.list_workspaces("repo-strict").await.unwrap_err();
        assert!(
            matches!(list_err, StoreError::Decode(_)),
            "expected StoreError::Decode from list_workspaces, got {list_err:?}"
        );

        // Unconditional put_workspace populates valid proto_data and reads back cleanly.
        let valid_ws = WorkspaceState {
            repo_id: "repo-strict".to_string(),
            user: "alice".to_string(),
            workspace_name: "empty-proto".to_string(),
            commit_id: vec![0x11u8; cc_common::COMMIT_ID_LENGTH],
            operation_id: vec![0x22u8; cc_common::OPERATION_ID_LENGTH],
            tree_id: vec![0x33u8; cc_common::EMPTY_TREE_ID_BYTES.len()],
            sparse_patterns: vec!["src".to_string()],
            tree_ids: vec![vec![0x33u8; cc_common::EMPTY_TREE_ID_BYTES.len()]],
            conflict_labels: Vec::new(),
            sparse_patterns_set: true,
        };
        store.put_workspace(valid_ws.clone()).await.unwrap();
        let fetched = store
            .get_workspace("repo-strict", "empty-proto")
            .await
            .unwrap()
            .expect("rewritten workspace should decode from proto_data");
        assert_eq!(fetched, valid_ws);
    }

    #[test]
    fn test_sqlite_rejects_incompatible_workspace_schema() {
        // Legacy 3-column primary key (repo_id, user, workspace_name) must fail closed
        // without altering the table.
        let dir = tempfile::tempdir().unwrap();
        let legacy_pk_path = dir.path().join("legacy_three_col_pk.db");
        {
            let conn = Connection::open(&legacy_pk_path).unwrap();
            conn.execute_batch(
                "
                CREATE TABLE projects (project_id TEXT PRIMARY KEY, name TEXT);
                CREATE TABLE repos (repo_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, name TEXT);
                CREATE TABLE workspaces (
                    repo_id TEXT NOT NULL,
                    user TEXT NOT NULL,
                    workspace_name TEXT NOT NULL,
                    commit_id BLOB NOT NULL,
                    operation_id BLOB NOT NULL,
                    tree_id BLOB NOT NULL,
                    PRIMARY KEY (repo_id, user, workspace_name)
                );
                ",
            )
            .unwrap();
        }
        let err = match SqliteStore::open(&legacy_pk_path) {
            Ok(_) => panic!("opening a 3-column workspaces primary key database must fail"),
            Err(err) => err,
        };
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("repo_id, user, workspace_name")
                && err_msg.contains("PRIMARY KEY (repo_id, workspace_name)"),
            "unexpected error message: {err_msg}"
        );
        {
            let conn = Connection::open(&legacy_pk_path).unwrap();
            let mut stmt = conn.prepare("PRAGMA table_info(workspaces)").unwrap();
            let cols: Vec<String> = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(
                !cols.iter().any(|c| c.eq_ignore_ascii_case("proto_data")),
                "proto_data must not be added to an incompatible workspaces table: {cols:?}"
            );
        }

        // Reversed 2-column primary key (workspace_name, repo_id) must fail closed.
        let reversed_pk_path = dir.path().join("reversed_pk.db");
        {
            let conn = Connection::open(&reversed_pk_path).unwrap();
            conn.execute_batch(
                "
                CREATE TABLE workspaces (
                    repo_id TEXT NOT NULL,
                    workspace_name TEXT NOT NULL,
                    user TEXT NOT NULL,
                    commit_id BLOB NOT NULL,
                    operation_id BLOB NOT NULL,
                    tree_id BLOB NOT NULL,
                    proto_data BLOB NOT NULL,
                    PRIMARY KEY (workspace_name, repo_id)
                );
                ",
            )
            .unwrap();
        }
        let rev_err = match SqliteStore::open(&reversed_pk_path) {
            Ok(_) => panic!("opening a reversed workspaces primary key database must fail"),
            Err(err) => err,
        };
        assert!(
            rev_err.to_string().contains("workspace_name, repo_id"),
            "unexpected error message: {rev_err}"
        );

        // Missing any required non-PK column on an otherwise 2-column PK table must fail closed.
        let required_defs = [
            ("user", "user TEXT NOT NULL"),
            ("commit_id", "commit_id BLOB NOT NULL"),
            ("operation_id", "operation_id BLOB NOT NULL"),
            ("tree_id", "tree_id BLOB NOT NULL"),
        ];
        for (missing_name, _) in required_defs {
            let missing_col_path = dir.path().join(format!("missing_{missing_name}.db"));
            let other_cols = required_defs
                .iter()
                .filter(|(name, _)| *name != missing_name)
                .map(|(_, def)| *def)
                .collect::<Vec<_>>()
                .join(",\n                    ");
            {
                let conn = Connection::open(&missing_col_path).unwrap();
                conn.execute_batch(&format!(
                    "
                    CREATE TABLE workspaces (
                        repo_id TEXT NOT NULL,
                        workspace_name TEXT NOT NULL,
                        {other_cols},
                        proto_data BLOB NOT NULL,
                        PRIMARY KEY (repo_id, workspace_name)
                    );
                    "
                ))
                .unwrap();
            }
            let missing_col_err = match SqliteStore::open(&missing_col_path) {
                Ok(_) => {
                    panic!("opening a workspaces table without {missing_name} column must fail")
                }
                Err(err) => err,
            };
            assert!(
                missing_col_err
                    .to_string()
                    .contains(&format!("missing required '{missing_name}' column")),
                "unexpected error message for missing {missing_name}: {missing_col_err}"
            );
        }

        // Pre-proto_data 2-column PK table must fail closed without altering the table.
        let missing_proto_path = dir.path().join("missing_proto_data.db");
        {
            let conn = Connection::open(&missing_proto_path).unwrap();
            conn.execute_batch(
                "
                CREATE TABLE projects (project_id TEXT PRIMARY KEY, name TEXT);
                CREATE TABLE repos (repo_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, name TEXT);
                CREATE TABLE workspaces (
                    repo_id TEXT NOT NULL,
                    workspace_name TEXT NOT NULL,
                    user TEXT NOT NULL,
                    commit_id BLOB NOT NULL,
                    operation_id BLOB NOT NULL,
                    tree_id BLOB NOT NULL,
                    PRIMARY KEY (repo_id, workspace_name)
                );
                INSERT INTO projects (project_id) VALUES ('proj-legacy');
                INSERT INTO repos (repo_id, project_id) VALUES ('repo-legacy', 'proj-legacy');
                ",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO workspaces (repo_id, workspace_name, user, commit_id, operation_id, tree_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    "repo-legacy",
                    "legacy-ws",
                    "alice",
                    vec![0x11u8; cc_common::COMMIT_ID_LENGTH],
                    vec![0x22u8; cc_common::OPERATION_ID_LENGTH],
                    vec![0x33u8; cc_common::EMPTY_TREE_ID_BYTES.len()],
                ],
            )
            .unwrap();
        }
        let missing_proto_err = match SqliteStore::open(&missing_proto_path) {
            Ok(_) => panic!("opening a workspaces table without proto_data column must fail"),
            Err(err) => err,
        };
        assert!(
            missing_proto_err
                .to_string()
                .contains("missing required 'proto_data' column"),
            "unexpected error message: {missing_proto_err}"
        );
        {
            let conn = Connection::open(&missing_proto_path).unwrap();
            let mut stmt = conn.prepare("PRAGMA table_info(workspaces)").unwrap();
            let cols: Vec<String> = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(
                !cols.iter().any(|c| c.eq_ignore_ascii_case("proto_data")),
                "proto_data must not be added via ALTER TABLE: {cols:?}"
            );
        }

        // Nullable proto_data column must also fail closed so NULL rows cannot exist.
        let nullable_proto_path = dir.path().join("nullable_proto_data.db");
        {
            let conn = Connection::open(&nullable_proto_path).unwrap();
            conn.execute_batch(
                "
                CREATE TABLE workspaces (
                    repo_id TEXT NOT NULL,
                    workspace_name TEXT NOT NULL,
                    user TEXT NOT NULL,
                    commit_id BLOB NOT NULL,
                    operation_id BLOB NOT NULL,
                    tree_id BLOB NOT NULL,
                    proto_data BLOB,
                    PRIMARY KEY (repo_id, workspace_name)
                );
                ",
            )
            .unwrap();
        }
        let nullable_proto_err = match SqliteStore::open(&nullable_proto_path) {
            Ok(_) => panic!("opening a workspaces table with nullable proto_data must fail"),
            Err(err) => err,
        };
        assert!(
            nullable_proto_err
                .to_string()
                .contains("'proto_data' column must be NOT NULL"),
            "unexpected error message: {nullable_proto_err}"
        );
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_sqlite_list_workspaces_page_keyset_pagination() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .register_repo("repo-1".to_string(), "proj-1".to_string(), None)
            .await
            .unwrap();
        store
            .register_repo("repo-2".to_string(), "proj-1".to_string(), None)
            .await
            .unwrap();

        assert_eq!(
            store
                .list_workspaces_page("repo-1", None, 10, None)
                .await
                .unwrap(),
            (Vec::new(), false)
        );

        let make_ws = |repo_id: &str, user: &str, ws_name: &str| WorkspaceState {
            repo_id: repo_id.to_string(),
            user: user.to_string(),
            workspace_name: ws_name.to_string(),
            commit_id: cc_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: cc_common::ROOT_OPERATION_ID_BYTES.to_vec(),
            tree_id: cc_common::EMPTY_TREE_ID_BYTES.to_vec(),
            sparse_patterns: vec![String::new()],
            tree_ids: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns_set: true,
        };

        let fixtures = [
            ("repo-1", "bob", "ws-2"),
            ("repo-1", "alice", "z-ws"),
            ("repo-1", "alice", "a-ws"),
            ("repo-1", "bob", "ws-1"),
            ("repo-1", "", "default"),
            ("repo-1", "carol", "main"),
            ("repo-2", "alice", "isolated"),
        ];
        for (repo, user, ws) in fixtures {
            store.put_workspace(make_ws(repo, user, ws)).await.unwrap();
        }

        assert_eq!(
            store
                .list_workspaces_page("repo-1", None, 0, None)
                .await
                .unwrap(),
            (Vec::new(), false)
        );

        let (p1, has_more1) = store
            .list_workspaces_page("repo-1", None, 2, None)
            .await
            .unwrap();
        let keys1: Vec<(&str, &str)> = p1
            .iter()
            .map(|w| (w.user.as_str(), w.workspace_name.as_str()))
            .collect();
        assert_eq!(keys1, vec![("alice", "a-ws"), ("", "default")]);
        assert!(has_more1);

        let (p2, has_more2) = store
            .list_workspaces_page("repo-1", Some("default"), 2, None)
            .await
            .unwrap();
        let keys2: Vec<(&str, &str)> = p2
            .iter()
            .map(|w| (w.user.as_str(), w.workspace_name.as_str()))
            .collect();
        assert_eq!(keys2, vec![("carol", "main"), ("bob", "ws-1")]);
        assert!(has_more2);

        let (p3, has_more3) = store
            .list_workspaces_page("repo-1", Some("ws-1"), 5, None)
            .await
            .unwrap();
        let keys3: Vec<(&str, &str)> = p3
            .iter()
            .map(|w| (w.user.as_str(), w.workspace_name.as_str()))
            .collect();
        assert_eq!(keys3, vec![("bob", "ws-2"), ("alice", "z-ws")]);
        assert!(!has_more3);

        assert_eq!(
            store
                .list_workspaces_page("repo-1", Some("z-ws"), 5, None)
                .await
                .unwrap(),
            (Vec::new(), false)
        );
        assert_eq!(
            store
                .list_workspaces_page("repo-1", Some("zzz"), 5, None)
                .await
                .unwrap(),
            (Vec::new(), false)
        );

        let (after_gap, has_more_gap) = store
            .list_workspaces_page("repo-1", Some("n-deleted"), 2, None)
            .await
            .unwrap();
        let gap_keys: Vec<(&str, &str)> = after_gap
            .iter()
            .map(|w| (w.user.as_str(), w.workspace_name.as_str()))
            .collect();
        assert_eq!(gap_keys, vec![("bob", "ws-1"), ("bob", "ws-2")]);
        assert!(has_more_gap);

        // Tight byte budget always returns at least one record and sets has_more = true.
        let (single, has_more_budget) = store
            .list_workspaces_page("repo-1", None, 10, Some(1))
            .await
            .unwrap();
        assert_eq!(single.len(), 1);
        assert!(has_more_budget);

        // Verify SQLite uses a primary-key range seek for the workspace_name cursor predicate.
        let plan: String = {
            let conn = store.conn.lock().unwrap();
            let mut stmt = conn
                .prepare(
                    "EXPLAIN QUERY PLAN \
                     SELECT user, workspace_name, proto_data \
                     FROM workspaces \
                     WHERE repo_id = ?1 AND workspace_name > ?2 \
                     ORDER BY workspace_name ASC \
                     LIMIT ?3",
                )
                .unwrap();
            stmt.query_map(params!["repo-1", "default", 2i64], |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .join("\n")
        };
        assert!(
            plan.contains("SEARCH workspaces USING INDEX")
                && plan.contains("workspace_name>?")
                && !plan.contains("USE TEMP B-TREE"),
            "expected primary-key B-tree seek on (repo_id, workspace_name), got: {plan}"
        );
    }

    #[tokio::test]
    async fn test_sqlite_lightweight_existence_checks_avoid_decoding_payloads() {
        let store = SqliteStore::in_memory().unwrap();
        store
            .register_repo("repo-1".to_string(), "proj-1".to_string(), None)
            .await
            .unwrap();

        let c1 = vec![0x11; 20];
        let v1 = vec![0x22; 16];
        let t1 = vec![0x33; 20];
        let t2 = vec![0x44; 20];
        let t_missing = vec![0x55; 20];

        assert!(!store.has_commit("proj-1", &c1).await.unwrap());
        assert!(!store.has_view("repo-1", &v1).await.unwrap());
        assert!(
            store
                .find_existing_trees("proj-1", &[t1.clone(), t2.clone()])
                .await
                .unwrap()
                .is_empty()
        );

        // Insert raw rows (including undecodable bytes) to prove existence checks do not decode blobs.
        {
            let conn = store.conn.lock().unwrap();
            let invalid_proto = vec![0xFFu8, 0xFF, 0xFF, 0xFF];
            conn.execute(
                "INSERT INTO commits (project_id, commit_id, data) VALUES (?1, ?2, ?3)",
                params!["proj-1", &c1, &invalid_proto],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO views (repo_id, view_id, data) VALUES (?1, ?2, ?3)",
                params!["repo-1", &v1, &invalid_proto],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO trees (project_id, tree_id, data) VALUES (?1, ?2, ?3)",
                params!["proj-1", &t1, &invalid_proto],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO trees (project_id, tree_id, data) VALUES (?1, ?2, ?3)",
                params!["proj-1", &t2, &invalid_proto],
            )
            .unwrap();
        }

        assert!(store.has_commit("proj-1", &c1).await.unwrap());
        assert!(!store.has_commit("proj-other", &c1).await.unwrap());
        assert!(store.has_view("repo-1", &v1).await.unwrap());
        assert!(!store.has_view("repo-other", &v1).await.unwrap());
        let found = store
            .find_existing_trees("proj-1", &[t1.clone(), t_missing, t2.clone()])
            .await
            .unwrap();
        assert_eq!(found, HashSet::from([t1, t2]));
    }
}
