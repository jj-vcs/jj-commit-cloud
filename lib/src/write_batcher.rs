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

//! Synchronous in-process write buffer coalescing `jj_lib` transaction writes into
//! `WriteFiles` and `BatchWrite` RPCs.
//!
//! # Authority and Crash-Safety Ordering
//! Stages small files, symlinks, trees, commits, views, and operations in memory with
//! locally computed canonical digests and flushes them synchronously at publish barriers
//! (`update_op_heads`), query barriers (`get_op_heads`, prefix resolution), batch thresholds,
//! or CLI exit (`flush_all_write_batches`). Never defers writes asynchronously in the
//! background, preserving Milestone 1 write-before-publish durability.
//!
//! # Concurrency and Merge Invariants
//! Deduplicates repeated writes within a batch, serves read-your-writes lookups for staged
//! objects, serializes flushes off the short-lived state mutex, and falls back transparently
//! to legacy per-object RPCs when an older server returns `UNIMPLEMENTED`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use jj_server_common::backend::{
    BatchCommitItem, BatchPublishOperation, BatchSymlinkItem, BatchTreeItem, BatchWriteRequest,
    Commit, TreeEntry, WriteCommitRequest, WriteFileChunk, WriteFileItem, WriteFileRequest,
    WriteFilesRequest, WriteSymlinkRequest, WriteTreeRequest,
};
use jj_server_common::op_store::{
    Operation, PublishOperationRequest, UpdateOpHeadsRequest, View, WriteOperationRequest,
    WriteViewRequest,
};
use prost::Message as _;

use crate::util::{connect_backend_client, connect_op_store_client, run_async};

/// Maximum single-file size staged inline in `WriteBatcher` (1 MiB). Larger files bypass
/// batching and stream immediately through `WriteFileStream`.
pub const INLINE_BATCH_FILE_MAX_BYTES: usize = 1024 * 1024;

/// Proactive client-side file count flush threshold (below server's 1,000-file cap).
const CLIENT_MAX_BATCH_FILES: usize = 500;
/// Proactive client-side combined inline file byte flush threshold (below server's 16 MiB cap).
const CLIENT_MAX_BATCH_FILE_BYTES: usize = 8 * 1024 * 1024;
/// Proactive client-side total serialized batch byte cap across all staged object types
/// (files, symlinks, trees, and commits), well below the 64 MiB gRPC message cap.
const CLIENT_MAX_BATCH_TOTAL_BYTES: usize = 16 * 1024 * 1024;
/// Conservative upper bound on a single encoded `BatchWriteRequest` or `WriteFilesRequest`
/// (below 64 MiB gRPC cap); batches exceeding this fall back to per-object RPCs rather than
/// failing tonic encoding.
const MAX_BATCH_REQUEST_ENCODED_BYTES: usize = 56 * 1024 * 1024;
/// Proactive client-side total object flush threshold (below server's 2,000-object cap).
const CLIENT_MAX_BATCH_OBJECTS: usize = 1_000;
/// Bounded concurrency for legacy per-object fallback uploads.
const FALLBACK_CONCURRENCY: usize = 16;

fn estimate_file_bytes(path: &str, content: &[u8]) -> usize {
    content
        .len()
        .saturating_add(path.len())
        .saturating_add(jj_server_common::FILE_ID_LENGTH)
        .saturating_add(16)
}

fn estimate_symlink_bytes(path: &str, target: &str) -> usize {
    target
        .len()
        .saturating_add(path.len())
        .saturating_add(jj_server_common::SYMLINK_ID_LENGTH)
        .saturating_add(16)
}

fn estimate_tree_bytes(path: &str, entries: &[TreeEntry]) -> usize {
    entries.iter().fold(
        path.len()
            .saturating_add(jj_server_common::TREE_ID_LENGTH)
            .saturating_add(16),
        |acc, e| acc.saturating_add(e.encoded_len()).saturating_add(4),
    )
}

fn estimate_commit_bytes(commit: &Commit) -> usize {
    commit.encoded_len().saturating_add(16)
}

type BatcherKey = (String, String, String);

static WRITE_BATCHERS: LazyLock<Mutex<HashMap<BatcherKey, Arc<WriteBatcher>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Returns whether synchronous client-side write batching is enabled (default `true`,
/// disabled when `JJ_SERVER_BATCH_WRITES` is `0`, `false`, `no`, or `off`).
pub fn is_batch_writes_enabled() -> bool {
    match std::env::var("JJ_SERVER_BATCH_WRITES") {
        Ok(val) => !matches!(
            val.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
        Err(_) => true,
    }
}

/// Returns the shared [`WriteBatcher`] for `(server_url, project_id, repo_id)` so
/// `JjServerBackend`, `JjServerOpStore`, and `JjServerOpHeadsStore` loaded together
/// coalesce writes within each `jj_lib` transaction.
pub fn shared_write_batcher(
    server_url: &str,
    project_id: &str,
    repo_id: &str,
) -> Arc<WriteBatcher> {
    let normalized_url = server_url.trim().trim_end_matches('/').to_string();
    let key = (
        normalized_url.clone(),
        project_id.to_string(),
        repo_id.to_string(),
    );
    let mut map = WRITE_BATCHERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Arc::clone(
        map.entry(key)
            .or_insert_with(|| Arc::new(WriteBatcher::new(normalized_url, project_id, repo_id))),
    )
}

/// Looks up an already-registered shared [`WriteBatcher`] without inserting a new entry.
pub fn get_shared_write_batcher(
    server_url: &str,
    project_id: &str,
    repo_id: &str,
) -> Option<Arc<WriteBatcher>> {
    let normalized_url = server_url.trim().trim_end_matches('/').to_string();
    let key = (normalized_url, project_id.to_string(), repo_id.to_string());
    let map = WRITE_BATCHERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.get(&key).cloned()
}

#[cfg(test)]
pub(crate) fn remove_shared_write_batcher(server_url: &str, project_id: &str, repo_id: &str) {
    let normalized_url = server_url.trim().trim_end_matches('/').to_string();
    let key = (normalized_url, project_id.to_string(), repo_id.to_string());
    let mut map = WRITE_BATCHERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.remove(&key);
}

fn flush_matching_write_batches(
    predicate: impl Fn(&WriteBatcher) -> bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let batchers: Vec<Arc<WriteBatcher>> = {
        let map = WRITE_BATCHERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.values().cloned().collect()
    };
    let pending: Vec<Arc<WriteBatcher>> = batchers.into_iter().filter(|b| predicate(b)).collect();
    if pending.is_empty() {
        return Ok(());
    }
    run_async(move || async move {
        let mut first_err = None;
        for batcher in pending {
            if let Err(err) = batcher.flush_all().await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    })
}

/// Synchronously flushes any remaining staged writes across all registered batchers (for
/// example, unpublished operations created under `--no-integrate-operation`).
pub fn flush_all_write_batches() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    flush_matching_write_batches(|b| b.has_pending_writes())
}

/// Synchronously flushes registered batchers that hold staged operations whose flush has not
/// already failed (for example, an already-announced `--no-integrate-operation` snapshot
/// when a subsequent CLI step exits non-zero).
pub fn flush_all_staged_operations() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    flush_matching_write_batches(|b| b.has_staged_operations_to_flush())
}

#[derive(Clone)]
struct StagedFile {
    file_id: Vec<u8>,
    path: String,
    content: Bytes,
}

#[derive(Clone)]
struct StagedSymlink {
    symlink_id: Vec<u8>,
    path: String,
    target: String,
}

#[derive(Clone)]
struct StagedTree {
    tree_id: Vec<u8>,
    path: String,
    entries: Vec<TreeEntry>,
}

#[derive(Default)]
struct InFlightBatch {
    files: Vec<StagedFile>,
    files_by_id: HashMap<Vec<u8>, Bytes>,
    symlinks: Vec<StagedSymlink>,
    symlinks_by_id: HashMap<Vec<u8>, String>,
    trees: Vec<StagedTree>,
    trees_by_id: HashMap<Vec<u8>, Vec<TreeEntry>>,
    commits: Vec<Commit>,
    commits_by_id: HashMap<Vec<u8>, Commit>,
    views: Vec<(Vec<u8>, View)>,
    views_by_id: HashMap<Vec<u8>, View>,
    operations: Vec<(Vec<u8>, Operation)>,
    operations_by_id: HashMap<Vec<u8>, Operation>,
}

impl InFlightBatch {
    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.symlinks.is_empty()
            && self.trees.is_empty()
            && self.commits.is_empty()
            && self.views.is_empty()
            && self.operations.is_empty()
    }
}

#[derive(Default)]
struct BatchState {
    files: Vec<StagedFile>,
    files_by_id: HashMap<Vec<u8>, Bytes>,
    staged_file_bytes: usize,
    staged_total_bytes: usize,

    symlinks: Vec<StagedSymlink>,
    symlinks_by_id: HashMap<Vec<u8>, String>,

    trees: Vec<StagedTree>,
    trees_by_id: HashMap<Vec<u8>, Vec<TreeEntry>>,

    commits: Vec<Commit>,
    commits_by_id: HashMap<Vec<u8>, Commit>,

    views: Vec<(Vec<u8>, View)>,
    views_by_id: HashMap<Vec<u8>, View>,

    operations: Vec<(Vec<u8>, Operation)>,
    operations_by_id: HashMap<Vec<u8>, Operation>,

    in_flight: InFlightBatch,
    last_flush_failed: bool,
}

impl BatchState {
    fn total_objects(&self) -> usize {
        self.files.len() + self.symlinks.len() + self.trees.len() + self.commits.len()
    }

    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.symlinks.is_empty()
            && self.trees.is_empty()
            && self.commits.is_empty()
            && self.views.is_empty()
            && self.operations.is_empty()
            && self.in_flight.is_empty()
    }

    fn recompute_bytes(&mut self) {
        let mut file_bytes = 0usize;
        let mut total = 0usize;
        for f in &self.files {
            file_bytes = file_bytes.saturating_add(f.content.len());
            total = total.saturating_add(estimate_file_bytes(&f.path, &f.content));
        }
        for s in &self.symlinks {
            total = total.saturating_add(estimate_symlink_bytes(&s.path, &s.target));
        }
        for t in &self.trees {
            total = total.saturating_add(estimate_tree_bytes(&t.path, &t.entries));
        }
        for c in &self.commits {
            total = total.saturating_add(estimate_commit_bytes(c));
        }
        self.staged_file_bytes = file_bytes;
        self.staged_total_bytes = total;
    }

    fn begin_flush_files(&mut self) -> Vec<StagedFile> {
        debug_assert!(self.in_flight.is_empty());
        let files = std::mem::take(&mut self.files);
        let files_by_id = std::mem::take(&mut self.files_by_id);
        self.in_flight.files = files.clone();
        self.in_flight.files_by_id = files_by_id;
        self.recompute_bytes();
        files
    }

    fn begin_flush_objects(&mut self) -> DrainedObjects {
        debug_assert!(self.in_flight.is_empty());
        self.staged_file_bytes = 0;
        self.staged_total_bytes = 0;
        let files = std::mem::take(&mut self.files);
        let symlinks = std::mem::take(&mut self.symlinks);
        let trees = std::mem::take(&mut self.trees);
        let commits = std::mem::take(&mut self.commits);
        self.in_flight.files = files.clone();
        self.in_flight.files_by_id = std::mem::take(&mut self.files_by_id);
        self.in_flight.symlinks = symlinks.clone();
        self.in_flight.symlinks_by_id = std::mem::take(&mut self.symlinks_by_id);
        self.in_flight.trees = trees.clone();
        self.in_flight.trees_by_id = std::mem::take(&mut self.trees_by_id);
        self.in_flight.commits = commits.clone();
        self.in_flight.commits_by_id = std::mem::take(&mut self.commits_by_id);
        DrainedObjects {
            files,
            symlinks,
            trees,
            commits,
        }
    }

    fn begin_flush_all(
        &mut self,
    ) -> (
        DrainedObjects,
        Vec<(Vec<u8>, View)>,
        Vec<(Vec<u8>, Operation)>,
    ) {
        debug_assert!(self.in_flight.is_empty());
        let objects = self.begin_flush_objects();
        let views = std::mem::take(&mut self.views);
        let operations = std::mem::take(&mut self.operations);
        self.in_flight.views = views.clone();
        self.in_flight.views_by_id = std::mem::take(&mut self.views_by_id);
        self.in_flight.operations = operations.clone();
        self.in_flight.operations_by_id = std::mem::take(&mut self.operations_by_id);
        (objects, views, operations)
    }

    fn clear_in_flight(&mut self) {
        self.in_flight = InFlightBatch::default();
    }

    /// Drops permanently rejected in-flight payloads along with any staged layers that may
    /// depend on them, recomputing byte counters for any independent staged items that remain.
    fn drop_in_flight_and_dependents(&mut self) {
        let inflight = std::mem::take(&mut self.in_flight);
        let clear_trees = !inflight.files.is_empty()
            || !inflight.symlinks.is_empty()
            || !inflight.trees.is_empty();
        let clear_commits = clear_trees || !inflight.commits.is_empty();
        let clear_views = clear_commits;
        let clear_operations =
            clear_views || !inflight.views.is_empty() || !inflight.operations.is_empty();

        if clear_trees {
            self.trees.clear();
            self.trees_by_id.clear();
        }
        if clear_commits {
            self.commits.clear();
            self.commits_by_id.clear();
        }
        if clear_views {
            self.views.clear();
            self.views_by_id.clear();
        }
        if clear_operations {
            self.operations.clear();
            self.operations_by_id.clear();
        }
        self.recompute_bytes();
    }

    /// Restores failed in-flight items ahead of any items staged while the flush ran, keeping
    /// the original bottom-up and chronological order intact even if duplicate IDs were staged
    /// concurrently.
    fn restore_in_flight(&mut self) {
        let inflight = std::mem::take(&mut self.in_flight);
        if !inflight.files.is_empty() {
            let later = std::mem::take(&mut self.files);
            self.files_by_id.clear();
            self.staged_file_bytes = 0;
            for f in inflight.files.into_iter().chain(later) {
                if !self.files_by_id.contains_key(&f.file_id) {
                    self.staged_file_bytes = self.staged_file_bytes.saturating_add(f.content.len());
                    self.files_by_id
                        .insert(f.file_id.clone(), f.content.clone());
                    self.files.push(f);
                }
            }
        }
        if !inflight.symlinks.is_empty() {
            let later = std::mem::take(&mut self.symlinks);
            self.symlinks_by_id.clear();
            for s in inflight.symlinks.into_iter().chain(later) {
                if !self.symlinks_by_id.contains_key(&s.symlink_id) {
                    self.symlinks_by_id
                        .insert(s.symlink_id.clone(), s.target.clone());
                    self.symlinks.push(s);
                }
            }
        }
        if !inflight.trees.is_empty() {
            let later = std::mem::take(&mut self.trees);
            self.trees_by_id.clear();
            for t in inflight.trees.into_iter().chain(later) {
                if !self.trees_by_id.contains_key(&t.tree_id) {
                    self.trees_by_id
                        .insert(t.tree_id.clone(), t.entries.clone());
                    self.trees.push(t);
                }
            }
        }
        if !inflight.commits.is_empty() {
            let later = std::mem::take(&mut self.commits);
            self.commits_by_id.clear();
            for c in inflight.commits.into_iter().chain(later) {
                if let std::collections::hash_map::Entry::Vacant(e) =
                    self.commits_by_id.entry(c.commit_id.clone())
                {
                    e.insert(c.clone());
                    self.commits.push(c);
                }
            }
        }
        if !inflight.views.is_empty() {
            let later = std::mem::take(&mut self.views);
            self.views_by_id.clear();
            for (vid, v) in inflight.views.into_iter().chain(later) {
                if !self.views_by_id.contains_key(&vid) {
                    self.views_by_id.insert(vid.clone(), v.clone());
                    self.views.push((vid, v));
                }
            }
        }
        if !inflight.operations.is_empty() {
            let later = std::mem::take(&mut self.operations);
            self.operations_by_id.clear();
            for (oid, o) in inflight.operations.into_iter().chain(later) {
                if !self.operations_by_id.contains_key(&oid) {
                    self.operations_by_id.insert(oid.clone(), o.clone());
                    self.operations.push((oid, o));
                }
            }
        }
        self.recompute_bytes();
    }
}

struct DrainedObjects {
    files: Vec<StagedFile>,
    symlinks: Vec<StagedSymlink>,
    trees: Vec<StagedTree>,
    commits: Vec<Commit>,
}

impl DrainedObjects {
    fn is_empty(&self) -> bool {
        self.files.is_empty()
            && self.symlinks.is_empty()
            && self.trees.is_empty()
            && self.commits.is_empty()
    }
}

/// Flush action triggered after staging a file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlushKind {
    None,
    Files,
    Objects,
}

struct InFlightGuard<'a> {
    batcher: &'a WriteBatcher,
    armed: bool,
}

impl<'a> InFlightGuard<'a> {
    fn new(batcher: &'a WriteBatcher) -> Self {
        Self {
            batcher,
            armed: true,
        }
    }

    fn finish<T>(
        mut self,
        res: Result<T, Box<dyn std::error::Error + Send + Sync>>,
        best_effort: bool,
    ) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
        let res = self.batcher.finish_flush_result(res, best_effort);
        self.armed = false;
        res
    }
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self
                .batcher
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.in_flight.is_empty() {
                state.restore_in_flight();
            }
        }
    }
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn run_on_shared_runtime<Fut, T>(
    fut: Fut,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>>
where
    Fut: std::future::Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>
        + Send
        + 'static,
    T: Send + 'static,
{
    if crate::util::is_on_shared_runtime() {
        fut.await
    } else {
        let mut handle = AbortOnDrop(crate::util::spawn_on_shared_runtime(fut));
        (&mut handle.0)
            .await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                format!("Tokio client task join error: {e}").into()
            })?
    }
}

#[derive(Debug)]
pub struct WriteBatcher {
    server_url: String,
    project_id: String,
    repo_id: String,
    max_batch_total_bytes: usize,
    max_request_encoded_bytes: usize,
    state: Mutex<BatchState>,
    flush_lock: tokio::sync::Mutex<()>,
    batch_write_supported: AtomicBool,
    write_files_supported: AtomicBool,
    publish_op_supported: AtomicBool,
    prefer_unary_write_file: AtomicBool,
}

impl std::fmt::Debug for BatchState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BatchState")
            .field("files", &self.files.len())
            .field("symlinks", &self.symlinks.len())
            .field("trees", &self.trees.len())
            .field("commits", &self.commits.len())
            .field("views", &self.views.len())
            .field("operations", &self.operations.len())
            .finish()
    }
}

impl WriteBatcher {
    pub fn new(
        server_url: impl Into<String>,
        project_id: impl Into<String>,
        repo_id: impl Into<String>,
    ) -> Self {
        Self {
            server_url: server_url.into(),
            project_id: project_id.into(),
            repo_id: repo_id.into(),
            max_batch_total_bytes: CLIENT_MAX_BATCH_TOTAL_BYTES,
            max_request_encoded_bytes: MAX_BATCH_REQUEST_ENCODED_BYTES,
            state: Mutex::new(BatchState::default()),
            flush_lock: tokio::sync::Mutex::new(()),
            batch_write_supported: AtomicBool::new(true),
            write_files_supported: AtomicBool::new(true),
            publish_op_supported: AtomicBool::new(true),
            prefer_unary_write_file: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    fn with_max_batch_total_bytes(mut self, bytes: usize) -> Self {
        self.max_batch_total_bytes = bytes;
        self
    }

    #[cfg(test)]
    fn with_max_request_encoded_bytes(mut self, bytes: usize) -> Self {
        self.max_request_encoded_bytes = bytes;
        self
    }

    #[cfg(test)]
    pub(crate) fn has_in_flight_writes(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !state.in_flight.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn staged_file_count(&self) -> usize {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.files.len()
    }

    #[cfg(test)]
    pub(crate) fn is_flush_lock_free(&self) -> bool {
        self.flush_lock.try_lock().is_ok()
    }

    fn would_exceed_total_bytes(&self, additional_bytes: usize) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.total_objects() > 0
            && state.staged_total_bytes.saturating_add(additional_bytes)
                > self.max_batch_total_bytes
    }

    pub fn has_pending_writes(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !state.is_empty()
    }

    pub fn has_staged_operations_to_flush(&self) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !state.last_flush_failed
            && (!state.operations.is_empty() || !state.in_flight.operations.is_empty())
    }

    pub fn stage_file(&self, file_id: Vec<u8>, path: String, content: Bytes) -> FlushKind {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.files_by_id.contains_key(&file_id) {
            let est = estimate_file_bytes(&path, &content);
            state.staged_file_bytes = state.staged_file_bytes.saturating_add(content.len());
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state.files_by_id.insert(file_id.clone(), content.clone());
            state.files.push(StagedFile {
                file_id,
                path,
                content,
            });
        }
        if state.total_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.staged_total_bytes >= self.max_batch_total_bytes
        {
            FlushKind::Objects
        } else if state.files.len() >= CLIENT_MAX_BATCH_FILES
            || state.staged_file_bytes >= CLIENT_MAX_BATCH_FILE_BYTES
        {
            FlushKind::Files
        } else {
            FlushKind::None
        }
    }

    pub async fn stage_file_or_flush(
        self: &Arc<Self>,
        file_id: Vec<u8>,
        path: String,
        content: Bytes,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let est = estimate_file_bytes(&path, &content);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        match self.stage_file(file_id, path, content) {
            FlushKind::None => {}
            FlushKind::Files => self.flush_files().await?,
            FlushKind::Objects => self.flush_objects().await?,
        }
        Ok(())
    }

    pub fn stage_symlink(&self, symlink_id: Vec<u8>, path: String, target: String) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.symlinks_by_id.contains_key(&symlink_id) {
            let est = estimate_symlink_bytes(&path, &target);
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state
                .symlinks_by_id
                .insert(symlink_id.clone(), target.clone());
            state.symlinks.push(StagedSymlink {
                symlink_id,
                path,
                target,
            });
        }
        state.total_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.staged_total_bytes >= self.max_batch_total_bytes
    }

    pub async fn stage_symlink_or_flush(
        self: &Arc<Self>,
        symlink_id: Vec<u8>,
        path: String,
        target: String,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let est = estimate_symlink_bytes(&path, &target);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        if self.stage_symlink(symlink_id, path, target) {
            self.flush_objects().await?;
        }
        Ok(())
    }

    pub fn stage_tree(&self, tree_id: Vec<u8>, path: String, entries: Vec<TreeEntry>) -> bool {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.trees_by_id.contains_key(&tree_id) {
            let est = estimate_tree_bytes(&path, &entries);
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state.trees_by_id.insert(tree_id.clone(), entries.clone());
            state.trees.push(StagedTree {
                tree_id,
                path,
                entries,
            });
        }
        state.total_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.staged_total_bytes >= self.max_batch_total_bytes
    }

    pub async fn stage_tree_or_flush(
        self: &Arc<Self>,
        tree_id: Vec<u8>,
        path: String,
        entries: Vec<TreeEntry>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let est = estimate_tree_bytes(&path, &entries);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        if self.stage_tree(tree_id, path, entries) {
            self.flush_objects().await?;
        }
        Ok(())
    }

    pub fn stage_commit(&self, commit_id: Vec<u8>, mut commit: Commit) -> bool {
        commit.commit_id = commit_id.clone();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let std::collections::hash_map::Entry::Vacant(e) = state.commits_by_id.entry(commit_id) {
            let est = estimate_commit_bytes(&commit);
            e.insert(commit.clone());
            state.staged_total_bytes = state.staged_total_bytes.saturating_add(est);
            state.commits.push(commit);
        }
        state.total_objects() >= CLIENT_MAX_BATCH_OBJECTS
            || state.staged_total_bytes >= self.max_batch_total_bytes
    }

    pub async fn stage_commit_or_flush(
        self: &Arc<Self>,
        commit_id: Vec<u8>,
        mut commit: Commit,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        commit.commit_id = commit_id.clone();
        let est = estimate_commit_bytes(&commit);
        if self.would_exceed_total_bytes(est) {
            self.flush_objects().await?;
        }
        if self.stage_commit(commit_id, commit) {
            self.flush_objects().await?;
        }
        Ok(())
    }

    pub fn stage_view(&self, view_id: Vec<u8>, view: View) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.views_by_id.contains_key(&view_id) {
            state.views_by_id.insert(view_id.clone(), view.clone());
            state.views.push((view_id, view));
        }
    }

    pub fn stage_operation(&self, op_id: Vec<u8>, op: Operation) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.operations_by_id.contains_key(&op_id) {
            state.last_flush_failed = false;
            state.operations_by_id.insert(op_id.clone(), op.clone());
            state.operations.push((op_id, op));
        }
    }

    pub fn get_staged_file(&self, file_id: &[u8]) -> Option<Bytes> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .files_by_id
            .get(file_id)
            .or_else(|| state.in_flight.files_by_id.get(file_id))
            .cloned()
    }

    pub fn get_staged_symlink(&self, symlink_id: &[u8]) -> Option<String> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .symlinks_by_id
            .get(symlink_id)
            .or_else(|| state.in_flight.symlinks_by_id.get(symlink_id))
            .cloned()
    }

    pub fn get_staged_tree(&self, tree_id: &[u8]) -> Option<Vec<TreeEntry>> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .trees_by_id
            .get(tree_id)
            .or_else(|| state.in_flight.trees_by_id.get(tree_id))
            .cloned()
    }

    pub fn get_staged_commit(&self, commit_id: &[u8]) -> Option<Commit> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .commits_by_id
            .get(commit_id)
            .or_else(|| state.in_flight.commits_by_id.get(commit_id))
            .cloned()
    }

    pub fn get_staged_view(&self, view_id: &[u8]) -> Option<View> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .views_by_id
            .get(view_id)
            .or_else(|| state.in_flight.views_by_id.get(view_id))
            .cloned()
    }

    pub fn get_staged_operation(&self, op_id: &[u8]) -> Option<Operation> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .operations_by_id
            .get(op_id)
            .or_else(|| state.in_flight.operations_by_id.get(op_id))
            .cloned()
    }

    fn finish_flush_result<T>(
        &self,
        res: Result<T, Box<dyn std::error::Error + Send + Sync>>,
        best_effort: bool,
    ) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &res {
            Ok(_) => {
                state.last_flush_failed = false;
                state.clear_in_flight();
            }
            Err(_) if best_effort => {
                // Best-effort flushes (such as workspace sync before `UpdateWorkspace`) restore
                // staged writes without setting `last_flush_failed`, so an authoritative flush
                // (`update_op_heads`, `flush_all_write_batches`, or `flush_all_staged_operations`)
                // still surfaces errors or persists announced operations.
                state.restore_in_flight();
            }
            Err(err) if is_permanent_rejection(err.as_ref()) => {
                // Drop permanently rejected payloads and any staged layers that may depend on
                // them so they never poison subsequent operations in long-lived callers.
                state.last_flush_failed = true;
                state.drop_in_flight_and_dependents();
            }
            Err(_) => {
                state.last_flush_failed = true;
                state.restore_in_flight();
            }
        }
        res
    }

    /// Synchronously flushes staged files via `WriteFiles` (falling back to per-file RPCs on
    /// `UNIMPLEMENTED`).
    pub async fn flush_files(
        self: &Arc<Self>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let _guard = this.flush_lock.lock().await;
            let files = {
                let mut state = this
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.begin_flush_files()
            };
            if files.is_empty() {
                return Ok(());
            }
            let in_flight_guard = InFlightGuard::new(&this);
            let res = this.send_files_chunked(files).await;
            in_flight_guard.finish(res, false)
        })
        .await
    }

    /// Synchronously flushes staged backend objects (files, symlinks, trees, commits) without
    /// publishing views or operation heads.
    pub async fn flush_objects(
        self: &Arc<Self>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let _guard = this.flush_lock.lock().await;
            let objects = {
                let mut state = this
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.begin_flush_objects()
            };
            if objects.is_empty() {
                return Ok(());
            }
            let in_flight_guard = InFlightGuard::new(&this);
            let res = this
                .send_objects_and_optional_publish(objects, None, None)
                .await;
            in_flight_guard.finish(res, false)
        })
        .await
    }

    /// Synchronously flushes all staged objects, views, and unpublished operations.
    pub async fn flush_all(
        self: &Arc<Self>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.flush_all_inner(None).await
    }

    /// Best-effort synchronous flush of all staged objects, views, and unpublished operations
    /// within `timeout`, restoring staged items on any error (including permanent rejections)
    /// without marking `last_flush_failed` and releasing `flush_lock` when done.
    pub async fn flush_all_with_timeout(
        self: &Arc<Self>,
        timeout: Duration,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.flush_all_inner(Some((timeout, None))).await
    }

    /// Best-effort synchronous flush bounded by an existing `deadline` (using `timeout` in
    /// timeout error messages).
    pub(crate) async fn flush_all_with_deadline(
        self: &Arc<Self>,
        deadline: tokio::time::Instant,
        timeout: Duration,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.flush_all_inner(Some((timeout, Some(deadline)))).await
    }

    async fn flush_all_inner(
        self: &Arc<Self>,
        timeout: Option<(Duration, Option<tokio::time::Instant>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let best_effort = timeout.is_some();
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let deadline =
                timeout.map(|(d, dl)| (d, dl.unwrap_or_else(|| tokio::time::Instant::now() + d)));
            let _guard = match deadline {
                Some((d, dl)) => tokio::time::timeout_at(dl, this.flush_lock.lock())
                    .await
                    .map_err(|_| {
                        Box::<dyn std::error::Error + Send + Sync>::from(format!(
                            "WriteBatcher flush timed out after {d:?}"
                        ))
                    })?,
                None => this.flush_lock.lock().await,
            };
            let (objects, views, operations) = {
                let mut state = this
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.begin_flush_all()
            };
            if objects.is_empty() && views.is_empty() && operations.is_empty() {
                return Ok(());
            }
            let in_flight_guard = InFlightGuard::new(&this);
            let flush_fut = async {
                if !objects.is_empty() {
                    this.send_objects_and_optional_publish(objects, None, None)
                        .await?;
                }
                if !views.is_empty() || !operations.is_empty() {
                    let mut op_client = connect_op_store_client(this.server_url.clone()).await?;
                    for (expected_view_id, view) in views {
                        let returned = op_client
                            .write_view(WriteViewRequest {
                                repo_id: this.repo_id.clone(),
                                view: Some(view),
                            })
                            .await?
                            .into_inner()
                            .view_id;
                        verify_object_id("WriteView", &returned, &expected_view_id)?;
                    }
                    for (expected_op_id, op) in operations {
                        let returned = op_client
                            .write_operation(WriteOperationRequest {
                                repo_id: this.repo_id.clone(),
                                operation: Some(op),
                            })
                            .await?
                            .into_inner()
                            .operation_id;
                        verify_object_id("WriteOperation", &returned, &expected_op_id)?;
                    }
                }
                Ok(())
            };
            let res = match deadline {
                Some((d, dl)) => match tokio::time::timeout_at(dl, flush_fut).await {
                    Ok(inner) => inner,
                    Err(_) => Err(Box::<dyn std::error::Error + Send + Sync>::from(format!(
                        "WriteBatcher flush timed out after {d:?}"
                    ))),
                },
                None => flush_fut.await,
            };
            in_flight_guard.finish(res, best_effort)
        })
        .await
    }

    /// Synchronously flushes all staged objects, views, and operations and publishes
    /// `new_op_head_id` in one `BatchWrite` RPC when possible, falling back to `PublishOperation`
    /// and legacy per-object RPCs when older servers return `UNIMPLEMENTED`.
    pub async fn flush_and_publish(
        self: &Arc<Self>,
        old_op_head_ids: Vec<Vec<u8>>,
        new_op_head_id: Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let this = Arc::clone(self);
        run_on_shared_runtime(async move {
            let _guard = this.flush_lock.lock().await;
            let (objects, mut views, mut operations) = {
                let mut state = this
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.begin_flush_all()
            };
            let in_flight_guard = InFlightGuard::new(&this);

            let res = async {
                // Check if the published operation and its view are both staged with no later ops.
                let target_op_pos = operations.iter().position(|(id, _)| *id == new_op_head_id);
                if let Some(op_idx) = target_op_pos
                    && op_idx + 1 == operations.len()
                {
                    let (expected_op_id, target_op) = operations.remove(op_idx);
                    if let Some(view_idx) =
                        views.iter().position(|(vid, _)| *vid == target_op.view_id)
                    {
                        let shared_with_earlier_op = operations
                            .iter()
                            .any(|(_, o)| o.view_id == target_op.view_id);
                        let (expected_view_id, target_view) = if shared_with_earlier_op {
                            views[view_idx].clone()
                        } else {
                            views.remove(view_idx)
                        };
                        // Flush any earlier unpublished views/ops before the published op.
                        if !views.is_empty() || !operations.is_empty() {
                            if !objects.is_empty() {
                                this.send_objects_and_optional_publish(objects, None, None)
                                    .await?;
                            }
                            let mut op_client =
                                connect_op_store_client(this.server_url.clone()).await?;
                            for (expected_vid, v) in views {
                                let returned = op_client
                                    .write_view(WriteViewRequest {
                                        repo_id: this.repo_id.clone(),
                                        view: Some(v),
                                    })
                                    .await?
                                    .into_inner()
                                    .view_id;
                                verify_object_id("WriteView", &returned, &expected_vid)?;
                            }
                            for (expected_oid, o) in operations {
                                let returned = op_client
                                    .write_operation(WriteOperationRequest {
                                        repo_id: this.repo_id.clone(),
                                        operation: Some(o),
                                    })
                                    .await?
                                    .into_inner()
                                    .operation_id;
                                verify_object_id("WriteOperation", &returned, &expected_oid)?;
                            }
                            return this
                                .publish_op_with_fallback(
                                    target_view,
                                    target_op,
                                    old_op_head_ids,
                                    (&expected_view_id, &expected_op_id),
                                )
                                .await;
                        }

                        let publish = BatchPublishOperation {
                            repo_id: this.repo_id.clone(),
                            view: Some(target_view),
                            operation: Some(target_op),
                            old_op_head_ids,
                        };
                        return this
                            .send_objects_and_optional_publish(
                                objects,
                                Some(publish),
                                Some((expected_view_id, expected_op_id)),
                            )
                            .await;
                    }
                    operations.push((expected_op_id, target_op));
                }

                // General fallback: flush staged objects, views, and operations, then UpdateOpHeads.
                if !objects.is_empty() {
                    this.send_objects_and_optional_publish(objects, None, None)
                        .await?;
                }
                let mut op_client = connect_op_store_client(this.server_url.clone()).await?;
                for (expected_vid, view) in views {
                    let returned = op_client
                        .write_view(WriteViewRequest {
                            repo_id: this.repo_id.clone(),
                            view: Some(view),
                        })
                        .await?
                        .into_inner()
                        .view_id;
                    verify_object_id("WriteView", &returned, &expected_vid)?;
                }
                for (expected_oid, op) in operations {
                    let returned = op_client
                        .write_operation(WriteOperationRequest {
                            repo_id: this.repo_id.clone(),
                            operation: Some(op),
                        })
                        .await?
                        .into_inner()
                        .operation_id;
                    verify_object_id("WriteOperation", &returned, &expected_oid)?;
                }
                op_client
                    .update_op_heads(UpdateOpHeadsRequest {
                        repo_id: this.repo_id.clone(),
                        old_op_head_ids,
                        new_op_head_id,
                    })
                    .await?;
                Ok(())
            }
            .await;
            in_flight_guard.finish(res, false)
        })
        .await
    }

    async fn send_objects_and_optional_publish(
        &self,
        mut objects: DrainedObjects,
        publish: Option<BatchPublishOperation>,
        expected_publish_ids: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Keep inline files and symlinks within server's per-RPC byte and count caps; overflow
        // files flush first via WriteFiles.
        let mut overflow_files = Vec::new();
        let mut inline_files = Vec::new();
        let mut inline_bytes = objects
            .symlinks
            .iter()
            .fold(0usize, |acc, s| acc.saturating_add(s.target.len()));
        for f in std::mem::take(&mut objects.files) {
            if inline_files.len() < jj_server_common::MAX_WRITE_FILES_COUNT
                && inline_bytes.saturating_add(f.content.len())
                    <= jj_server_common::MAX_BATCH_FILE_BYTES
                && inline_files.len()
                    + objects.symlinks.len()
                    + objects.trees.len()
                    + objects.commits.len()
                    < jj_server_common::MAX_BATCH_OBJECTS
            {
                inline_bytes = inline_bytes.saturating_add(f.content.len());
                inline_files.push(f);
            } else {
                overflow_files.push(f);
            }
        }
        if !overflow_files.is_empty() {
            self.send_files_chunked(overflow_files).await?;
        }
        objects.files = inline_files;

        let total_objects = objects.files.len()
            + objects.symlinks.len()
            + objects.trees.len()
            + objects.commits.len();

        if total_objects == 0 && publish.is_none() {
            return Ok(());
        }

        // Fast path: if no backend objects are staged and only publish is present, call
        // PublishOperation directly (works on older servers that lack BatchWrite too).
        if total_objects == 0
            && let (Some(pub_req), Some((exp_view_id, exp_op_id))) =
                (publish.as_ref(), expected_publish_ids.as_ref())
        {
            return self
                .publish_op_with_fallback(
                    pub_req.view.clone().unwrap_or_default(),
                    pub_req.operation.clone().unwrap_or_default(),
                    pub_req.old_op_head_ids.clone(),
                    (exp_view_id, exp_op_id),
                )
                .await;
        }

        if self.batch_write_supported.load(Ordering::Relaxed)
            && total_objects <= jj_server_common::MAX_BATCH_OBJECTS
            && inline_bytes <= jj_server_common::MAX_BATCH_FILE_BYTES
        {
            let req = BatchWriteRequest {
                project_id: self.project_id.clone(),
                files: objects
                    .files
                    .iter()
                    .map(|f| WriteFileItem {
                        content: f.content.to_vec(),
                        path: f.path.clone(),
                        expected_file_id: Some(f.file_id.clone()),
                    })
                    .collect(),
                symlinks: objects
                    .symlinks
                    .iter()
                    .map(|s| BatchSymlinkItem {
                        target: s.target.clone(),
                        path: s.path.clone(),
                        expected_symlink_id: Some(s.symlink_id.clone()),
                    })
                    .collect(),
                trees: objects
                    .trees
                    .iter()
                    .map(|t| BatchTreeItem {
                        path: t.path.clone(),
                        entries: t.entries.clone(),
                        expected_tree_id: Some(t.tree_id.clone()),
                    })
                    .collect(),
                commits: objects
                    .commits
                    .iter()
                    .map(|c| BatchCommitItem {
                        commit: Some(c.clone()),
                    })
                    .collect(),
                publish: publish.clone(),
            };
            if req.encoded_len() <= self.max_request_encoded_bytes {
                let mut client = connect_backend_client(self.server_url.clone()).await?;
                match client.batch_write(tonic::Request::new(req)).await {
                    Ok(resp) => {
                        let inner = resp.into_inner();
                        verify_object_id_list(
                            "BatchWrite",
                            "file_ids",
                            &inner.file_ids,
                            objects.files.iter().map(|f| f.file_id.as_slice()),
                        )?;
                        verify_object_id_list(
                            "BatchWrite",
                            "symlink_ids",
                            &inner.symlink_ids,
                            objects.symlinks.iter().map(|s| s.symlink_id.as_slice()),
                        )?;
                        verify_object_id_list(
                            "BatchWrite",
                            "tree_ids",
                            &inner.tree_ids,
                            objects.trees.iter().map(|t| t.tree_id.as_slice()),
                        )?;
                        verify_object_id_list(
                            "BatchWrite",
                            "commit_ids",
                            &inner.commit_ids,
                            objects.commits.iter().map(|c| c.commit_id.as_slice()),
                        )?;
                        if let Some((exp_view_id, exp_op_id)) = expected_publish_ids {
                            let pub_resp = inner.publish.ok_or_else(|| {
                                "BatchWrite response missing expected publish payload".to_string()
                            })?;
                            verify_publish_ids(
                                "BatchWrite",
                                &pub_resp.view_id,
                                &pub_resp.operation_id,
                                &exp_view_id,
                                &exp_op_id,
                            )?;
                        }
                        return Ok(());
                    }
                    Err(status) if status.code() == tonic::Code::Unimplemented => {
                        tracing::debug!(
                            "server returned UNIMPLEMENTED for BatchWrite; falling back to per-object RPCs"
                        );
                        self.batch_write_supported.store(false, Ordering::Relaxed);
                    }
                    Err(status) => return Err(Box::new(status)),
                }
            }
        }

        self.send_objects_legacy_fallback(objects, publish, expected_publish_ids)
            .await
    }

    async fn send_objects_legacy_fallback(
        &self,
        objects: DrainedObjects,
        publish: Option<BatchPublishOperation>,
        expected_publish_ids: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if !objects.files.is_empty() {
            self.send_files_chunked(objects.files).await?;
        }

        if !objects.symlinks.is_empty() {
            stream::iter(objects.symlinks)
                .map(|s| {
                    let server_url = self.server_url.clone();
                    let project_id = self.project_id.clone();
                    async move {
                        let mut client = connect_backend_client(server_url).await?;
                        let returned = client
                            .write_symlink(WriteSymlinkRequest {
                                project_id,
                                target: s.target,
                                path: s.path,
                            })
                            .await?
                            .into_inner()
                            .symlink_id;
                        verify_object_id("WriteSymlink", &returned, &s.symlink_id)?;
                        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
                    }
                })
                .buffer_unordered(FALLBACK_CONCURRENCY)
                .try_collect::<Vec<()>>()
                .await?;
        }

        // Trees are staged in jj_lib's bottom-up order; persist sequentially to preserve
        // child-before-parent dependencies on fallback.
        if !objects.trees.is_empty() {
            let mut client = connect_backend_client(self.server_url.clone()).await?;
            for t in objects.trees {
                let returned = client
                    .write_tree(WriteTreeRequest {
                        project_id: self.project_id.clone(),
                        path: t.path,
                        entries: t.entries,
                    })
                    .await?
                    .into_inner()
                    .tree_id;
                verify_object_id("WriteTree", &returned, &t.tree_id)?;
            }
        }

        // Commits are staged in parent-before-child order.
        if !objects.commits.is_empty() {
            let mut client = connect_backend_client(self.server_url.clone()).await?;
            for c in objects.commits {
                let expected_cid = c.commit_id.clone();
                let returned = client
                    .write_commit(WriteCommitRequest {
                        project_id: self.project_id.clone(),
                        commit: Some(c),
                    })
                    .await?
                    .into_inner()
                    .commit_id;
                verify_object_id("WriteCommit", &returned, &expected_cid)?;
            }
        }

        if let (Some(pub_req), Some((exp_view_id, exp_op_id))) = (publish, expected_publish_ids) {
            self.publish_op_with_fallback(
                pub_req.view.unwrap_or_default(),
                pub_req.operation.unwrap_or_default(),
                pub_req.old_op_head_ids,
                (&exp_view_id, &exp_op_id),
            )
            .await?;
        }
        Ok(())
    }

    async fn publish_op_with_fallback(
        &self,
        view: View,
        mut operation: Operation,
        old_op_head_ids: Vec<Vec<u8>>,
        expected_ids: (&[u8], &[u8]),
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (exp_view_id, exp_op_id) = expected_ids;
        let mut op_client = connect_op_store_client(self.server_url.clone()).await?;
        if self.publish_op_supported.load(Ordering::Relaxed) {
            match op_client
                .publish_operation(PublishOperationRequest {
                    repo_id: self.repo_id.clone(),
                    view: Some(view.clone()),
                    operation: Some(operation.clone()),
                    old_op_head_ids: old_op_head_ids.clone(),
                })
                .await
            {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    verify_publish_ids(
                        "PublishOperation",
                        &inner.view_id,
                        &inner.operation_id,
                        exp_view_id,
                        exp_op_id,
                    )?;
                    return Ok(());
                }
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    tracing::debug!(
                        "server returned UNIMPLEMENTED for PublishOperation; falling back to WriteView + WriteOperation + UpdateOpHeads"
                    );
                    self.publish_op_supported.store(false, Ordering::Relaxed);
                }
                Err(status) => return Err(Box::new(status)),
            }
        }

        let view_id = op_client
            .write_view(WriteViewRequest {
                repo_id: self.repo_id.clone(),
                view: Some(view),
            })
            .await?
            .into_inner()
            .view_id;
        if view_id.as_slice() != exp_view_id {
            return Err(format!(
                "WriteView returned view_id {} that did not match locally computed {}",
                hex::encode(&view_id),
                hex::encode(exp_view_id),
            )
            .into());
        }
        operation.view_id = view_id;
        let op_id = op_client
            .write_operation(WriteOperationRequest {
                repo_id: self.repo_id.clone(),
                operation: Some(operation),
            })
            .await?
            .into_inner()
            .operation_id;
        if op_id.as_slice() != exp_op_id {
            return Err(format!(
                "WriteOperation returned operation_id {} that did not match locally computed {}",
                hex::encode(&op_id),
                hex::encode(exp_op_id),
            )
            .into());
        }
        op_client
            .update_op_heads(UpdateOpHeadsRequest {
                repo_id: self.repo_id.clone(),
                old_op_head_ids,
                new_op_head_id: op_id,
            })
            .await?;
        Ok(())
    }

    async fn send_files_chunked(
        &self,
        files: Vec<StagedFile>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut chunks: Vec<Vec<StagedFile>> = Vec::new();
        let mut cur = Vec::new();
        let mut cur_bytes = 0usize;
        for f in files {
            if !cur.is_empty()
                && (cur.len() >= jj_server_common::MAX_WRITE_FILES_COUNT
                    || cur_bytes.saturating_add(f.content.len())
                        > jj_server_common::MAX_BATCH_FILE_BYTES)
            {
                chunks.push(std::mem::take(&mut cur));
                cur_bytes = 0;
            }
            cur_bytes = cur_bytes.saturating_add(f.content.len());
            cur.push(f);
        }
        if !cur.is_empty() {
            chunks.push(cur);
        }

        for chunk in chunks {
            let chunk_bytes = chunk
                .iter()
                .fold(0usize, |acc, f| acc.saturating_add(f.content.len()));
            if self.write_files_supported.load(Ordering::Relaxed)
                && chunk_bytes <= jj_server_common::MAX_BATCH_FILE_BYTES
            {
                let req = WriteFilesRequest {
                    project_id: self.project_id.clone(),
                    files: chunk
                        .iter()
                        .map(|f| WriteFileItem {
                            content: f.content.to_vec(),
                            path: f.path.clone(),
                            expected_file_id: Some(f.file_id.clone()),
                        })
                        .collect(),
                };
                if req.encoded_len() <= self.max_request_encoded_bytes {
                    let mut client = connect_backend_client(self.server_url.clone()).await?;
                    match client.write_files(tonic::Request::new(req)).await {
                        Ok(resp) => {
                            let returned = resp.into_inner().file_ids;
                            verify_object_id_list(
                                "WriteFiles",
                                "file_ids",
                                &returned,
                                chunk.iter().map(|f| f.file_id.as_slice()),
                            )?;
                            continue;
                        }
                        Err(status) if status.code() == tonic::Code::Unimplemented => {
                            tracing::debug!(
                                "server returned UNIMPLEMENTED for WriteFiles; falling back to per-file RPCs"
                            );
                            self.write_files_supported.store(false, Ordering::Relaxed);
                        }
                        Err(status) => return Err(Box::new(status)),
                    }
                }
            }

            // Fallback: upload each file individually via WriteFileStream / WriteFile.
            let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(chunk.len());
            let unique: Vec<StagedFile> = chunk
                .into_iter()
                .filter(|f| seen.insert(f.file_id.clone()))
                .collect();
            stream::iter(unique)
                .map(|f| {
                    let server_url = self.server_url.clone();
                    let project_id = self.project_id.clone();
                    async move {
                        let mut client = connect_backend_client(server_url).await?;
                        if !self.prefer_unary_write_file.load(Ordering::Relaxed) {
                            let total_len = f.content.len() as u64;
                            let chunks_iter = if f.content.is_empty() {
                                vec![WriteFileChunk {
                                    project_id: project_id.clone(),
                                    chunk: Vec::new(),
                                    total_size: Some(0),
                                    expected_file_id: Some(f.file_id.clone()),
                                    path: f.path.clone(),
                                }]
                            } else {
                                f.content
                                    .chunks(jj_server_common::FILE_STREAM_CHUNK_SIZE)
                                    .enumerate()
                                    .map(|(i, c)| WriteFileChunk {
                                        project_id: if i == 0 {
                                            project_id.clone()
                                        } else {
                                            String::new()
                                        },
                                        chunk: c.to_vec(),
                                        total_size: (i == 0).then_some(total_len),
                                        expected_file_id: (i == 0).then(|| f.file_id.clone()),
                                        path: if i == 0 {
                                            f.path.clone()
                                        } else {
                                            String::new()
                                        },
                                    })
                                    .collect()
                            };
                            match client.write_file_stream(stream::iter(chunks_iter)).await {
                                Ok(resp) => {
                                    let returned = resp.into_inner().file_id;
                                    verify_object_id("WriteFileStream", &returned, &f.file_id)?;
                                    return Ok(());
                                }
                                Err(status) if status.code() == tonic::Code::Unimplemented => {
                                    self.prefer_unary_write_file.store(true, Ordering::Relaxed);
                                }
                                Err(status) => {
                                    return Err(Box::new(status)
                                        as Box<dyn std::error::Error + Send + Sync>);
                                }
                            }
                        }
                        let returned = client
                            .write_file(WriteFileRequest {
                                project_id,
                                content: f.content.to_vec(),
                                path: f.path,
                            })
                            .await?
                            .into_inner()
                            .file_id;
                        verify_object_id("WriteFile", &returned, &f.file_id)?;
                        Ok(())
                    }
                })
                .buffer_unordered(FALLBACK_CONCURRENCY)
                .try_collect::<Vec<()>>()
                .await?;
        }
        Ok(())
    }
}

fn is_permanent_rejection(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(e) = current {
        if let Some(status) = e.downcast_ref::<tonic::Status>() {
            return matches!(
                status.code(),
                tonic::Code::InvalidArgument
                    | tonic::Code::FailedPrecondition
                    | tonic::Code::PermissionDenied
                    | tonic::Code::NotFound
                    | tonic::Code::OutOfRange
                    | tonic::Code::DataLoss
            );
        }
        current = e.source();
    }
    false
}

fn verify_object_id_list<'a>(
    rpc_name: &str,
    field_name: &str,
    returned: &[Vec<u8>],
    expected: impl ExactSizeIterator<Item = &'a [u8]>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if returned.len() != expected.len() {
        return Err(format!(
            "{rpc_name} returned {} {field_name} for {} items",
            returned.len(),
            expected.len()
        )
        .into());
    }
    for (got, exp) in returned.iter().zip(expected) {
        verify_object_id(rpc_name, got, exp)?;
    }
    Ok(())
}

fn verify_object_id(
    rpc_name: &str,
    returned_id: &[u8],
    expected_id: &[u8],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if returned_id != expected_id {
        return Err(format!(
            "{rpc_name} returned digest {} that did not match locally computed {}",
            hex::encode(returned_id),
            hex::encode(expected_id),
        )
        .into());
    }
    Ok(())
}

fn verify_publish_ids(
    rpc_name: &str,
    returned_view_id: &[u8],
    returned_op_id: &[u8],
    expected_view_id: &[u8],
    expected_op_id: &[u8],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if returned_view_id != expected_view_id {
        return Err(format!(
            "{rpc_name} returned view_id {} that did not match locally computed {}",
            hex::encode(returned_view_id),
            hex::encode(expected_view_id),
        )
        .into());
    }
    if returned_op_id != expected_op_id {
        return Err(format!(
            "{rpc_name} returned operation_id {} that did not match locally computed {}",
            hex::encode(returned_op_id),
            hex::encode(expected_op_id),
        )
        .into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;

    use futures::Stream;
    use jj_lib::backend::{Backend as _, CommitId, MillisSinceEpoch, Signature, Timestamp, Tree};
    use jj_lib::merge::Merge;
    use jj_lib::object_id::ObjectId as _;
    use jj_lib::op_heads_store::OpHeadsStore as _;
    use jj_lib::op_store::{
        OpStore as _, Operation as JjOperation, OperationId, OperationMetadata as JjOpMeta,
        TimestampRange, View as JjView,
    };
    use jj_lib::repo_path::{RepoPath, RepoPathComponentBuf};
    use jj_server_common::backend::backend_service_server::{BackendService, BackendServiceServer};
    use jj_server_common::backend::*;
    use jj_server_common::op_store::op_store_service_server::{
        OpStoreService, OpStoreServiceServer,
    };
    use jj_server_common::op_store::*;
    use tonic::{Request, Response, Status, Streaming};

    use super::*;
    use crate::backend::JjServerBackend;
    use crate::op_heads_store::JjServerOpHeadsStore;
    use crate::op_store::JjServerOpStore;
    use crate::util::{JjServerConfig, run_on_tokio};

    #[derive(Clone, Default)]
    struct CountingMockServer {
        support_batch_write: bool,
        support_write_files: bool,
        support_publish_op: bool,
        enforce_dependencies: bool,
        fail_next_batch_write: Arc<AtomicBool>,
        stall_next_batch_write: Arc<AtomicBool>,
        batch_write_stalled: Arc<tokio::sync::Notify>,
        next_batch_write_error_code: Arc<Mutex<Option<tonic::Code>>>,
        reject_batch_write_permanently: Arc<AtomicBool>,
        reject_write_files_permanently: Arc<AtomicBool>,
        corrupt_batch_write_file_id: Arc<AtomicBool>,
        corrupt_batch_write_commit_id: Arc<AtomicBool>,
        truncate_batch_write_tree_ids: Arc<AtomicBool>,
        corrupt_legacy_tree_id: Arc<AtomicBool>,
        stored_files: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_symlinks: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_trees: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_commits: Arc<Mutex<HashSet<Vec<u8>>>>,
        stored_views: Arc<Mutex<HashSet<Vec<u8>>>>,
        batch_write_calls: Arc<AtomicUsize>,
        write_files_calls: Arc<AtomicUsize>,
        write_file_stream_calls: Arc<AtomicUsize>,
        write_symlink_calls: Arc<AtomicUsize>,
        write_tree_calls: Arc<AtomicUsize>,
        write_commit_calls: Arc<AtomicUsize>,
        write_view_calls: Arc<AtomicUsize>,
        write_op_calls: Arc<AtomicUsize>,
        update_op_heads_calls: Arc<AtomicUsize>,
        publish_op_calls: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl BackendService for CountingMockServer {
        type ReadFileStream =
            Pin<Box<dyn Stream<Item = Result<ReadFileResponse, Status>> + Send + 'static>>;

        async fn register_project(
            &self,
            _: Request<RegisterProjectRequest>,
        ) -> Result<Response<RegisterProjectResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn register_repository(
            &self,
            _: Request<RegisterRepositoryRequest>,
        ) -> Result<Response<RegisterRepositoryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete_repository(
            &self,
            _: Request<DeleteRepositoryRequest>,
        ) -> Result<Response<DeleteRepositoryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_commit(
            &self,
            _: Request<ReadCommitRequest>,
        ) -> Result<Response<ReadCommitResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_commit(
            &self,
            req: Request<WriteCommitRequest>,
        ) -> Result<Response<WriteCommitResponse>, Status> {
            self.write_commit_calls.fetch_add(1, Ordering::SeqCst);
            let cid = req
                .into_inner()
                .commit
                .map(|c| c.commit_id)
                .unwrap_or_else(|| vec![0x11; 20]);
            Ok(Response::new(WriteCommitResponse { commit_id: cid }))
        }
        async fn list_commits(
            &self,
            _: Request<ListCommitsRequest>,
        ) -> Result<Response<ListCommitsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn resolve_commit_prefix(
            &self,
            _: Request<ResolveCommitPrefixRequest>,
        ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn resolve_change_prefix(
            &self,
            _: Request<ResolveChangePrefixRequest>,
        ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_tree(
            &self,
            _: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_tree(
            &self,
            req: Request<WriteTreeRequest>,
        ) -> Result<Response<WriteTreeResponse>, Status> {
            self.write_tree_calls.fetch_add(1, Ordering::SeqCst);
            if self.corrupt_legacy_tree_id.load(Ordering::SeqCst) {
                return Ok(Response::new(WriteTreeResponse {
                    tree_id: vec![0xee; 20],
                }));
            }
            let entries = req.into_inner().entries;
            let mut jj_entries = Vec::with_capacity(entries.len());
            for entry in entries {
                jj_entries.push(
                    crate::backend::tree_entry_from_proto(entry)
                        .map_err(|e| Status::invalid_argument(e.to_string()))?,
                );
            }
            jj_entries.sort_by(|(a, _), (b, _)| a.cmp(b));
            let tree = Tree::from_sorted_entries(jj_entries);
            let mut gix_entries = Vec::new();
            for entry in tree.entries() {
                let (kind, id_bytes) = match entry.value() {
                    jj_lib::backend::TreeValue::File { id, executable, .. } => (
                        if *executable {
                            gix::objs::tree::EntryKind::BlobExecutable
                        } else {
                            gix::objs::tree::EntryKind::Blob
                        },
                        id.as_bytes(),
                    ),
                    jj_lib::backend::TreeValue::Tree(id) => {
                        (gix::objs::tree::EntryKind::Tree, id.as_bytes())
                    }
                    jj_lib::backend::TreeValue::Symlink(id) => {
                        (gix::objs::tree::EntryKind::Link, id.as_bytes())
                    }
                    jj_lib::backend::TreeValue::GitSubmodule(id) => {
                        (gix::objs::tree::EntryKind::Commit, id.as_bytes())
                    }
                };
                gix_entries.push(gix::objs::tree::Entry {
                    mode: kind.into(),
                    filename: entry.name().as_internal_str().as_bytes().into(),
                    oid: gix::hash::ObjectId::try_from(id_bytes).unwrap(),
                });
            }
            gix_entries.sort_unstable();
            let mut buf = Vec::new();
            gix::objs::WriteTo::write_to(
                &gix::objs::Tree {
                    entries: gix_entries,
                },
                &mut buf,
            )
            .unwrap();
            let hash = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &buf)
                .unwrap();
            Ok(Response::new(WriteTreeResponse {
                tree_id: hash.as_bytes().to_vec(),
            }))
        }
        async fn read_file(
            &self,
            _: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_file(
            &self,
            req: Request<WriteFileRequest>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            let content = req.into_inner().content;
            let hash =
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
                    .unwrap();
            Ok(Response::new(WriteFileResponse {
                file_id: hash.as_bytes().to_vec(),
            }))
        }
        async fn write_file_stream(
            &self,
            mut req: Request<Streaming<WriteFileChunk>>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            self.write_file_stream_calls.fetch_add(1, Ordering::SeqCst);
            let mut buf = Vec::new();
            while let Some(chunk) = req.get_mut().message().await? {
                buf.extend_from_slice(&chunk.chunk);
            }
            let hash = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &buf)
                .unwrap();
            let file_id = hash.as_bytes().to_vec();
            self.stored_files.lock().unwrap().insert(file_id.clone());
            Ok(Response::new(WriteFileResponse { file_id }))
        }
        async fn read_symlink(
            &self,
            _: Request<ReadSymlinkRequest>,
        ) -> Result<Response<ReadSymlinkResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_symlink(
            &self,
            req: Request<WriteSymlinkRequest>,
        ) -> Result<Response<WriteSymlinkResponse>, Status> {
            self.write_symlink_calls.fetch_add(1, Ordering::SeqCst);
            let target = req.into_inner().target;
            let hash = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Blob,
                target.as_bytes(),
            )
            .unwrap();
            let symlink_id = hash.as_bytes().to_vec();
            self.stored_symlinks
                .lock()
                .unwrap()
                .insert(symlink_id.clone());
            Ok(Response::new(WriteSymlinkResponse { symlink_id }))
        }
        async fn write_files(
            &self,
            req: Request<WriteFilesRequest>,
        ) -> Result<Response<WriteFilesResponse>, Status> {
            self.write_files_calls.fetch_add(1, Ordering::SeqCst);
            if self.reject_write_files_permanently.load(Ordering::SeqCst) {
                return Err(Status::invalid_argument(
                    "injected permanent WriteFiles rejection",
                ));
            }
            if !self.support_write_files {
                return Err(Status::unimplemented("old server"));
            }
            let r = req.into_inner();
            let total_bytes = r
                .files
                .iter()
                .fold(0usize, |acc, f| acc.saturating_add(f.content.len()));
            if total_bytes > jj_server_common::MAX_BATCH_FILE_BYTES {
                return Err(Status::resource_exhausted(format!(
                    "batch inline file payload exceeds maximum of {} bytes",
                    jj_server_common::MAX_BATCH_FILE_BYTES
                )));
            }
            let ids: Vec<Vec<u8>> = r
                .files
                .into_iter()
                .map(|f| f.expected_file_id.unwrap_or_else(|| vec![0x33; 20]))
                .collect();
            self.stored_files
                .lock()
                .unwrap()
                .extend(ids.iter().cloned());
            Ok(Response::new(WriteFilesResponse { file_ids: ids }))
        }
        async fn batch_write(
            &self,
            req: Request<BatchWriteRequest>,
        ) -> Result<Response<BatchWriteResponse>, Status> {
            self.batch_write_calls.fetch_add(1, Ordering::SeqCst);
            if self.stall_next_batch_write.swap(false, Ordering::SeqCst) {
                self.batch_write_stalled.notify_one();
                std::future::pending::<()>().await;
            }
            if self.fail_next_batch_write.swap(false, Ordering::SeqCst) {
                return Err(Status::unavailable("injected transient failure"));
            }
            if let Some(code) = self.next_batch_write_error_code.lock().unwrap().take() {
                return Err(Status::new(code, format!("injected {code:?} error")));
            }
            if self.reject_batch_write_permanently.load(Ordering::SeqCst) {
                return Err(Status::invalid_argument("injected permanent rejection"));
            }
            if !self.support_batch_write {
                return Err(Status::unimplemented("old server"));
            }
            let r = req.into_inner();
            let total_inline_bytes = r
                .files
                .iter()
                .fold(0usize, |acc, f| acc.saturating_add(f.content.len()))
                .saturating_add(
                    r.symlinks
                        .iter()
                        .fold(0usize, |acc, s| acc.saturating_add(s.target.len())),
                );
            if total_inline_bytes > jj_server_common::MAX_BATCH_FILE_BYTES {
                return Err(Status::resource_exhausted(format!(
                    "batch inline file and symlink payload exceeds maximum of {} bytes",
                    jj_server_common::MAX_BATCH_FILE_BYTES
                )));
            }
            let mut file_ids: Vec<Vec<u8>> = r
                .files
                .iter()
                .map(|f| f.expected_file_id.clone().unwrap_or_else(|| vec![0x33; 20]))
                .collect();
            let symlink_ids: Vec<Vec<u8>> = r
                .symlinks
                .iter()
                .map(|s| {
                    s.expected_symlink_id
                        .clone()
                        .unwrap_or_else(|| vec![0x44; 20])
                })
                .collect();
            let mut tree_ids: Vec<Vec<u8>> = r
                .trees
                .iter()
                .map(|t| t.expected_tree_id.clone().unwrap_or_else(|| vec![0x22; 20]))
                .collect();
            let mut commit_ids: Vec<Vec<u8>> = r
                .commits
                .iter()
                .map(|c| {
                    c.commit
                        .as_ref()
                        .map(|cm| cm.commit_id.clone())
                        .unwrap_or_default()
                })
                .collect();

            if self.enforce_dependencies {
                self.stored_files
                    .lock()
                    .unwrap()
                    .extend(file_ids.iter().cloned());
                self.stored_symlinks
                    .lock()
                    .unwrap()
                    .extend(symlink_ids.iter().cloned());
                for (t, tid) in r.trees.iter().zip(tree_ids.iter()) {
                    for entry in &t.entries {
                        match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
                            Some(tree_value::Value::File(f))
                                if !self.stored_files.lock().unwrap().contains(&f.id) =>
                            {
                                return Err(Status::failed_precondition(
                                    "missing file dependency for tree",
                                ));
                            }
                            Some(tree_value::Value::SymlinkId(sid))
                                if !self.stored_symlinks.lock().unwrap().contains(sid) =>
                            {
                                return Err(Status::failed_precondition(
                                    "missing symlink dependency for tree",
                                ));
                            }
                            Some(tree_value::Value::TreeId(child_id))
                                if !self.stored_trees.lock().unwrap().contains(child_id) =>
                            {
                                return Err(Status::failed_precondition(
                                    "missing child tree dependency",
                                ));
                            }
                            _ => {}
                        }
                    }
                    self.stored_trees.lock().unwrap().insert(tid.clone());
                }
                for (c, cid) in r.commits.iter().zip(commit_ids.iter()) {
                    if let Some(cm) = &c.commit {
                        for tid in &cm.root_tree_id {
                            if !self.stored_trees.lock().unwrap().contains(tid) {
                                return Err(Status::failed_precondition(
                                    "missing root_tree dependency for commit",
                                ));
                            }
                        }
                        for pid in &cm.parent_commit_ids {
                            if pid.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES
                                && !self.stored_commits.lock().unwrap().contains(pid)
                            {
                                return Err(Status::failed_precondition(
                                    "missing parent commit dependency",
                                ));
                            }
                        }
                    }
                    self.stored_commits.lock().unwrap().insert(cid.clone());
                }
            }

            let publish = match r.publish {
                Some(p) => {
                    let v = p.view.unwrap_or_default();
                    if self.enforce_dependencies {
                        for hid in &v.head_ids {
                            if hid.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES
                                && !self.stored_commits.lock().unwrap().contains(hid)
                            {
                                return Err(Status::failed_precondition(
                                    "missing commit dependency for view",
                                ));
                            }
                        }
                    }
                    let view_id = crate::op_store::hash_view(&v).unwrap();
                    self.stored_views.lock().unwrap().insert(view_id.clone());
                    let mut op = p.operation.unwrap_or_default();
                    op.view_id = view_id.clone();
                    let op_id = crate::op_store::hash_operation(&op).unwrap();
                    Some(PublishOperationResponse {
                        view_id,
                        operation_id: op_id.clone(),
                        current_op_head_ids: vec![op_id],
                    })
                }
                None => None,
            };

            if self.corrupt_batch_write_file_id.load(Ordering::SeqCst)
                && let Some(first) = file_ids.first_mut()
            {
                *first = vec![0xee; 20];
            }
            if self.truncate_batch_write_tree_ids.load(Ordering::SeqCst) {
                tree_ids.clear();
            }
            if self.corrupt_batch_write_commit_id.load(Ordering::SeqCst)
                && let Some(first) = commit_ids.first_mut()
            {
                *first = vec![0xdd; 20];
            }

            Ok(Response::new(BatchWriteResponse {
                file_ids,
                symlink_ids,
                tree_ids,
                commit_ids,
                publish,
            }))
        }
    }

    #[tonic::async_trait]
    impl OpStoreService for CountingMockServer {
        async fn read_operation(
            &self,
            _: Request<ReadOperationRequest>,
        ) -> Result<Response<ReadOperationResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_operation(
            &self,
            req: Request<WriteOperationRequest>,
        ) -> Result<Response<WriteOperationResponse>, Status> {
            self.write_op_calls.fetch_add(1, Ordering::SeqCst);
            let op = req.into_inner().operation.unwrap_or_default();
            if self.enforce_dependencies && !self.stored_views.lock().unwrap().contains(&op.view_id)
            {
                return Err(Status::failed_precondition(
                    "missing view dependency for operation",
                ));
            }
            let op_id = crate::op_store::hash_operation(&op).unwrap();
            Ok(Response::new(WriteOperationResponse {
                operation_id: op_id,
            }))
        }
        async fn resolve_operation_prefix(
            &self,
            _: Request<ResolveOperationPrefixRequest>,
        ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_view(
            &self,
            _: Request<ReadViewRequest>,
        ) -> Result<Response<ReadViewResponse>, Status> {
            Err(Status::not_found("unused"))
        }
        async fn write_view(
            &self,
            req: Request<WriteViewRequest>,
        ) -> Result<Response<WriteViewResponse>, Status> {
            self.write_view_calls.fetch_add(1, Ordering::SeqCst);
            let view = req.into_inner().view.unwrap_or_default();
            if self.enforce_dependencies {
                for hid in &view.head_ids {
                    if hid.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES
                        && !self.stored_commits.lock().unwrap().contains(hid)
                    {
                        return Err(Status::failed_precondition(
                            "missing commit dependency for view",
                        ));
                    }
                }
            }
            let view_id = crate::op_store::hash_view(&view).unwrap();
            self.stored_views.lock().unwrap().insert(view_id.clone());
            Ok(Response::new(WriteViewResponse { view_id }))
        }
        async fn get_op_heads(
            &self,
            _: Request<GetOpHeadsRequest>,
        ) -> Result<Response<GetOpHeadsResponse>, Status> {
            Ok(Response::new(GetOpHeadsResponse {
                op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }))
        }
        async fn update_op_heads(
            &self,
            req: Request<UpdateOpHeadsRequest>,
        ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
            self.update_op_heads_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(UpdateOpHeadsResponse {
                current_op_head_ids: vec![req.into_inner().new_op_head_id],
            }))
        }
        async fn reconcile_op_heads(
            &self,
            _: Request<ReconcileOpHeadsRequest>,
        ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn publish_operation(
            &self,
            req: Request<PublishOperationRequest>,
        ) -> Result<Response<PublishOperationResponse>, Status> {
            self.publish_op_calls.fetch_add(1, Ordering::SeqCst);
            if !self.support_publish_op {
                return Err(Status::unimplemented("old server"));
            }
            let p = req.into_inner();
            let v = p.view.unwrap_or_default();
            let view_id = crate::op_store::hash_view(&v).unwrap();
            let mut op = p.operation.unwrap_or_default();
            op.view_id = view_id.clone();
            let op_id = crate::op_store::hash_operation(&op).unwrap();
            Ok(Response::new(PublishOperationResponse {
                view_id,
                operation_id: op_id.clone(),
                current_op_head_ids: vec![op_id],
            }))
        }
    }

    async fn spawn_counting_server(svc: CountingMockServer) -> String {
        run_async(|| async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .map_err(|e| format!("incoming error: {e}"))?;
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(
                        BackendServiceServer::new(svc.clone())
                            .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                            .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
                    )
                    .add_service(
                        OpStoreServiceServer::new(svc)
                            .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                            .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
                    )
                    .serve_with_incoming(incoming),
            );
            Ok(format!("http://{addr}"))
        })
        .unwrap()
    }

    async fn run_one_transaction(url: &str, batcher: Arc<WriteBatcher>) {
        let backend = JjServerBackend::from_config(JjServerConfig {
            server_url: url.to_string(),
            repo_id: "repo-1".to_string(),
            project_id: Some("proj-1".to_string()),
        })
        .with_write_batcher(Arc::clone(&batcher));
        let op_store = JjServerOpStore::new("repo-1".to_string(), url.to_string())
            .with_write_batcher(Arc::clone(&batcher));
        let op_heads = JjServerOpHeadsStore::new("repo-1".to_string(), url.to_string())
            .with_write_batcher(Arc::clone(&batcher));

        let mut f1 = futures::io::Cursor::new(b"hello world".to_vec());
        let file_id = backend
            .write_file(RepoPath::from_internal_string("a.txt").unwrap(), &mut f1)
            .await
            .unwrap();
        // Read-your-writes before flush hits staged buffer with 0 RPCs.
        let mut reader = backend
            .read_file(RepoPath::from_internal_string("a.txt").unwrap(), &file_id)
            .await
            .unwrap();
        let mut read_back = Vec::new();
        futures::AsyncReadExt::read_to_end(&mut reader, &mut read_back)
            .await
            .unwrap();
        assert_eq!(read_back, b"hello world");

        let sym_id = backend
            .write_symlink(RepoPath::from_internal_string("lnk").unwrap(), "a.txt")
            .await
            .unwrap();
        assert_eq!(
            backend
                .read_symlink(RepoPath::from_internal_string("lnk").unwrap(), &sym_id)
                .await
                .unwrap(),
            "a.txt"
        );

        let tree = Tree::from_sorted_entries(vec![
            (
                RepoPathComponentBuf::new("a.txt").unwrap(),
                jj_lib::backend::TreeValue::File {
                    id: file_id,
                    executable: false,
                    copy_id: jj_lib::backend::CopyId::placeholder(),
                },
            ),
            (
                RepoPathComponentBuf::new("lnk").unwrap(),
                jj_lib::backend::TreeValue::Symlink(sym_id),
            ),
        ]);
        let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();
        assert_eq!(
            backend.read_tree(RepoPath::root(), &tree_id).await.unwrap(),
            tree
        );

        let sig = Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Timestamp {
                timestamp: MillisSinceEpoch(1_700_000_000_000),
                tz_offset: 0,
            },
        };
        let commit = jj_lib::backend::Commit {
            parents: vec![CommitId::from_bytes(
                &jj_server_common::ROOT_COMMIT_ID_BYTES,
            )],
            predecessors: Vec::new(),
            root_tree: Merge::resolved(tree_id),
            conflict_labels: Merge::resolved(String::new()),
            change_id: jj_lib::backend::ChangeId::from_bytes(&[0x11; 16]),
            description: "batched commit".to_string(),
            author: sig.clone(),
            committer: sig,
            secure_sig: None,
        };
        let (commit_id, _) = backend.write_commit(commit, None).await.unwrap();
        let read_commit = backend.read_commit(&commit_id).await.unwrap();
        assert_eq!(read_commit.description, "batched commit");

        let mut head_ids = HashSet::new();
        head_ids.insert(commit_id.clone());
        let view = JjView {
            head_ids,
            wc_commit_ids: Default::default(),
            local_bookmarks: Default::default(),
            local_tags: Default::default(),
            remote_views: Default::default(),
            git_refs: Default::default(),
            git_heads: Default::default(),
        };
        let view_id = op_store.write_view(&view).await.unwrap();
        let read_view = op_store.read_view(&view_id).await.unwrap();
        assert!(read_view.head_ids.contains(&commit_id));

        let op = JjOperation {
            view_id,
            parents: vec![OperationId::from_bytes(
                &jj_server_common::ROOT_OPERATION_ID_BYTES,
            )],
            metadata: JjOpMeta {
                time: TimestampRange {
                    start: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_000),
                        tz_offset: 0,
                    },
                    end: Timestamp {
                        timestamp: MillisSinceEpoch(1_700_000_000_100),
                        tz_offset: 0,
                    },
                },
                description: "tx".to_string(),
                hostname: "h".to_string(),
                username: "u".to_string(),
                is_snapshot: false,
                workspace_name: None,
                attributes: Default::default(),
            },
            commit_predecessors: Some(Default::default()),
        };
        let op_id = op_store.write_operation(&op).await.unwrap();
        let _ = op_store.read_operation(&op_id).await.unwrap();

        op_heads
            .update_op_heads(
                &[OperationId::from_bytes(
                    &jj_server_common::ROOT_OPERATION_ID_BYTES,
                )],
                &op_id,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn write_batcher_coalesces_full_transaction_into_one_batch_write_rpc() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        run_one_transaction(&url, batcher).await;

        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_files_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_symlink_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_tree_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_commit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.update_op_heads_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.publish_op_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn write_batcher_falls_back_cleanly_on_unimplemented_server() {
        let server = CountingMockServer {
            support_batch_write: false,
            support_write_files: false,
            support_publish_op: false,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        run_one_transaction(&url, Arc::clone(&batcher)).await;

        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_files_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_symlink_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_tree_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_commit_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.publish_op_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.update_op_heads_calls.load(Ordering::SeqCst), 1);
        assert!(!batcher.batch_write_supported.load(Ordering::Relaxed));
        assert!(!batcher.write_files_supported.load(Ordering::Relaxed));
        assert!(!batcher.publish_op_supported.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn write_batcher_restores_staged_state_on_transient_flush_error() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            fail_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        batcher.stage_file(
            file_id.clone(),
            "a.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        let err = batcher
            .flush_objects()
            .await
            .expect_err("injected transient error must surface");
        assert!(err.to_string().contains("injected transient failure"));
        assert!(batcher.has_pending_writes());
        assert_eq!(
            batcher.get_staged_file(&file_id),
            Some(Bytes::from_static(b"data"))
        );

        // Retry succeeds and clears staged state.
        batcher.flush_objects().await.unwrap();
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn write_batcher_preserves_shared_view_for_earlier_staged_operation() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: Default::default(),
            local_bookmarks: Default::default(),
            remote_bookmarks: Default::default(),
        };
        let view_id = crate::op_store::hash_view(&view).unwrap();
        let op1 = Operation {
            view_id: view_id.clone(),
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            metadata: Some(OperationMetadata {
                description: "op1".to_string(),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op1_id = crate::op_store::hash_operation(&op1).unwrap();
        let op2 = Operation {
            view_id: view_id.clone(),
            parents: vec![op1_id.clone()],
            metadata: Some(OperationMetadata {
                description: "op2".to_string(),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op2_id = crate::op_store::hash_operation(&op2).unwrap();

        batcher.stage_view(view_id, view);
        batcher.stage_operation(op1_id.clone(), op1);
        batcher.stage_operation(op2_id.clone(), op2);

        batcher
            .flush_and_publish(vec![op1_id], op2_id)
            .await
            .unwrap();
        assert_eq!(
            server.write_view_calls.load(Ordering::SeqCst),
            1,
            "shared view must be persisted before earlier staged op1"
        );
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.publish_op_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn restore_in_flight_preserves_bottom_up_tree_order_with_concurrent_duplicate() {
        let mut state = BatchState::default();
        let child_id = vec![0x01; 20];
        let parent_id = vec![0x02; 20];
        state.trees_by_id.insert(child_id.clone(), Vec::new());
        state.trees.push(StagedTree {
            tree_id: child_id.clone(),
            path: "sub".to_string(),
            entries: Vec::new(),
        });
        state.trees_by_id.insert(parent_id.clone(), Vec::new());
        state.trees.push(StagedTree {
            tree_id: parent_id.clone(),
            path: String::new(),
            entries: Vec::new(),
        });

        let _drained = state.begin_flush_objects();
        // Simulate a concurrent write staging a duplicate child_id while the flush is in flight.
        state.trees_by_id.insert(child_id.clone(), Vec::new());
        state.trees.push(StagedTree {
            tree_id: child_id.clone(),
            path: "sub2".to_string(),
            entries: Vec::new(),
        });

        state.restore_in_flight();
        let restored_ids: Vec<Vec<u8>> = state.trees.iter().map(|t| t.tree_id.clone()).collect();
        assert_eq!(
            restored_ids,
            vec![child_id, parent_id],
            "child tree must remain ahead of parent tree after restore"
        );
    }

    #[tokio::test]
    async fn write_batcher_flushes_before_exceeding_total_batch_bytes_on_wide_trees() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        // Set a small byte cap (1 KiB) so two ~700-byte trees must split across two BatchWrite RPCs.
        let batcher =
            Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1").with_max_batch_total_bytes(1024));
        let make_entries = |prefix: &str| -> Vec<TreeEntry> {
            (0..20)
                .map(|i| TreeEntry {
                    name: format!("{prefix}_{i:02}.rs"),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: vec![0x11; 20],
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                })
                .collect()
        };

        batcher
            .stage_tree_or_flush(vec![0x01; 20], "a".to_string(), make_entries("a"))
            .await
            .unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 0);

        // Second tree would push total bytes past 1 KiB, so first tree flushes proactively.
        batcher
            .stage_tree_or_flush(vec![0x02; 20], "b".to_string(), make_entries("b"))
            .await
            .unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);

        batcher.flush_objects().await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn write_batcher_rejects_mismatched_ids_on_legacy_fallback() {
        let server = CountingMockServer {
            support_batch_write: false,
            support_write_files: false,
            support_publish_op: false,
            corrupt_legacy_tree_id: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_tree(vec![0x01; 20], String::new(), Vec::new());
        let err = batcher
            .flush_objects()
            .await
            .expect_err("mismatched WriteTree digest from legacy server must fail");
        assert!(err.to_string().contains("did not match locally computed"));
    }

    #[tokio::test]
    async fn write_batcher_drops_in_flight_on_permanent_rejection() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            reject_batch_write_permanently: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_file(
            vec![0xaa; 20],
            "bad.txt".to_string(),
            Bytes::from_static(b"x"),
        );
        let err = batcher
            .flush_objects()
            .await
            .expect_err("permanent InvalidArgument rejection must surface");
        assert!(err.to_string().contains("injected permanent rejection"));
        assert!(
            !batcher.has_pending_writes(),
            "permanent rejection must drop in-flight state instead of poisoning later operations"
        );
    }

    fn make_test_commit(commit_id: Vec<u8>, tree_id: Vec<u8>) -> Commit {
        Commit {
            commit_id,
            change_id: vec![0x11; 16],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![tree_id],
            description: "test".to_string(),
            ..Default::default()
        }
    }

    fn make_test_view_and_op(head_id: Vec<u8>, desc: &str) -> (Vec<u8>, View, Vec<u8>, Operation) {
        let view = View {
            head_ids: vec![head_id],
            wc_commit_ids: Default::default(),
            local_bookmarks: Default::default(),
            remote_bookmarks: Default::default(),
        };
        let view_id = crate::op_store::hash_view(&view).unwrap();
        let op = Operation {
            view_id: view_id.clone(),
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            metadata: Some(OperationMetadata {
                description: desc.to_string(),
                ..Default::default()
            }),
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        let op_id = crate::op_store::hash_operation(&op).unwrap();
        (view_id, view, op_id, op)
    }

    #[tokio::test]
    async fn write_batcher_clears_dependent_layers_on_permanent_flush_files_rejection() {
        let reject_files = Arc::new(AtomicBool::new(true));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            reject_write_files_permanently: Arc::clone(&reject_files),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        let sym_id = vec![0xab; 20];
        let tree_id = vec![0xbb; 20];
        let commit_id = vec![0xcc; 20];
        let tree_entries = vec![TreeEntry {
            name: "bad.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
        }];
        let (view_id, view, op_id, op) = make_test_view_and_op(commit_id.clone(), "bad op");

        batcher.stage_file(
            file_id.clone(),
            "bad.txt".to_string(),
            Bytes::from_static(b"bad"),
        );
        batcher.stage_symlink(sym_id.clone(), "indep".to_string(), "target".to_string());
        batcher.stage_tree(tree_id.clone(), String::new(), tree_entries);
        batcher.stage_commit(
            commit_id.clone(),
            make_test_commit(commit_id.clone(), tree_id.clone()),
        );
        batcher.stage_view(view_id.clone(), view);
        batcher.stage_operation(op_id.clone(), op);

        let err = batcher
            .flush_files()
            .await
            .expect_err("permanent WriteFiles rejection must surface");
        assert!(err.to_string().contains("injected permanent WriteFiles"));

        assert!(batcher.get_staged_file(&file_id).is_none());
        assert!(batcher.get_staged_tree(&tree_id).is_none());
        assert!(batcher.get_staged_commit(&commit_id).is_none());
        assert!(batcher.get_staged_view(&view_id).is_none());
        assert!(batcher.get_staged_operation(&op_id).is_none());
        assert!(
            batcher.get_staged_symlink(&sym_id).is_some(),
            "independent symlink should remain staged"
        );
        {
            let state = batcher.state.lock().unwrap();
            assert_eq!(state.staged_file_bytes, 0);
            assert_eq!(
                state.staged_total_bytes,
                estimate_symlink_bytes("indep", "target")
            );
        }

        // Subsequent operations succeed against dependency-enforcing server with no orphans.
        reject_files.store(false, Ordering::SeqCst);
        run_one_transaction(&url, Arc::clone(&batcher)).await;
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn write_batcher_clears_dependent_layers_on_permanent_flush_objects_rejection() {
        let reject_batch = Arc::new(AtomicBool::new(true));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            reject_batch_write_permanently: Arc::clone(&reject_batch),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        let tree_id = vec![0xbb; 20];
        let commit_id = vec![0xcc; 20];
        let tree_entries = vec![TreeEntry {
            name: "bad.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
        }];
        let (view_id, view, op_id, op) = make_test_view_and_op(commit_id.clone(), "bad op");

        batcher.stage_file(
            file_id.clone(),
            "bad.txt".to_string(),
            Bytes::from_static(b"bad"),
        );
        batcher.stage_tree(tree_id.clone(), String::new(), tree_entries);
        batcher.stage_commit(
            commit_id.clone(),
            make_test_commit(commit_id.clone(), tree_id.clone()),
        );
        batcher.stage_view(view_id.clone(), view);
        batcher.stage_operation(op_id.clone(), op);

        let err = batcher
            .flush_objects()
            .await
            .expect_err("permanent BatchWrite rejection must surface");
        assert!(err.to_string().contains("injected permanent rejection"));

        assert!(!batcher.has_pending_writes());
        assert!(batcher.get_staged_view(&view_id).is_none());
        assert!(batcher.get_staged_operation(&op_id).is_none());
        {
            let state = batcher.state.lock().unwrap();
            assert_eq!(state.staged_file_bytes, 0);
            assert_eq!(state.staged_total_bytes, 0);
        }

        // Subsequent operations succeed against dependency-enforcing server with no orphans.
        reject_batch.store(false, Ordering::SeqCst);
        run_one_transaction(&url, Arc::clone(&batcher)).await;
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.write_view_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_op_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn drop_in_flight_and_dependents_clears_only_dependent_layers_and_recomputes_bytes() {
        let populate_all = |state: &mut BatchState| {
            let file_content = Bytes::from_static(b"hello");
            state
                .files_by_id
                .insert(vec![0x01; 20], file_content.clone());
            state.files.push(StagedFile {
                file_id: vec![0x01; 20],
                path: "f.txt".to_string(),
                content: file_content,
            });
            state
                .symlinks_by_id
                .insert(vec![0x02; 20], "tgt".to_string());
            state.symlinks.push(StagedSymlink {
                symlink_id: vec![0x02; 20],
                path: "s".to_string(),
                target: "tgt".to_string(),
            });
            state.trees_by_id.insert(vec![0x03; 20], Vec::new());
            state.trees.push(StagedTree {
                tree_id: vec![0x03; 20],
                path: "sub".to_string(),
                entries: Vec::new(),
            });
            let c = make_test_commit(vec![0x04; 20], vec![0x03; 20]);
            state.commits_by_id.insert(vec![0x04; 20], c.clone());
            state.commits.push(c);
            let (vid, view, oid, op) = make_test_view_and_op(vec![0x04; 20], "op");
            state.views_by_id.insert(vid.clone(), view.clone());
            state.views.push((vid, view));
            state.operations_by_id.insert(oid.clone(), op.clone());
            state.operations.push((oid, op));
            state.recompute_bytes();
        };

        // Case 1: in-flight tree dropped -> clears trees, commits, views, operations; keeps files + symlinks.
        let mut state = BatchState::default();
        populate_all(&mut state);
        state.in_flight.trees.push(StagedTree {
            tree_id: vec![0x10; 20],
            path: "child".to_string(),
            entries: Vec::new(),
        });
        state.drop_in_flight_and_dependents();
        assert_eq!(state.files.len(), 1);
        assert_eq!(state.symlinks.len(), 1);
        assert!(state.trees.is_empty());
        assert!(state.commits.is_empty());
        assert!(state.views.is_empty());
        assert!(state.operations.is_empty());
        assert_eq!(state.staged_file_bytes, 5);
        assert_eq!(
            state.staged_total_bytes,
            estimate_file_bytes("f.txt", b"hello") + estimate_symlink_bytes("s", "tgt")
        );

        // Case 2: in-flight commit dropped -> clears commits, views, operations; keeps files, symlinks, trees.
        let mut state = BatchState::default();
        populate_all(&mut state);
        state
            .in_flight
            .commits
            .push(make_test_commit(vec![0x20; 20], vec![0x03; 20]));
        state.drop_in_flight_and_dependents();
        assert_eq!(state.files.len(), 1);
        assert_eq!(state.symlinks.len(), 1);
        assert_eq!(state.trees.len(), 1);
        assert!(state.commits.is_empty());
        assert!(state.views.is_empty());
        assert!(state.operations.is_empty());
        assert_eq!(state.staged_file_bytes, 5);
        assert_eq!(
            state.staged_total_bytes,
            estimate_file_bytes("f.txt", b"hello")
                + estimate_symlink_bytes("s", "tgt")
                + estimate_tree_bytes("sub", &[])
        );

        // Case 3: in-flight view dropped -> clears operations; keeps files, symlinks, trees, commits, views.
        let mut state = BatchState::default();
        populate_all(&mut state);
        let (vid, view, _, _) = make_test_view_and_op(vec![0x04; 20], "other");
        state.in_flight.views.push((vid, view));
        state.drop_in_flight_and_dependents();
        assert_eq!(state.files.len(), 1);
        assert_eq!(state.symlinks.len(), 1);
        assert_eq!(state.trees.len(), 1);
        assert_eq!(state.commits.len(), 1);
        assert_eq!(state.views.len(), 1);
        assert!(state.operations.is_empty());
    }

    #[tokio::test]
    async fn write_batcher_rejects_mismatched_or_truncated_batch_write_response_ids() {
        let corrupt_file = Arc::new(AtomicBool::new(true));
        let truncate_trees = Arc::new(AtomicBool::new(false));
        let corrupt_commit = Arc::new(AtomicBool::new(false));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            corrupt_batch_write_file_id: Arc::clone(&corrupt_file),
            truncate_batch_write_tree_ids: Arc::clone(&truncate_trees),
            corrupt_batch_write_commit_id: Arc::clone(&corrupt_commit),
            ..Default::default()
        };
        let url = spawn_counting_server(server).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_file(
            vec![0xaa; 20],
            "a.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        batcher.stage_tree(vec![0xbb; 20], String::new(), Vec::new());
        batcher.stage_commit(
            vec![0xcc; 20],
            make_test_commit(vec![0xcc; 20], vec![0xbb; 20]),
        );

        let err = batcher
            .flush_objects()
            .await
            .expect_err("corrupted BatchWrite file_id must fail");
        assert!(err.to_string().contains("did not match locally computed"));

        corrupt_file.store(false, Ordering::SeqCst);
        truncate_trees.store(true, Ordering::SeqCst);
        let err = batcher
            .flush_objects()
            .await
            .expect_err("truncated BatchWrite tree_ids must fail");
        assert!(err.to_string().contains("returned 0 tree_ids for 1 items"));

        truncate_trees.store(false, Ordering::SeqCst);
        corrupt_commit.store(true, Ordering::SeqCst);
        let err = batcher
            .flush_objects()
            .await
            .expect_err("corrupted BatchWrite commit_id must fail");
        assert!(err.to_string().contains("did not match locally computed"));

        corrupt_commit.store(false, Ordering::SeqCst);
        batcher
            .flush_objects()
            .await
            .expect("matching BatchWrite IDs must succeed");
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn write_batcher_tracks_last_flush_failed_for_staged_operations() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            fail_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        batcher.stage_file(
            vec![0xaa; 20],
            "a.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        assert!(
            !batcher.has_staged_operations_to_flush(),
            "staged files alone without an operation should not trigger non-zero exit flush"
        );

        let (view_id, view, op_id, op) =
            make_test_view_and_op(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(), "unpub op");
        batcher.stage_view(view_id, view);
        batcher.stage_operation(op_id, op);
        assert!(batcher.has_staged_operations_to_flush());

        let err = batcher
            .flush_all()
            .await
            .expect_err("injected transient failure must surface");
        assert!(err.to_string().contains("injected transient failure"));
        assert!(batcher.has_pending_writes());
        assert!(
            !batcher.has_staged_operations_to_flush(),
            "batcher whose flush already failed must not be re-flushed on non-zero exit"
        );

        // Explicit retry clears the failure flag and drains pending writes.
        batcher.flush_all().await.unwrap();
        assert!(!batcher.has_pending_writes());
        assert!(!batcher.has_staged_operations_to_flush());

        // Staging a fresh operation makes it eligible again.
        let (v2_id, v2, op2_id, op2) = make_test_view_and_op(
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            "unpub op 2",
        );
        batcher.stage_view(v2_id, v2);
        batcher.stage_operation(op2_id, op2);
        assert!(batcher.has_staged_operations_to_flush());
    }

    #[tokio::test]
    async fn write_batcher_best_effort_timeout_flush_restores_on_permanent_rejection_and_timeout() {
        let reject_batch = Arc::new(AtomicBool::new(true));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            reject_batch_write_permanently: Arc::clone(&reject_batch),
            ..Default::default()
        };
        let url = spawn_counting_server(server).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xaa; 20];
        let (view_id, view, op_id, op) =
            make_test_view_and_op(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(), "unpub op");
        batcher.stage_file(
            file_id.clone(),
            "bad.txt".to_string(),
            Bytes::from_static(b"data"),
        );
        batcher.stage_view(view_id, view);
        batcher.stage_operation(op_id.clone(), op);

        // Best-effort `flush_all_with_timeout` must NOT drop staged writes or suppress
        // `has_staged_operations_to_flush()` even on permanent rejection, so an authoritative
        // flush at publish or CLI exit still surfaces the error.
        let err = batcher
            .flush_all_with_timeout(Duration::from_secs(5))
            .await
            .expect_err("permanent rejection must surface from best-effort flush");
        assert!(err.to_string().contains("injected permanent rejection"));
        assert!(batcher.has_pending_writes());
        assert!(!batcher.has_in_flight_writes());
        assert_eq!(batcher.staged_file_count(), 1);
        assert!(batcher.get_staged_file(&file_id).is_some());
        assert!(batcher.get_staged_operation(&op_id).is_some());
        assert!(batcher.has_staged_operations_to_flush());

        // Authoritative `flush_all()` surfaces the same rejection and then drops the poisoned
        // batch so a long-lived caller is not stuck retrying it.
        let err = batcher
            .flush_all()
            .await
            .expect_err("authoritative flush must surface the restored rejection");
        assert!(err.to_string().contains("injected permanent rejection"));
        assert!(!batcher.has_pending_writes());
        assert!(!batcher.has_staged_operations_to_flush());

        // Best-effort timeout against a stalled endpoint must restore staged ops and keep
        // `has_staged_operations_to_flush()` true so CLI exit still attempts to persist them.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stalled_url = format!("http://{addr}");
        let stall_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
                std::future::pending::<()>().await;
            }
        });
        let stalled_batcher = Arc::new(WriteBatcher::new(&stalled_url, "proj-1", "repo-1"));
        let (v2_id, v2, op2_id, op2) = make_test_view_and_op(
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            "timeout op",
        );
        stalled_batcher.stage_file(
            vec![0xab; 20],
            "slow.txt".to_string(),
            Bytes::from_static(b"slow"),
        );
        stalled_batcher.stage_view(v2_id, v2);
        stalled_batcher.stage_operation(op2_id.clone(), op2);

        let err = stalled_batcher
            .flush_all_with_timeout(Duration::from_millis(80))
            .await
            .expect_err("stalled endpoint must time out");
        assert!(err.to_string().contains("timed out"));
        assert!(stalled_batcher.has_pending_writes());
        assert!(!stalled_batcher.has_in_flight_writes());
        assert_eq!(stalled_batcher.staged_file_count(), 1);
        assert!(stalled_batcher.get_staged_operation(&op2_id).is_some());
        assert!(stalled_batcher.is_flush_lock_free());
        assert!(
            stalled_batcher.has_staged_operations_to_flush(),
            "best-effort timeout must not suppress non-zero exit flush of announced operations"
        );

        stall_task.abort();
        crate::util::evict_cached_channel(&stalled_url);
    }

    #[tokio::test]
    async fn write_batcher_treats_resource_exhausted_and_unauthenticated_as_recoverable() {
        for recoverable in [
            tonic::Code::ResourceExhausted,
            tonic::Code::Unauthenticated,
            tonic::Code::Unavailable,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Aborted,
        ] {
            let status = Status::new(recoverable, "recoverable");
            assert!(
                !is_permanent_rejection(&status),
                "{recoverable:?} must not be treated as a permanent rejection"
            );
        }
        for permanent in [
            tonic::Code::InvalidArgument,
            tonic::Code::FailedPrecondition,
            tonic::Code::PermissionDenied,
            tonic::Code::NotFound,
            tonic::Code::OutOfRange,
            tonic::Code::DataLoss,
        ] {
            let status = Status::new(permanent, "permanent");
            assert!(
                is_permanent_rejection(&status),
                "{permanent:?} should be treated as a permanent rejection"
            );
        }

        let next_code = Arc::new(Mutex::new(None));
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            next_batch_write_error_code: Arc::clone(&next_code),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0xac; 20];
        batcher.stage_file(
            file_id.clone(),
            "retry.txt".to_string(),
            Bytes::from_static(b"retryable"),
        );

        for code in [tonic::Code::ResourceExhausted, tonic::Code::Unauthenticated] {
            *next_code.lock().unwrap() = Some(code);
            let err = batcher
                .flush_objects()
                .await
                .expect_err("injected recoverable error must surface");
            assert!(err.to_string().contains(&format!("{code:?}")));
            assert!(
                batcher.has_pending_writes(),
                "{code:?} must restore staged writes instead of dropping them"
            );
            assert!(!batcher.has_in_flight_writes());
            assert_eq!(
                batcher.get_staged_file(&file_id),
                Some(Bytes::from_static(b"retryable"))
            );
        }

        // Subsequent retry succeeds with the restored payload intact.
        batcher.flush_objects().await.unwrap();
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn write_batcher_in_flight_guard_restores_on_cancellation_and_panic() {
        // Cancellation path: run flush_objects on SHARED_RUNTIME and cancel it via outer timeout.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stalled_url = format!("http://{addr}");
        let stall_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
                std::future::pending::<()>().await;
            }
        });

        let batcher = Arc::new(WriteBatcher::new(&stalled_url, "proj-1", "repo-1"));
        let file_id = vec![0xad; 20];
        batcher.stage_file(
            file_id.clone(),
            "cancel.txt".to_string(),
            Bytes::from_static(b"cancel-me"),
        );

        let batcher_for_cancel = Arc::clone(&batcher);
        run_on_tokio(async move {
            let timed_out = tokio::time::timeout(
                Duration::from_millis(80),
                batcher_for_cancel.flush_objects(),
            )
            .await;
            assert!(
                timed_out.is_err(),
                "outer timeout should cancel hung flush_objects future"
            );
            Ok(())
        })
        .await
        .unwrap();

        assert!(batcher.has_pending_writes());
        assert!(
            !batcher.has_in_flight_writes(),
            "dropping a cancelled flush future must restore in_flight back to staged queues"
        );
        assert_eq!(batcher.staged_file_count(), 1);
        assert_eq!(
            batcher.get_staged_file(&file_id),
            Some(Bytes::from_static(b"cancel-me"))
        );
        assert!(
            batcher.is_flush_lock_free(),
            "dropping a cancelled flush future must release flush_lock"
        );

        stall_task.abort();
        crate::util::evict_cached_channel(&stalled_url);

        // Panic unwind path: verify InFlightGuard restores in_flight so subsequent begin_flush_*
        // observes empty in_flight and does not overwrite or lose writes.
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _drained = {
                let mut state = batcher.state.lock().unwrap();
                state.begin_flush_objects()
            };
            let _guard = InFlightGuard::new(&batcher);
            assert!(batcher.has_in_flight_writes());
            panic!("simulated panic during flush");
        }));
        assert!(panic_res.is_err());
        assert!(!batcher.has_in_flight_writes());
        assert_eq!(batcher.staged_file_count(), 1);
        assert_eq!(
            batcher.get_staged_file(&file_id),
            Some(Bytes::from_static(b"cancel-me"))
        );
        // Next begin_flush_objects must pass debug_assert!(self.in_flight.is_empty()).
        let drained = {
            let mut state = batcher.state.lock().unwrap();
            let d = state.begin_flush_objects();
            state.restore_in_flight();
            d
        };
        assert_eq!(drained.files.len(), 1);
    }

    #[tokio::test]
    async fn write_batcher_stage_file_flushes_all_objects_on_total_bytes_or_object_count() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;

        let tree_entries: Vec<TreeEntry> = (0..10)
            .map(|i| TreeEntry {
                name: format!("entry_{i:02}.rs"),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: vec![0x11; 20],
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
            })
            .collect();
        let tree_est = estimate_tree_bytes("dir", &tree_entries);
        let file_content = Bytes::from_static(b"exact-cap-payload");
        let file_est = estimate_file_bytes("f.txt", &file_content);

        // Set cap to exact sum `tree_est + file_est` so `would_exceed_total_bytes` (`>`) is false
        // and `stage_file` hits `staged_total_bytes >= max_batch_total_bytes`.
        let batcher = Arc::new(
            WriteBatcher::new(&url, "proj-1", "repo-1")
                .with_max_batch_total_bytes(tree_est + file_est),
        );
        batcher.stage_tree(vec![0x22; 20], "dir".to_string(), tree_entries);
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 0);

        batcher
            .stage_file_or_flush(vec![0x33; 20], "f.txt".to_string(), file_content)
            .await
            .unwrap();
        assert_eq!(
            server.batch_write_calls.load(Ordering::SeqCst),
            1,
            "hitting staged_total_bytes in stage_file_or_flush must trigger flush_objects()"
        );
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            0,
            "hitting staged_total_bytes must not call flush_files() leaving trees behind"
        );
        assert!(!batcher.has_pending_writes());

        // Hitting CLIENT_MAX_BATCH_OBJECTS via stage_file returns FlushKind::Objects.
        let obj_cap_batcher = WriteBatcher::new(&url, "proj-1", "repo-1");
        for i in 0..(CLIENT_MAX_BATCH_OBJECTS - 1) {
            let mut tid = vec![0u8; 20];
            tid[..8].copy_from_slice(&(i as u64).to_be_bytes());
            assert!(!obj_cap_batcher.stage_tree(tid, String::new(), Vec::new()));
        }
        assert_eq!(
            obj_cap_batcher.stage_file(
                vec![0xff; 20],
                "last.txt".to_string(),
                Bytes::from_static(b"x")
            ),
            FlushKind::Objects
        );

        // Hitting only CLIENT_MAX_BATCH_FILES returns FlushKind::Files.
        let file_cap_batcher = WriteBatcher::new(&url, "proj-1", "repo-1");
        for i in 0..(CLIENT_MAX_BATCH_FILES - 1) {
            let mut fid = vec![0u8; 20];
            fid[..8].copy_from_slice(&(i as u64).to_be_bytes());
            assert_eq!(
                file_cap_batcher.stage_file(fid, format!("f{i}"), Bytes::from_static(b"a")),
                FlushKind::None
            );
        }
        let mut last_fid = vec![0u8; 20];
        last_fid[..8].copy_from_slice(&(CLIENT_MAX_BATCH_FILES as u64).to_be_bytes());
        assert_eq!(
            file_cap_batcher.stage_file(last_fid, "last".to_string(), Bytes::from_static(b"a")),
            FlushKind::Files
        );
    }

    #[tokio::test]
    async fn write_batcher_oversize_write_files_request_falls_back_to_stream() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(
            WriteBatcher::new(&url, "proj-1", "repo-1").with_max_request_encoded_bytes(32),
        );

        let content = Bytes::from(vec![b'x'; 128]);
        let file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
                .unwrap()
                .as_bytes()
                .to_vec();
        batcher.stage_file(file_id, "oversize.txt".to_string(), content);

        batcher.flush_files().await.unwrap();
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            0,
            "oversize WriteFilesRequest must skip WriteFiles RPC"
        );
        assert_eq!(
            server.write_file_stream_calls.load(Ordering::SeqCst),
            1,
            "oversize WriteFilesRequest must fall back to per-file WriteFileStream"
        );
        assert!(
            batcher.write_files_supported.load(Ordering::Relaxed),
            "size-cap fallback must not mark WriteFiles as UNIMPLEMENTED"
        );
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn write_batcher_stage_commit_sets_commit_id_consistently() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            fail_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let expected_cid = vec![0x5a; 20];
        let mut commit =
            make_test_commit(Vec::new(), jj_server_common::EMPTY_TREE_ID_BYTES.to_vec());
        commit.commit_id.clear();
        batcher.stage_commit(expected_cid.clone(), commit);

        let staged = batcher
            .get_staged_commit(&expected_cid)
            .expect("staged commit must be indexed by commit_id");
        assert_eq!(
            staged.commit_id, expected_cid,
            "stage_commit must populate commit.commit_id to match the staged key"
        );

        // Trigger restore_in_flight (which re-keys by c.commit_id) and confirm retry succeeds.
        let _ = batcher
            .flush_objects()
            .await
            .expect_err("first flush fails transiently");
        assert_eq!(
            batcher
                .get_staged_commit(&expected_cid)
                .expect("restored commit must remain indexed by commit_id")
                .commit_id,
            expected_cid
        );
        batcher.flush_objects().await.unwrap();
        assert!(!batcher.has_pending_writes());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn write_batcher_spills_files_when_files_plus_symlinks_exceed_max_batch_file_bytes() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let mut file_ids = Vec::new();
        for i in 0u8..16 {
            let mut content = vec![b'a'; INLINE_BATCH_FILE_MAX_BYTES];
            content[0] = i;
            let file_id =
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
                    .unwrap()
                    .as_bytes()
                    .to_vec();
            batcher.stage_file(
                file_id.clone(),
                format!("f{i:02}.bin"),
                Bytes::from(content),
            );
            file_ids.push(file_id);
        }

        let sym_target = "target.txt".to_string();
        let sym_id = gix::objs::compute_hash(
            gix::hash::Kind::Sha1,
            gix::objs::Kind::Blob,
            sym_target.as_bytes(),
        )
        .unwrap()
        .as_bytes()
        .to_vec();
        batcher.stage_symlink(sym_id.clone(), "lnk".to_string(), sym_target);

        // Reference the 16th (spilled) file and the symlink to verify bottom-up ordering.
        let tree_id = vec![0x77; 20];
        batcher.stage_tree(
            tree_id.clone(),
            String::new(),
            vec![
                TreeEntry {
                    name: "f15.bin".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: file_ids[15].clone(),
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                },
                TreeEntry {
                    name: "lnk".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
                    }),
                },
            ],
        );

        batcher.flush_objects().await.unwrap();
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            1,
            "16th 1 MiB file must spill into overflow WriteFiles when a symlink is staged"
        );
        assert_eq!(
            server.batch_write_calls.load(Ordering::SeqCst),
            1,
            "remaining 15 files, symlink, and tree must flush via BatchWrite"
        );
        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.write_symlink_calls.load(Ordering::SeqCst), 0);
        assert!(batcher.batch_write_supported.load(Ordering::Relaxed));
        assert!(!batcher.has_pending_writes());
        let stored_files = server.stored_files.lock().unwrap();
        for fid in &file_ids {
            assert!(stored_files.contains(fid));
        }
        assert!(server.stored_symlinks.lock().unwrap().contains(&sym_id));
        assert!(server.stored_trees.lock().unwrap().contains(&tree_id));
    }

    #[tokio::test]
    async fn write_batcher_oversize_symlink_payload_falls_back_without_disabling_batch_write() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let small_content = Bytes::from_static(b"small-file");
        let small_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &small_content)
                .unwrap()
                .as_bytes()
                .to_vec();
        batcher.stage_file(
            small_file_id.clone(),
            "small.txt".to_string(),
            small_content,
        );

        // Two symlinks whose combined target length exceeds MAX_BATCH_FILE_BYTES (16 MiB).
        let half_plus_one = (jj_server_common::MAX_BATCH_FILE_BYTES / 2) + 1;
        let mut sym_ids = Vec::new();
        for (idx, ch) in ['a', 'b'].into_iter().enumerate() {
            let target = ch.to_string().repeat(half_plus_one);
            let sym_id = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Blob,
                target.as_bytes(),
            )
            .unwrap()
            .as_bytes()
            .to_vec();
            batcher.stage_symlink(sym_id.clone(), format!("big_link_{idx}"), target);
            sym_ids.push(sym_id);
        }

        batcher.flush_objects().await.unwrap();
        assert_eq!(
            server.batch_write_calls.load(Ordering::SeqCst),
            0,
            "oversize symlink payload must skip BatchWrite"
        );
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            1,
            "staged file should still spill cleanly to WriteFiles"
        );
        assert_eq!(
            server.write_symlink_calls.load(Ordering::SeqCst),
            2,
            "oversize symlinks must fall back to per-symlink WriteSymlink RPCs"
        );
        assert!(
            batcher.batch_write_supported.load(Ordering::Relaxed),
            "size-cap fallback must not clear batch_write_supported"
        );
        assert!(!batcher.has_pending_writes());
        assert!(server.stored_files.lock().unwrap().contains(&small_file_id));
        for sid in &sym_ids {
            assert!(server.stored_symlinks.lock().unwrap().contains(sid));
        }

        // Subsequent normal batch still uses BatchWrite.
        let next_content = Bytes::from_static(b"after-fallback");
        let next_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &next_content)
                .unwrap()
                .as_bytes()
                .to_vec();
        batcher.stage_file(next_file_id, "next.txt".to_string(), next_content);
        batcher.flush_objects().await.unwrap();
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn write_batcher_single_file_over_max_batch_file_bytes_falls_back_to_stream() {
        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let huge_content = Bytes::from(vec![b'z'; jj_server_common::MAX_BATCH_FILE_BYTES + 1]);
        let huge_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &huge_content)
                .unwrap()
                .as_bytes()
                .to_vec();
        let small_content = Bytes::from_static(b"small");
        let small_file_id =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &small_content)
                .unwrap()
                .as_bytes()
                .to_vec();

        // Direct stage_file bypasses JjServerBackend's 1 MiB threshold; flush_files must
        // stream the >16 MiB file via WriteFileStream while still batching normal files.
        batcher.stage_file(
            huge_file_id.clone(),
            "huge.bin".to_string(),
            huge_content.clone(),
        );
        batcher.stage_file(
            small_file_id.clone(),
            "small.txt".to_string(),
            small_content,
        );
        batcher.flush_files().await.unwrap();

        assert_eq!(
            server.write_file_stream_calls.load(Ordering::SeqCst),
            1,
            "single >16 MiB file must fall back directly to WriteFileStream"
        );
        assert_eq!(
            server.write_files_calls.load(Ordering::SeqCst),
            1,
            "small file chunk must still use WriteFiles"
        );
        assert!(
            batcher.write_files_supported.load(Ordering::Relaxed),
            "size-cap fallback must not clear write_files_supported"
        );
        assert!(!batcher.has_pending_writes());
        assert!(server.stored_files.lock().unwrap().contains(&huge_file_id));
        assert!(server.stored_files.lock().unwrap().contains(&small_file_id));

        // Same >16 MiB file flushed via flush_objects alongside a symlink spills to
        // WriteFileStream while the symlink uses BatchWrite.
        let sym_target = "ref.txt".to_string();
        let sym_id = gix::objs::compute_hash(
            gix::hash::Kind::Sha1,
            gix::objs::Kind::Blob,
            sym_target.as_bytes(),
        )
        .unwrap()
        .as_bytes()
        .to_vec();
        batcher.stage_file(huge_file_id, "huge2.bin".to_string(), huge_content);
        batcher.stage_symlink(sym_id, "ref".to_string(), sym_target);
        batcher.flush_objects().await.unwrap();

        assert_eq!(server.write_file_stream_calls.load(Ordering::SeqCst), 2);
        assert_eq!(server.write_files_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 1);
        assert!(batcher.write_files_supported.load(Ordering::Relaxed));
        assert!(batcher.batch_write_supported.load(Ordering::Relaxed));
        assert!(!batcher.has_pending_writes());
    }

    #[tokio::test]
    async fn write_batcher_external_runtime_cancellation_aborts_flush_and_restores_in_flight() {
        assert!(
            !crate::util::is_on_shared_runtime(),
            "test must run on an external Tokio runtime, not SHARED_RUNTIME"
        );

        let server = CountingMockServer {
            support_batch_write: true,
            support_write_files: true,
            support_publish_op: true,
            enforce_dependencies: true,
            stall_next_batch_write: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        };
        let url = spawn_counting_server(server.clone()).await;
        let batcher = Arc::new(WriteBatcher::new(&url, "proj-1", "repo-1"));

        let file_id = vec![0x91; 20];
        let sym_id = vec![0x92; 20];
        let tree_id = vec![0x93; 20];
        let commit_id = vec![0x94; 20];
        batcher.stage_file(
            file_id.clone(),
            "a.txt".to_string(),
            Bytes::from_static(b"restore-me"),
        );
        batcher.stage_symlink(sym_id.clone(), "lnk".to_string(), "a.txt".to_string());
        batcher.stage_tree(
            tree_id.clone(),
            String::new(),
            vec![
                TreeEntry {
                    name: "a.txt".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: file_id.clone(),
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                },
                TreeEntry {
                    name: "lnk".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
                    }),
                },
            ],
        );
        batcher.stage_commit(
            commit_id.clone(),
            make_test_commit(commit_id.clone(), tree_id.clone()),
        );

        // Drive flush_objects until the first BatchWrite RPC is stalled in flight on
        // SHARED_RUNTIME, then cancel the owned future via tokio::time::timeout.
        let mut flush_fut = Box::pin(batcher.flush_objects());
        let stalled = server.batch_write_stalled.notified();
        tokio::pin!(stalled);
        tokio::select! {
            res = &mut flush_fut => panic!("first flush should stall in BatchWrite, got {res:?}"),
            () = &mut stalled => {}
        }
        assert!(batcher.has_in_flight_writes());
        assert!(!batcher.is_flush_lock_free());

        let timed_out = tokio::time::timeout(Duration::from_millis(20), flush_fut).await;
        assert!(
            timed_out.is_err(),
            "outer timeout on external runtime must cancel the stalled flush"
        );

        // The aborted task must unwind, restore in_flight before releasing flush_lock, and
        // allow the next flush to succeed with all restored objects.
        tokio::time::timeout(Duration::from_secs(5), batcher.flush_objects())
            .await
            .expect("subsequent flush must not wedge waiting on a detached task's flush_lock")
            .expect("subsequent flush must succeed with all restored objects");

        assert!(!batcher.has_pending_writes());
        assert!(!batcher.has_in_flight_writes());
        assert!(batcher.is_flush_lock_free());
        assert_eq!(server.batch_write_calls.load(Ordering::SeqCst), 2);
        assert!(server.stored_files.lock().unwrap().contains(&file_id));
        assert!(server.stored_symlinks.lock().unwrap().contains(&sym_id));
        assert!(server.stored_trees.lock().unwrap().contains(&tree_id));
        assert!(server.stored_commits.lock().unwrap().contains(&commit_id));
    }
}
