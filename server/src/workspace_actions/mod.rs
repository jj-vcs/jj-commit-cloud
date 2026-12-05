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

//! Thin-client `jj_server.v1.Workspaces` and `jj_server.v1.Admin` services running `jj_lib`
//! in-process against [`CompositeStore`].
//!
//! # Authority and Crash-Safety Ordering
//! A workspace's `@` is the View's `wc_commit_ids[name]`, and `MetadataStore`'s `Workspaces`
//! table is kept in sync on `OpenWorkspace`, `RunActions`, snapshotting `Query`, and
//! `CloseWorkspace`.
//!
//! # Concurrency and Merge Invariants
//! Each mutation loads the single operation head (merging divergent heads first while honoring
//! `ReconcileKillSwitch`) and publishes by compare-and-swap on that head; a CAS loss reloads and
//! re-runs the whole request, so concurrent `OpenWorkspace` calls on different replicas converge
//! on one `@` and one head.
//!
//! # Cross-Process and RPC Boundaries
//! All implemented RPCs (`OpenWorkspace`, `RunActions`, `Query`, `Checkout`, `CloseWorkspace`,
//! `ReadTree`, `ReadBlob`, and `Admin`) are stateless across replicas; one-round-trip snapshots
//! use `inline_changes`. `WriteChanges` and `min_seq > 0` exist only for legacy demo compatibility
//! and return `UNIMPLEMENTED`. `ReadonlyRepo` is `!Send`, so `jj_lib` work runs on Tokio's
//! blocking pool behind a bounded semaphore.

mod actions;
mod admin;
mod engine;
mod query;
mod revset_eval;
mod snapshot;
#[cfg(test)]
mod tests;

pub use admin::JjServerAdminService;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use futures::TryStreamExt as _;
use jj_lib::backend::{CommitId, TreeId};
use jj_lib::commit::Commit;
use jj_lib::hex_util::encode_reverse_hex;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_walk;
use jj_lib::operation::Operation;
use jj_lib::ref_name::{WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::transaction::Transaction;
use jj_server_common::backend::tree_value;
use jj_server_common::v1::workspaces_server::Workspaces;
use jj_server_common::v1::{
    ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest,
    CloseWorkspaceResponse, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
    QueryResponse, ReadBlobRequest, ReadBlobResponse, ReadTreeRequest, ReadTreeResponse,
    RunActionsRequest, RunActionsResponse, TreeEntry as WsTreeEntry, TreeEntryKind,
    WriteChangesRequest, WriteChangesResponse, action,
};

use self::actions::{
    ActionBatchOutcome, execute_action, get_or_create_wc_commit, run_commit_with_snapshotted_tree,
};
use self::engine::{
    MAX_PUBLISH_ATTEMPTS, RepoCache, RepoContext, RepoWriteLocks, backend_status, cas_backoff,
    is_cas_conflict, repo_index_dir, run_jj_blocking,
};
use self::query::ParsedQuery;
use self::revset_eval::{
    ensure_foreign_commits_indexed, evaluate_single_commit, parse_safe_repo_path,
    write_commit_dedup,
};
use self::snapshot::{
    InlineChangeKind, MAX_DIFF_CHANGE_ENTRIES, PreparedInlineChange, apply_inline_changes_to_tree,
    collect_conflicted_paths, diff_trees_to_changes,
};
use crate::auth::{AuthorizedStoreFactory, CallerIdentity, CallerKind, CommitTokenScope};
use crate::backend::validate_identifier;
use crate::hash_utils::try_compute_git_blob_hash;
use crate::metrics::ServerMetrics;
use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode, quarantine_status};

/// Maximum byte size of a single inline file in `inline_changes` (1 MiB).
/// Larger files must be pre-uploaded via `BackendService.WriteFile`/`WriteFileStream` and
/// referenced by `ChangeEntry.file_id`. Symlink targets are capped separately at
/// `jj_server_common::MAX_REPO_PATH_BYTES` (4,096 bytes).
pub const MAX_INLINE_FILE_BYTES: usize = 1024 * 1024;
/// Maximum total inline content bytes across all entries in one request (100 MiB).
pub const MAX_INLINE_TOTAL_BYTES: usize = 100 * 1024 * 1024;
/// Maximum number of entries in `inline_changes` per request.
pub const MAX_INLINE_CHANGES: usize = 10_000;
/// Maximum number of concurrent inline blob/symlink store writes per request.
const INLINE_PERSIST_CONCURRENCY: usize = 32;

/// Tunables for the thin-client workspace service.
#[derive(Clone, Debug)]
pub struct WorkspacesConfig {
    /// Optional replica-local cache directory for per-repository `DefaultIndexStore` segments.
    /// When `None`, a randomized `0o700` temporary directory is created per service instance.
    pub index_dir: Option<PathBuf>,
    /// Per-repository op-head reconciliation kill switch (honored on mutations and merges).
    pub kill_switch: ReconcileKillSwitch,
    /// Maximum gRPC message size in bytes used to bound tree-diff and ReadTree materialization.
    pub max_message_bytes: usize,
    /// Opt-in capacity of the per-caller single-head `ReadonlyRepo` LRU cache (`0` disables it
    /// so server caches stay per-request by default).
    pub repo_cache_entries: usize,
}

impl Default for WorkspacesConfig {
    fn default() -> Self {
        Self {
            index_dir: None,
            kill_switch: ReconcileKillSwitch::new(),
            max_message_bytes: jj_server_common::MAX_GRPC_MESSAGE_BYTES,
            repo_cache_entries: 0,
        }
    }
}

const DIGEST_LEN: usize = jj_server_common::TREE_ID_LENGTH;
const _: () = assert!(jj_server_common::TREE_ID_LENGTH == jj_server_common::FILE_ID_LENGTH);

#[derive(Default)]
struct CompactDigestSet {
    fixed: Box<[[u8; DIGEST_LEN]]>,
    other: Box<[Box<[u8]>]>,
}

impl CompactDigestSet {
    fn from_sets(fixed: HashSet<[u8; DIGEST_LEN]>, other: HashSet<Vec<u8>>) -> Self {
        let mut fixed_vec: Vec<[u8; DIGEST_LEN]> = fixed.into_iter().collect();
        fixed_vec.sort_unstable();
        let mut other_vec: Vec<Box<[u8]>> = other.into_iter().map(Vec::into_boxed_slice).collect();
        other_vec.sort_unstable();
        Self {
            fixed: fixed_vec.into_boxed_slice(),
            other: other_vec.into_boxed_slice(),
        }
    }

    fn contains(&self, id: &[u8]) -> bool {
        if let Ok(arr) = <[u8; DIGEST_LEN]>::try_from(id) {
            self.fixed.binary_search(&arr).is_ok()
        } else {
            self.other
                .binary_search_by(|entry| entry.as_ref().cmp(id))
                .is_ok()
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.fixed.len() + self.other.len()
    }

    fn estimated_bytes(&self) -> usize {
        let fixed_bytes = self
            .fixed
            .len()
            .saturating_mul(std::mem::size_of::<[u8; DIGEST_LEN]>());
        let other_bytes = self
            .other
            .len()
            .saturating_mul(std::mem::size_of::<Box<[u8]>>())
            .saturating_add(self.other.iter().map(|entry| entry.len()).sum::<usize>());
        fixed_bytes.saturating_add(other_bytes)
    }
}

#[derive(Default)]
struct DigestSetBuilder {
    fixed: HashSet<[u8; DIGEST_LEN]>,
    other: HashSet<Vec<u8>>,
}

impl DigestSetBuilder {
    fn len(&self) -> usize {
        self.fixed.len() + self.other.len()
    }

    fn contains(&self, id: &[u8]) -> bool {
        if let Ok(arr) = <[u8; DIGEST_LEN]>::try_from(id) {
            self.fixed.contains(&arr)
        } else {
            self.other.contains(id)
        }
    }

    fn insert(&mut self, id: Vec<u8>) {
        if let Ok(arr) = <[u8; DIGEST_LEN]>::try_from(id.as_slice()) {
            self.fixed.insert(arr);
        } else {
            self.other.insert(id);
        }
    }

    fn finish(self) -> CompactDigestSet {
        CompactDigestSet::from_sets(self.fixed, self.other)
    }
}

#[derive(Default)]
struct CommitReachableObjects {
    trees: CompactDigestSet,
    blobs: CompactDigestSet,
}

impl CommitReachableObjects {
    fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.trees.estimated_bytes())
            .saturating_add(self.blobs.estimated_bytes())
    }
}

struct CommitScopeCache {
    entries: lru::LruCache<CommitTokenScope, (Arc<CommitReachableObjects>, usize)>,
    total_bytes: usize,
    max_bytes: usize,
}

impl CommitScopeCache {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: lru::LruCache::new(NonZeroUsize::new(max_entries).expect("max_entries > 0")),
            total_bytes: 0,
            max_bytes,
        }
    }

    fn get(&mut self, scope: &CommitTokenScope) -> Option<Arc<CommitReachableObjects>> {
        self.entries.get(scope).map(|(obj, _)| Arc::clone(obj))
    }

    fn put(&mut self, scope: CommitTokenScope, value: Arc<CommitReachableObjects>) -> bool {
        let bytes = value.estimated_bytes();
        if let Some((_, old_bytes)) = self.entries.pop(&scope) {
            self.total_bytes = self.total_bytes.saturating_sub(old_bytes);
        }
        if bytes > self.max_bytes {
            return false;
        }
        while self.total_bytes.saturating_add(bytes) > self.max_bytes
            || self.entries.len() >= self.entries.cap().get()
        {
            let Some((_, (_, evicted_bytes))) = self.entries.pop_lru() else {
                break;
            };
            self.total_bytes = self.total_bytes.saturating_sub(evicted_bytes);
        }
        if let Some((_, (_, evicted_bytes))) = self.entries.push(scope, (value, bytes)) {
            self.total_bytes = self.total_bytes.saturating_sub(evicted_bytes);
        }
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        true
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    fn total_bytes(&self) -> usize {
        self.total_bytes
    }
}

type CommitScopeFlightResult = Result<Arc<CommitReachableObjects>, (tonic::Code, String)>;

struct InFlightCommitScopeWalk {
    id: u64,
    rx: tokio::sync::watch::Receiver<Option<CommitScopeFlightResult>>,
}

struct CommitScopeFlightGuard<'a> {
    in_flight: &'a Mutex<HashMap<CommitTokenScope, InFlightCommitScopeWalk>>,
    scope: CommitTokenScope,
    flight_id: u64,
    tx: Option<tokio::sync::watch::Sender<Option<CommitScopeFlightResult>>>,
    removed: bool,
}

impl CommitScopeFlightGuard<'_> {
    fn remove_from_map(&mut self) {
        if self.removed {
            return;
        }
        self.removed = true;
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map
            .get(&self.scope)
            .is_some_and(|entry| entry.id == self.flight_id)
        {
            map.remove(&self.scope);
        }
    }

    fn complete(mut self, result: CommitScopeFlightResult) {
        self.remove_from_map();
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(result));
        }
    }
}

impl Drop for CommitScopeFlightGuard<'_> {
    fn drop(&mut self) {
        self.remove_from_map();
    }
}

const COMMIT_SCOPE_CACHE_CAPACITY: usize = 256;
const MAX_COMMIT_SCOPE_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_COMMIT_SCOPE_TREES: usize = 100_000;
const MAX_COMMIT_SCOPE_BLOBS: usize = 1_000_000;
const MAX_ACTIONS_PER_REQUEST: usize = 256;

enum QueueTreeId {
    Fixed([u8; DIGEST_LEN]),
    Other(Vec<u8>),
}

impl QueueTreeId {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Fixed(arr) => arr.as_slice(),
            Self::Other(vec) => vec.as_slice(),
        }
    }
}

fn push_reachable_tree(
    trees: &mut DigestSetBuilder,
    queue_fixed: &mut Vec<[u8; DIGEST_LEN]>,
    queue_other: &mut Vec<Vec<u8>>,
    tid: Vec<u8>,
    max_trees: usize,
) -> Result<(), tonic::Status> {
    if trees.contains(&tid) {
        return Ok(());
    }
    if trees.len() >= max_trees {
        return Err(tonic::Status::resource_exhausted(format!(
            "commit-scoped tree walk exceeded {max_trees} trees"
        )));
    }
    if let Ok(arr) = <[u8; DIGEST_LEN]>::try_from(tid.as_slice()) {
        trees.fixed.insert(arr);
        queue_fixed.push(arr);
    } else {
        trees.other.insert(tid.clone());
        queue_other.push(tid);
    }
    Ok(())
}

fn push_reachable_blob(
    blobs: &mut DigestSetBuilder,
    blob_id: Vec<u8>,
    max_blobs: usize,
) -> Result<(), tonic::Status> {
    if blobs.contains(&blob_id) {
        return Ok(());
    }
    if blobs.len() >= max_blobs {
        return Err(tonic::Status::resource_exhausted(format!(
            "commit-scoped tree walk exceeded {max_blobs} blobs"
        )));
    }
    blobs.insert(blob_id);
    Ok(())
}

async fn collect_reachable_objects_capped(
    composite: &crate::store::CompositeStore,
    project_id: &str,
    seed_trees: Vec<Vec<u8>>,
    max_trees: usize,
    max_blobs: usize,
) -> Result<CommitReachableObjects, tonic::Status> {
    let mut trees = DigestSetBuilder::default();
    let mut blobs = DigestSetBuilder::default();
    trees.fixed.insert(jj_server_common::EMPTY_TREE_ID_BYTES);
    let mut queue_fixed: Vec<[u8; DIGEST_LEN]> = Vec::new();
    let mut queue_other: Vec<Vec<u8>> = Vec::new();
    for tid in seed_trees {
        push_reachable_tree(
            &mut trees,
            &mut queue_fixed,
            &mut queue_other,
            tid,
            max_trees,
        )?;
    }

    while let Some(tree_id) = queue_fixed
        .pop()
        .map(QueueTreeId::Fixed)
        .or_else(|| queue_other.pop().map(QueueTreeId::Other))
    {
        let tree_slice = tree_id.as_slice();
        if tree_slice == jj_server_common::EMPTY_TREE_ID_BYTES {
            continue;
        }
        let entries = composite
            .get_tree(project_id, tree_slice)
            .await
            .map_err(tonic::Status::from)?;
        for entry in entries {
            match entry.value.and_then(|v| v.value) {
                Some(tree_value::Value::TreeId(sub_id)) => {
                    push_reachable_tree(
                        &mut trees,
                        &mut queue_fixed,
                        &mut queue_other,
                        sub_id,
                        max_trees,
                    )?;
                }
                Some(tree_value::Value::File(file)) => {
                    push_reachable_blob(&mut blobs, file.id, max_blobs)?;
                }
                Some(
                    tree_value::Value::SymlinkId(_)
                    | tree_value::Value::ConflictId(_)
                    | tree_value::Value::GitSubmoduleId(_),
                )
                | None => {}
            }
        }
    }

    Ok(CommitReachableObjects {
        trees: trees.finish(),
        blobs: blobs.finish(),
    })
}

#[cfg(test)]
async fn collect_reachable_trees_capped(
    composite: &crate::store::CompositeStore,
    project_id: &str,
    seed_trees: Vec<Vec<u8>>,
    max_trees: usize,
) -> Result<CommitReachableObjects, tonic::Status> {
    collect_reachable_objects_capped(
        composite,
        project_id,
        seed_trees,
        max_trees,
        MAX_COMMIT_SCOPE_BLOBS,
    )
    .await
}

enum SeedTreesOutcome {
    Matched,
    SeedTrees(Vec<Vec<u8>>),
}

async fn resolve_commit_scope_seed_trees(
    composite: &crate::store::CompositeStore,
    scope: &CommitTokenScope,
    fast_match_tree_id: Option<&[u8]>,
) -> Result<SeedTreesOutcome, tonic::Status> {
    let commit_bytes = hex::decode(&scope.commit_id)
        .map_err(|_| tonic::Status::unauthenticated("invalid commit_id in commit-scoped token"))?;
    let mut seed_trees: Vec<Vec<u8>> = Vec::new();
    if let Some(base_tree_hex) = scope.base_tree_id.as_deref() {
        let base_tree_bytes = hex::decode(base_tree_hex).map_err(|_| {
            tonic::Status::unauthenticated("invalid base_tree_id in commit-scoped token")
        })?;
        if fast_match_tree_id == Some(base_tree_bytes.as_slice()) {
            return Ok(SeedTreesOutcome::Matched);
        }
        seed_trees.push(base_tree_bytes);
    }
    if commit_bytes != jj_server_common::ROOT_COMMIT_ID_BYTES {
        let commit = composite
            .get_commit(&scope.project_id, &commit_bytes)
            .await
            .map_err(tonic::Status::from)?;
        for root_tid in commit.root_tree_id {
            if !root_tid.is_empty() {
                if fast_match_tree_id == Some(root_tid.as_slice()) {
                    return Ok(SeedTreesOutcome::Matched);
                }
                seed_trees.push(root_tid);
            }
        }
    }
    if let Some(base_commit_hex) = scope.base_commit_id.as_deref() {
        let base_commit_bytes = hex::decode(base_commit_hex).map_err(|_| {
            tonic::Status::unauthenticated("invalid base_commit_id in commit-scoped token")
        })?;
        if base_commit_bytes != jj_server_common::ROOT_COMMIT_ID_BYTES {
            let base_commit = composite
                .get_commit(&scope.project_id, &base_commit_bytes)
                .await
                .map_err(tonic::Status::from)?;
            for root_tid in base_commit.root_tree_id {
                if !root_tid.is_empty() {
                    if fast_match_tree_id == Some(root_tid.as_slice()) {
                        return Ok(SeedTreesOutcome::Matched);
                    }
                    seed_trees.push(root_tid);
                }
            }
        }
    }
    Ok(SeedTreesOutcome::SeedTrees(seed_trees))
}

struct Inner {
    authorizer: AuthorizedStoreFactory,
    metrics: ServerMetrics,
    repo_cache: Arc<RepoCache>,
    commit_scope_cache: Mutex<CommitScopeCache>,
    commit_scope_in_flight: Mutex<HashMap<CommitTokenScope, InFlightCommitScopeWalk>>,
    next_commit_scope_flight_id: AtomicU64,
    repo_write_locks: RepoWriteLocks,
    index_dir: PathBuf,
    _owned_index_dir: Option<Arc<tempfile::TempDir>>,
    kill_switch: ReconcileKillSwitch,
    max_message_bytes: usize,
}

impl Inner {
    fn get_cached_commit_scope(
        &self,
        scope: &CommitTokenScope,
    ) -> Option<Arc<CommitReachableObjects>> {
        self.commit_scope_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(scope)
    }

    fn insert_cached_commit_scope(
        &self,
        scope: CommitTokenScope,
        reachable: Arc<CommitReachableObjects>,
    ) {
        self.commit_scope_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .put(scope, reachable);
    }

    async fn is_tree_authorized_for_commit_scope(
        &self,
        composite: &crate::store::CompositeStore,
        scope: &CommitTokenScope,
        tree_id: &[u8],
    ) -> Result<bool, tonic::Status> {
        if tree_id == jj_server_common::EMPTY_TREE_ID_BYTES {
            return Ok(true);
        }
        if let Some(cached) = self.get_cached_commit_scope(scope) {
            return Ok(cached.trees.contains(tree_id));
        }

        let seed_trees =
            match resolve_commit_scope_seed_trees(composite, scope, Some(tree_id)).await? {
                SeedTreesOutcome::Matched => return Ok(true),
                SeedTreesOutcome::SeedTrees(seeds) => seeds,
            };

        let reachable = self
            .load_commit_reachable_objects_with_seeds(composite, scope, Some(seed_trees))
            .await?;
        Ok(reachable.trees.contains(tree_id))
    }

    async fn load_commit_reachable_objects(
        &self,
        composite: &crate::store::CompositeStore,
        scope: &CommitTokenScope,
    ) -> Result<Arc<CommitReachableObjects>, tonic::Status> {
        self.load_commit_reachable_objects_with_seeds(composite, scope, None)
            .await
    }

    async fn load_commit_reachable_objects_with_seeds(
        &self,
        composite: &crate::store::CompositeStore,
        scope: &CommitTokenScope,
        mut prefetched_seeds: Option<Vec<Vec<u8>>>,
    ) -> Result<Arc<CommitReachableObjects>, tonic::Status> {
        loop {
            if let Some(cached) = self.get_cached_commit_scope(scope) {
                return Ok(cached);
            }

            let flight_role = {
                let mut in_flight = self
                    .commit_scope_in_flight
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(existing) = in_flight.get(scope) {
                    Err(existing.rx.clone())
                } else {
                    let flight_id = self
                        .next_commit_scope_flight_id
                        .fetch_add(1, Ordering::Relaxed);
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    in_flight.insert(scope.clone(), InFlightCommitScopeWalk { id: flight_id, rx });
                    Ok(CommitScopeFlightGuard {
                        in_flight: &self.commit_scope_in_flight,
                        scope: scope.clone(),
                        flight_id,
                        tx: Some(tx),
                        removed: false,
                    })
                }
            };

            match flight_role {
                Err(mut rx) => {
                    let coalesced = loop {
                        if let Some(res) = rx.borrow_and_update().clone() {
                            break Some(res);
                        }
                        let changed = match crate::resilience::remaining_rpc_deadline() {
                            Some(rem) if rem.is_zero() => {
                                return Err(tonic::Status::deadline_exceeded(
                                    "gRPC deadline expired waiting for commit scope walk",
                                ));
                            }
                            Some(rem) => match tokio::time::timeout(rem, rx.changed()).await {
                                Ok(res) => res,
                                Err(_) => {
                                    return Err(tonic::Status::deadline_exceeded(
                                        "gRPC deadline exceeded waiting for commit scope walk",
                                    ));
                                }
                            },
                            None => rx.changed().await,
                        };
                        if changed.is_err() {
                            break rx.borrow_and_update().clone();
                        }
                    };
                    if let Some(res) = coalesced {
                        return res.map_err(|(code, msg)| tonic::Status::new(code, msg));
                    }
                }
                Ok(guard) => {
                    if let Some(cached) = self.get_cached_commit_scope(scope) {
                        guard.complete(Ok(Arc::clone(&cached)));
                        return Ok(cached);
                    }

                    let seed_trees = match prefetched_seeds.take() {
                        Some(seeds) => seeds,
                        None => match resolve_commit_scope_seed_trees(composite, scope, None).await
                        {
                            Ok(SeedTreesOutcome::SeedTrees(seeds)) => seeds,
                            Ok(SeedTreesOutcome::Matched) => {
                                unreachable!("fast_match_tree_id is None")
                            }
                            Err(status) => {
                                if matches!(
                                    status.code(),
                                    tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
                                ) {
                                    drop(guard);
                                } else {
                                    guard.complete(Err((
                                        status.code(),
                                        status.message().to_string(),
                                    )));
                                }
                                return Err(status);
                            }
                        },
                    };

                    match collect_reachable_objects_capped(
                        composite,
                        &scope.project_id,
                        seed_trees,
                        MAX_COMMIT_SCOPE_TREES,
                        MAX_COMMIT_SCOPE_BLOBS,
                    )
                    .await
                    {
                        Ok(reachable) => {
                            let arc = Arc::new(reachable);
                            self.insert_cached_commit_scope(scope.clone(), Arc::clone(&arc));
                            guard.complete(Ok(Arc::clone(&arc)));
                            return Ok(arc);
                        }
                        Err(status) => {
                            if matches!(
                                status.code(),
                                tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
                            ) {
                                drop(guard);
                            } else {
                                guard.complete(Err((status.code(), status.message().to_string())));
                            }
                            return Err(status);
                        }
                    }
                }
            }
        }
    }

    pub(super) async fn cleanup_deleted_repo_locked(
        &self,
        _guard: &tokio::sync::OwnedMutexGuard<()>,
        repo_id: &str,
        deleted: bool,
        expected_project: Option<&str>,
        candidate_projects: &[String],
    ) {
        let mut cache_projects: Vec<&str> = Vec::with_capacity(candidate_projects.len() + 1);
        for p in candidate_projects {
            if !cache_projects.contains(&p.as_str()) {
                cache_projects.push(p.as_str());
            }
        }
        if let Some(exp) = expected_project
            && !cache_projects.contains(&exp)
        {
            cache_projects.push(exp);
        }

        let cached_projects = if expected_project.is_some() {
            self.repo_cache
                .invalidate_repo_projects(repo_id, &cache_projects);
            Vec::new()
        } else {
            self.repo_cache.invalidate_repo(repo_id)
        };

        // Check the authoritative repository binding (uncached) so a concurrent re-registration
        // under another project never loses its live index directory.
        let live_project = self
            .authorizer
            .authorize_read_identity(None)
            .composite_store()
            .get_repo_project_id_uncached(repo_id)
            .await;

        let mut index_projects: Vec<String> = Vec::new();
        if let Some(exp) = expected_project {
            let is_live_in_expected = matches!(&live_project, Ok(Some(live)) if live == exp);
            let can_remove = !is_live_in_expected && (deleted || live_project.is_ok());
            if can_remove {
                index_projects.push(exp.to_string());
            }
        } else {
            match &live_project {
                Ok(live) => {
                    for p in candidate_projects.iter().chain(cached_projects.iter()) {
                        if live.as_deref() != Some(p.as_str())
                            && !index_projects.iter().any(|existing| existing == p)
                        {
                            index_projects.push(p.clone());
                        }
                    }
                }
                Err(_) if deleted => {
                    for p in candidate_projects {
                        if !index_projects.iter().any(|existing| existing == p) {
                            index_projects.push(p.clone());
                        }
                    }
                }
                Err(_) => {}
            }
        }

        for project in &index_projects {
            let dir = repo_index_dir(&self.index_dir, project, repo_id);
            let _ = tokio::fs::remove_dir_all(dir).await;
        }

        if expected_project.is_some() {
            self.repo_cache
                .invalidate_repo_projects(repo_id, &cache_projects);
        } else if matches!(&live_project, Ok(Some(_))) {
            let removed_refs: Vec<&str> = index_projects.iter().map(String::as_str).collect();
            if !removed_refs.is_empty() {
                self.repo_cache
                    .invalidate_repo_projects(repo_id, &removed_refs);
            }
        } else {
            let _ = self.repo_cache.invalidate_repo(repo_id);
        }
    }
}

/// Lightweight handle for synchronizing repository deletion with the thin-client `Workspaces`
/// service's per-repo lock, `RepoCache`, and replica-local index cache.
#[derive(Clone)]
pub struct WorkspaceRepoCleanup {
    inner: Arc<Inner>,
}

impl WorkspaceRepoCleanup {
    /// Acquires the per-repository write lock used by thin-client workspace operations so
    /// database deletion and local cache/index eviction cannot race in-flight workspace writes,
    /// respecting the active gRPC deadline.
    pub(crate) async fn lock_repo_for_delete(
        &self,
        repo_id: &str,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, tonic::Status> {
        self.inner.repo_write_locks.lock_repo_write(repo_id).await
    }

    /// Evicts cached `ReadonlyRepo` entries and replica-local index directories for a deleted
    /// repository while the caller holds [`Self::lock_repo_for_delete`].
    pub(crate) async fn cleanup_deleted_repo_locked(
        &self,
        guard: &tokio::sync::OwnedMutexGuard<()>,
        repo_id: &str,
        deleted: bool,
        expected_project: Option<&str>,
        candidate_projects: &[String],
    ) {
        self.inner
            .cleanup_deleted_repo_locked(
                guard,
                repo_id,
                deleted,
                expected_project,
                candidate_projects,
            )
            .await;
    }

    /// Evicts cached `ReadonlyRepo` entries for `(project_id, repo_id)` without touching
    /// replica-local index directories (for example, after a `FailedPrecondition` project
    /// mismatch on delete).
    pub(crate) fn invalidate_repo_project_cache(&self, repo_id: &str, project_id: &str) {
        self.inner
            .repo_cache
            .invalidate_repo_projects(repo_id, &[project_id]);
    }
}

/// `jj_server.v1.Workspaces` implementation.
#[derive(Clone)]
pub struct JjServerWorkspacesService {
    inner: Arc<Inner>,
}

const DEFAULT_WORKSPACE_NAME: &str = "default";

fn caller_identity<T>(request: &tonic::Request<T>) -> Option<CallerIdentity> {
    request.extensions().get::<CallerIdentity>().cloned()
}

pub(super) fn reject_commit_scoped<T>(request: &tonic::Request<T>) -> Result<(), tonic::Status> {
    if request.extensions().get::<CommitTokenScope>().is_some()
        || request
            .extensions()
            .get::<CallerIdentity>()
            .is_some_and(|id| id.kind == CallerKind::CommitScoped)
    {
        return Err(tonic::Status::permission_denied(
            "commit-scoped tokens are restricted to single-commit read RPCs",
        ));
    }
    Ok(())
}

fn extract_commit_scope<T>(
    request: &tonic::Request<T>,
) -> Result<Option<CommitTokenScope>, tonic::Status> {
    if let Some(scope) = request.extensions().get::<CommitTokenScope>() {
        return Ok(Some(scope.clone()));
    }
    if request
        .extensions()
        .get::<CallerIdentity>()
        .is_some_and(|id| id.kind == CallerKind::CommitScoped)
    {
        return Err(tonic::Status::permission_denied(
            "commit-scoped token is missing verified CommitTokenScope",
        ));
    }
    Ok(None)
}

/// Splits `<repo_id>/<name>` and validates both halves.
fn parse_workspace_id(workspace_id: &str) -> Result<(String, String), tonic::Status> {
    let (repo_id, name) = workspace_id.split_once('/').ok_or_else(|| {
        tonic::Status::invalid_argument(format!(
            "workspace_id {workspace_id:?} must have the form <repo_id>/<name>"
        ))
    })?;
    validate_identifier(repo_id, "workspace_id repository")?;
    validate_workspace_name(name)?;
    Ok((repo_id.to_string(), name.to_string()))
}

fn validate_workspace_name(name: &str) -> Result<(), tonic::Status> {
    if name.trim().is_empty()
        || name.len() > 256
        || name.contains('/')
        || name.chars().any(char::is_control)
    {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid workspace name {name:?}: must be 1..=256 non-blank bytes without '/' or control characters"
        )));
    }
    Ok(())
}

fn parse_hex_digest(
    raw: &str,
    expected_bytes: usize,
    field: &str,
) -> Result<Vec<u8>, tonic::Status> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must not be empty"
        )));
    }
    let expected_chars = expected_bytes * 2;
    if trimmed.len() != expected_chars {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must be a {expected_chars}-char hex digest (got {} bytes)",
            trimmed.len()
        )));
    }
    hex::decode(trimmed).map_err(|_| {
        tonic::Status::invalid_argument(format!(
            "{field} must be a valid {expected_chars}-char hex digest"
        ))
    })
}

fn primary_tree_hex(commit: &Commit) -> String {
    match commit.tree_ids().as_resolved() {
        Some(tid) => tid.hex(),
        None => String::new(),
    }
}

fn change_id_hex(commit: &Commit) -> String {
    encode_reverse_hex(commit.change_id().as_bytes())
}

/// Commits `tx`, mapping an operation-head CAS loss to `Ok(None)` so the caller retries.
async fn publish(
    ctx: &RepoContext,
    tx: Transaction,
    description: String,
) -> Result<Option<Arc<ReadonlyRepo>>, tonic::Status> {
    match tx.commit(description).await {
        Ok(repo) => Ok(Some(repo)),
        Err(err) if is_cas_conflict(&err) => Ok(None),
        Err(err) => {
            ctx.evict_if_index_not_found(&err);
            Err(backend_status("publish operation", err))
        }
    }
}

fn exhausted_retries(repo_id: &str) -> tonic::Status {
    tonic::Status::aborted(format!(
        "operation heads of repository {repo_id:?} kept changing; retry the request"
    ))
}

impl JjServerWorkspacesService {
    pub fn new(
        authorizer: AuthorizedStoreFactory,
        metrics: ServerMetrics,
        config: WorkspacesConfig,
    ) -> Self {
        let (index_dir, owned_index_dir) = match config.index_dir {
            Some(dir) => (dir, None),
            None => {
                let mut builder = tempfile::Builder::new();
                builder.prefix("jj-server-index-");
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    builder.permissions(std::fs::Permissions::from_mode(0o700));
                }
                let tmp = builder
                    .tempdir()
                    .expect("create temporary workspaces index directory");
                let path = tmp.path().to_path_buf();
                (path, Some(Arc::new(tmp)))
            }
        };
        let repo_cache = Arc::new(RepoCache::new(config.repo_cache_entries));
        Self {
            inner: Arc::new(Inner {
                authorizer,
                metrics,
                repo_cache,
                commit_scope_cache: Mutex::new(CommitScopeCache::new(
                    COMMIT_SCOPE_CACHE_CAPACITY,
                    MAX_COMMIT_SCOPE_CACHE_BYTES,
                )),
                commit_scope_in_flight: Mutex::new(HashMap::new()),
                next_commit_scope_flight_id: AtomicU64::new(1),
                repo_write_locks: RepoWriteLocks::default(),
                index_dir,
                _owned_index_dir: owned_index_dir,
                kill_switch: config.kill_switch,
                max_message_bytes: config.max_message_bytes,
            }),
        }
    }

    /// Returns the `jj_server.v1.Admin` service sharing this service's caches.
    pub fn admin_service(&self) -> JjServerAdminService {
        JjServerAdminService::new(self.inner.clone())
    }

    /// Returns a cleanup handle so `BackendService::delete_repository` can synchronize with
    /// workspace writes and evict this service's `RepoCache` and index files.
    pub fn repo_cleanup(&self) -> WorkspaceRepoCleanup {
        WorkspaceRepoCleanup {
            inner: self.inner.clone(),
        }
    }

    fn reject_if_quarantined(&self, repo_id: &str) -> Result<(), tonic::Status> {
        if self.inner.kill_switch.mode_for(repo_id) == ReconcileRepoMode::Quarantine {
            self.inner.metrics.record_reconcile_kill_switch_quarantine();
            return Err(quarantine_status(repo_id));
        }
        Ok(())
    }

    /// Authorizes a repository read and returns a `jj_lib` context bound to its project.
    async fn read_context(
        &self,
        identity: Option<&CallerIdentity>,
        repo_id: &str,
        action: &str,
    ) -> Result<RepoContext, tonic::Status> {
        let store = self.inner.authorizer.authorize_read_identity(identity);
        let project_id = store.resolve_repo_project(repo_id, action).await?;
        Ok(RepoContext {
            store: store.composite_store(),
            project_id,
            repo_id: repo_id.to_string(),
            identity: identity.cloned(),
            index_root: self.inner.index_dir.clone(),
            repo_cache: Arc::clone(&self.inner.repo_cache),
            kill_switch: self.inner.kill_switch.clone(),
            metrics: self.inner.metrics.clone(),
        })
    }

    /// Authorizes a repository write and returns a `jj_lib` context bound to its project.
    async fn write_context(
        &self,
        identity: Option<&CallerIdentity>,
        repo_id: &str,
        action: &str,
    ) -> Result<RepoContext, tonic::Status> {
        let store = self
            .inner
            .authorizer
            .authorize_repo_write_identity(identity, repo_id)?;
        let project_id = store.resolve_repo_project(repo_id, action).await?;
        Ok(RepoContext {
            store: store.composite_store(),
            project_id,
            repo_id: repo_id.to_string(),
            identity: identity.cloned(),
            index_root: self.inner.index_dir.clone(),
            repo_cache: Arc::clone(&self.inner.repo_cache),
            kill_switch: self.inner.kill_switch.clone(),
            metrics: self.inner.metrics.clone(),
        })
    }

    fn reject_if_min_seq_unsupported(min_seq: i64) -> Result<(), tonic::Status> {
        if min_seq < 0 {
            return Err(tonic::Status::invalid_argument(
                "min_seq must be non-negative",
            ));
        }
        if min_seq > 0 {
            return Err(tonic::Status::unimplemented(
                "min_seq > 0 is not supported on stateless replicas; pass inline_changes instead",
            ));
        }
        Ok(())
    }
}

async fn resolve_base_commit(
    repo: &ReadonlyRepo,
    workspace_name: &WorkspaceName,
    base: &str,
) -> Result<Commit, tonic::Status> {
    let trimmed = base.trim();
    if trimmed.len() == jj_server_common::COMMIT_ID_LENGTH * 2
        && let Ok(bytes) = hex::decode(trimmed)
    {
        return repo
            .store()
            .get_commit_async(&CommitId::from_bytes(&bytes))
            .await
            .map_err(|e| match e {
                jj_lib::backend::BackendError::ObjectNotFound { .. } => tonic::Status::not_found(
                    format!("base_commit_id {trimmed:?} not found in project"),
                ),
                other => backend_status("load base_commit_id", other),
            });
    }
    evaluate_single_commit(repo, workspace_name, trimmed).await
}

async fn open_workspace_once(
    ctx: &RepoContext,
    ws_name: &WorkspaceNameBuf,
    base: &str,
) -> Result<Option<(Arc<ReadonlyRepo>, Commit)>, tonic::Status> {
    let repo = ctx.load_at_single_head().await?;
    let requested_base = if base.trim().is_empty() {
        None
    } else {
        Some(resolve_base_commit(&repo, ws_name, base).await?)
    };
    let existing_wc = match repo.view().get_wc_commit_id(ws_name) {
        Some(id) => Some(
            repo.store()
                .get_commit_async(id)
                .await
                .map_err(|e| backend_status("load existing working-copy commit", e))?,
        ),
        None => None,
    };
    let reuse = match (&existing_wc, &requested_base) {
        (Some(_), None) => true,
        (Some(wc), Some(base)) => {
            wc.parent_ids() == std::slice::from_ref(base.id())
                && wc.tree_ids() == base.tree_ids()
                && wc.description().is_empty()
        }
        (None, _) => false,
    };
    if reuse {
        let wc = existing_wc.expect("reuse requires an existing @");
        return Ok(Some((repo, wc)));
    }

    let base_commit = match requested_base {
        Some(b) => b,
        None => {
            let root_id = repo.store().root_commit_id().clone();
            repo.store()
                .get_commit_async(&root_id)
                .await
                .map_err(|e| backend_status("load root commit", e))?
        }
    };
    let mut tx = repo.start_transaction();
    tx.set_workspace_name(ws_name);
    if base_commit.id() != tx.repo().store().root_commit_id() {
        tx.repo_mut()
            .index_commits(std::slice::from_ref(&base_commit))
            .await
            .map_err(|e| backend_status("index base commit", e))?;
    }
    let builder = tx
        .repo_mut()
        .new_commit(vec![base_commit.id().clone()], base_commit.tree())
        .detach();
    let new_wc = write_commit_dedup(tx.repo_mut(), builder).await?;
    tx.repo_mut()
        .edit(ws_name.clone(), &new_wc)
        .await
        .map_err(|e| backend_status("set workspace @", e))?;
    tx.repo_mut()
        .rebase_descendants()
        .await
        .map_err(|e| backend_status("rebase descendants", e))?;
    let pre_publish_ws_op =
        read_pre_publish_workspace_op_id(&ctx.store, &ctx.repo_id, ws_name.as_str()).await;
    let desc = format!("add workspace {}", ws_name.as_str());
    let Some(published) = publish(ctx, tx, desc).await? else {
        return Ok(None);
    };
    if let Ok(expected_op) = pre_publish_ws_op {
        sync_workspace_table_best_effort(
            &ctx.store,
            &ctx.project_id,
            &ctx.repo_id,
            ws_name.as_str(),
            ctx.identity.as_ref(),
            published.operation(),
            &new_wc,
            expected_op.as_deref(),
        )
        .await;
    }
    Ok(Some((published, new_wc)))
}

struct RunActionsResult {
    response: RunActionsResponse,
    tree_id: Option<TreeId>,
    created_commits: usize,
}

const MAX_WORKSPACE_CAS_ANCESTOR_STEPS: usize = 1024;

fn normalize_existing_ws_op_id(op_id: Vec<u8>) -> Vec<u8> {
    if op_id.is_empty() {
        jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()
    } else {
        op_id
    }
}

async fn read_pre_publish_workspace_op_id(
    store: &crate::store::CompositeStore,
    repo_id: &str,
    workspace_name: &str,
) -> Result<Option<Vec<u8>>, ()> {
    match store.get_workspace(repo_id, workspace_name).await {
        Ok(Some(ws)) => Ok(Some(normalize_existing_ws_op_id(ws.operation_id))),
        Ok(None) => Ok(None),
        Err(err) => {
            tracing::warn!(
                repo_id = %repo_id,
                workspace = %workspace_name,
                error = %err,
                "pre-publish Workspaces table lookup failed"
            );
            Err(())
        }
    }
}

async fn is_strict_op_ancestor(published_op: &Operation, candidate_op_id: &[u8]) -> bool {
    if candidate_op_id.len() != jj_server_common::OPERATION_ID_LENGTH
        || candidate_op_id == published_op.id().as_bytes()
    {
        return false;
    }
    let mut stream = std::pin::pin!(op_walk::walk_ancestors(std::slice::from_ref(published_op)));
    let mut steps = 0usize;
    while let Ok(Some(op)) = stream.try_next().await {
        if op.id().as_bytes() == candidate_op_id {
            return true;
        }
        steps += 1;
        if steps >= MAX_WORKSPACE_CAS_ANCESTOR_STEPS {
            break;
        }
    }
    false
}

/// Best-effort sync of `MetadataStore`'s `Workspaces` table with `View.wc_commit_ids` after a
/// committed operation so `WorkspaceService` listings reflect thin-client checkouts. Uses the
/// pre-publish row's operation ID (or `&[]` for insert-if-absent, never unconditional `None`) as
/// the CAS precondition. On `CasConflict`, re-reads once and retries only when the row still
/// exists at a strict ancestor of `published_op`, preventing backward overwrites and
/// closed-workspace resurrection across replicas.
#[allow(clippy::too_many_arguments)]
async fn sync_workspace_table_best_effort(
    store: &crate::store::CompositeStore,
    project_id: &str,
    repo_id: &str,
    workspace_name: &str,
    identity: Option<&CallerIdentity>,
    published_op: &Operation,
    wc: &Commit,
    pre_publish_op_id: Option<&[u8]>,
) {
    let user = identity
        .map(|c| c.subject.clone())
        .unwrap_or_else(|| "jj-server".to_string());
    let tree_ids: Vec<Vec<u8>> = wc
        .tree_ids()
        .iter()
        .map(|tid| tid.as_bytes().to_vec())
        .collect();
    #[allow(deprecated)]
    let tree_id = tree_ids.first().cloned().unwrap_or_default();
    let conflict_labels: Vec<String> = if tree_ids.len() > 1 {
        let labels: Vec<String> = wc
            .tree()
            .labels()
            .as_merge()
            .iter()
            .map(|l| l.replace('\n', " "))
            .collect();
        if labels.iter().all(String::is_empty) {
            Vec::new()
        } else {
            labels
        }
    } else {
        Vec::new()
    };
    #[allow(deprecated)]
    let state = jj_server_common::workspace::WorkspaceState {
        repo_id: repo_id.to_string(),
        user,
        workspace_name: workspace_name.to_string(),
        commit_id: wc.id().as_bytes().to_vec(),
        operation_id: published_op.id().as_bytes().to_vec(),
        tree_id,
        tree_ids,
        conflict_labels,
        sparse_patterns: vec![String::new()],
        sparse_patterns_set: true,
    };
    let expected: &[u8] = pre_publish_op_id.unwrap_or(&[]);
    match store
        .put_workspace_cas_for_project(project_id, &state, Some(expected))
        .await
    {
        Ok(()) => return,
        Err(crate::store::StoreError::CasConflict(_)) => {}
        Err(err) => {
            tracing::warn!(
                repo_id = %repo_id,
                workspace = %workspace_name,
                error = %err,
                "post-publish Workspaces table sync failed"
            );
            return;
        }
    }

    let current = match store.get_workspace(repo_id, workspace_name).await {
        Ok(Some(ws)) => ws,
        Ok(None) => return,
        Err(err) => {
            tracing::warn!(
                repo_id = %repo_id,
                workspace = %workspace_name,
                error = %err,
                "post-publish Workspaces table CAS re-read failed"
            );
            return;
        }
    };
    let current_op = normalize_existing_ws_op_id(current.operation_id);
    if !is_strict_op_ancestor(published_op, &current_op).await {
        return;
    }
    match store
        .put_workspace_cas_for_project(project_id, &state, Some(current_op.as_slice()))
        .await
    {
        Ok(()) | Err(crate::store::StoreError::CasConflict(_)) => {}
        Err(err) => {
            tracing::warn!(
                repo_id = %repo_id,
                workspace = %workspace_name,
                error = %err,
                "post-publish Workspaces table sync retry failed"
            );
        }
    }
}

/// Validates `entries` against count/byte caps, verifies pre-uploaded `file_id` blobs exist in
/// `project_id`, and persists inline file/symlink content bottom-up before tree/commit writes.
async fn validate_and_persist_inline_changes(
    store: &crate::store::CompositeStore,
    project_id: &str,
    entries: Vec<ChangeEntry>,
) -> Result<Vec<PreparedInlineChange>, tonic::Status> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    if entries.len() > MAX_INLINE_CHANGES {
        return Err(tonic::Status::resource_exhausted(format!(
            "inline_changes has {} entries, exceeding the {MAX_INLINE_CHANGES} entry cap",
            entries.len()
        )));
    }

    let mut parsed_paths = Vec::with_capacity(entries.len());
    let mut seen_paths = HashSet::with_capacity(entries.len());
    let mut total_inline_bytes = 0usize;
    let mut referenced_file_ids: Vec<Vec<u8>> = Vec::new();
    let mut referenced_seen: HashSet<Vec<u8>> = HashSet::new();

    for entry in &entries {
        let repo_path = parse_safe_repo_path(&entry.path)?;
        if !seen_paths.insert(entry.path.as_str()) {
            return Err(tonic::Status::invalid_argument(format!(
                "duplicate path {:?} in inline_changes",
                entry.path
            )));
        }
        parsed_paths.push(repo_path);
        let kind = entry.kind();
        match kind {
            ChangeKind::Unspecified => {
                return Err(tonic::Status::invalid_argument(format!(
                    "ChangeEntry.kind must be specified for path {:?}",
                    entry.path
                )));
            }
            ChangeKind::File | ChangeKind::Executable => {
                if !entry.symlink_target.is_empty() {
                    return Err(tonic::Status::invalid_argument(format!(
                        "symlink_target must be empty for file path {:?}",
                        entry.path
                    )));
                }
                if !entry.file_id.is_empty() {
                    if !entry.content.is_empty() {
                        return Err(tonic::Status::invalid_argument(format!(
                            "inline change for {:?} cannot set both content and file_id",
                            entry.path
                        )));
                    }
                    if entry.file_id.len() != jj_server_common::FILE_ID_LENGTH {
                        return Err(tonic::Status::invalid_argument(format!(
                            "invalid file_id length {} for {:?} (expected {} bytes)",
                            entry.file_id.len(),
                            entry.path,
                            jj_server_common::FILE_ID_LENGTH
                        )));
                    }
                    if referenced_seen.insert(entry.file_id.clone()) {
                        referenced_file_ids.push(entry.file_id.clone());
                    }
                } else {
                    if entry.content.len() > MAX_INLINE_FILE_BYTES {
                        return Err(tonic::Status::resource_exhausted(format!(
                            "inline file {:?} ({} bytes) exceeds the {MAX_INLINE_FILE_BYTES} byte \
                             limit; upload via BackendService.WriteFileStream and reference by \
                             file_id",
                            entry.path,
                            entry.content.len()
                        )));
                    }
                    total_inline_bytes = total_inline_bytes
                        .checked_add(entry.content.len())
                        .ok_or_else(|| {
                            tonic::Status::resource_exhausted(
                                "inline_changes total byte size overflowed",
                            )
                        })?;
                    if total_inline_bytes > MAX_INLINE_TOTAL_BYTES {
                        return Err(tonic::Status::resource_exhausted(format!(
                            "inline_changes total size exceeds the {MAX_INLINE_TOTAL_BYTES} byte \
                             limit"
                        )));
                    }
                }
            }
            ChangeKind::Symlink => {
                if !entry.content.is_empty() || !entry.file_id.is_empty() {
                    return Err(tonic::Status::invalid_argument(format!(
                        "symlink change for {:?} must not set content or file_id",
                        entry.path
                    )));
                }
                if entry.symlink_target.is_empty() {
                    return Err(tonic::Status::invalid_argument(format!(
                        "symlink_target must not be empty for symlink path {:?}",
                        entry.path
                    )));
                }
                if entry.symlink_target.contains('\0') {
                    return Err(tonic::Status::invalid_argument(format!(
                        "symlink target for {:?} must not contain NUL byte",
                        entry.path
                    )));
                }
                if entry.symlink_target.len() > jj_server_common::MAX_REPO_PATH_BYTES {
                    return Err(tonic::Status::invalid_argument(format!(
                        "symlink target for {:?} ({} bytes) exceeds the {} byte limit",
                        entry.path,
                        entry.symlink_target.len(),
                        jj_server_common::MAX_REPO_PATH_BYTES
                    )));
                }
                total_inline_bytes = total_inline_bytes
                    .checked_add(entry.symlink_target.len())
                    .ok_or_else(|| {
                        tonic::Status::resource_exhausted(
                            "inline_changes total byte size overflowed",
                        )
                    })?;
                if total_inline_bytes > MAX_INLINE_TOTAL_BYTES {
                    return Err(tonic::Status::resource_exhausted(format!(
                        "inline_changes total size exceeds the {MAX_INLINE_TOTAL_BYTES} byte limit"
                    )));
                }
            }
            ChangeKind::Delete => {
                if !entry.content.is_empty()
                    || !entry.file_id.is_empty()
                    || !entry.symlink_target.is_empty()
                {
                    return Err(tonic::Status::invalid_argument(format!(
                        "delete change for {:?} must not set content, file_id, or symlink_target",
                        entry.path
                    )));
                }
            }
        }
    }
    drop(seen_paths);

    let found_sizes = if !referenced_file_ids.is_empty() {
        let found = store
            .get_blob_sizes_batch(project_id, &referenced_file_ids)
            .await
            .map_err(tonic::Status::from)?;
        for fid in &referenced_file_ids {
            if !found.contains_key(fid.as_slice()) {
                return Err(tonic::Status::failed_precondition(format!(
                    "referenced file_id {} not found in project {project_id:?}; upload via \
                     BackendService.WriteFile or WriteFileStream first",
                    hex::encode(fid)
                )));
            }
        }
        found
    } else {
        std::collections::HashMap::new()
    };

    enum PendingWrite {
        File(Vec<u8>, Bytes),
        Symlink(Vec<u8>, String),
    }

    let mut prepared = Vec::with_capacity(entries.len());
    let mut writes: Vec<PendingWrite> = Vec::new();
    let mut seen_file_writes: HashSet<Vec<u8>> = HashSet::new();
    let mut seen_symlink_writes: HashSet<Vec<u8>> = HashSet::new();

    for (entry, repo_path) in entries.into_iter().zip(parsed_paths) {
        let kind = entry.kind();
        let (inline_kind, object_id, size_bytes) = match kind {
            ChangeKind::File | ChangeKind::Executable => {
                let ik = if kind == ChangeKind::Executable || entry.executable {
                    InlineChangeKind::Executable
                } else {
                    InlineChangeKind::File
                };
                if !entry.file_id.is_empty() {
                    let size = found_sizes
                        .get(entry.file_id.as_slice())
                        .copied()
                        .ok_or_else(|| {
                            tonic::Status::internal(format!(
                                "verified file_id {} missing from blob-size lookup",
                                hex::encode(&entry.file_id)
                            ))
                        })?;
                    (ik, Some(entry.file_id), size)
                } else {
                    let size = entry.content.len() as u64;
                    let file_id = try_compute_git_blob_hash(&entry.content)
                        .map_err(tonic::Status::invalid_argument)?;
                    if seen_file_writes.insert(file_id.clone()) {
                        writes.push(PendingWrite::File(
                            file_id.clone(),
                            Bytes::from(entry.content),
                        ));
                    }
                    (ik, Some(file_id), size)
                }
            }
            ChangeKind::Symlink => {
                let size = entry.symlink_target.len() as u64;
                let symlink_id = try_compute_git_blob_hash(entry.symlink_target.as_bytes())
                    .map_err(tonic::Status::invalid_argument)?;
                if seen_symlink_writes.insert(symlink_id.clone()) {
                    writes.push(PendingWrite::Symlink(
                        symlink_id.clone(),
                        entry.symlink_target,
                    ));
                }
                (InlineChangeKind::Symlink, Some(symlink_id), size)
            }
            ChangeKind::Delete => (InlineChangeKind::Delete, None, 0),
            ChangeKind::Unspecified => unreachable!("validated above"),
        };
        prepared.push(PreparedInlineChange {
            path: repo_path,
            kind: inline_kind,
            object_id,
            size_bytes,
        });
    }

    if !writes.is_empty() {
        use futures::StreamExt as _;
        futures::stream::iter(writes.into_iter().map(|w| async move {
            match w {
                PendingWrite::File(id, bytes) => store
                    .put_file(project_id, &id, bytes)
                    .await
                    .map_err(tonic::Status::from),
                PendingWrite::Symlink(id, target) => store
                    .put_symlink(project_id, &id, &target)
                    .await
                    .map_err(tonic::Status::from),
            }
        }))
        .buffer_unordered(INLINE_PERSIST_CONCURRENCY)
        .try_collect::<Vec<()>>()
        .await?;
    }

    Ok(prepared)
}

async fn run_actions_once(
    ctx: &RepoContext,
    metrics: &ServerMetrics,
    ws_name: &WorkspaceNameBuf,
    req: &RunActionsRequest,
    max_diff_bytes: usize,
    inline_changes: &[PreparedInlineChange],
) -> Result<Option<RunActionsResult>, tonic::Status> {
    let cache_epoch = ctx.cache_epoch();
    let t_load = Instant::now();
    let mut repo = ctx.load_at_single_head().await?;
    metrics.record_phase("ra_load_repo", t_load.elapsed());

    let t_snap = Instant::now();
    let wc_id = repo
        .view()
        .get_wc_commit_id(ws_name)
        .cloned()
        .ok_or_else(|| {
            tonic::Status::not_found(format!(
                "workspace {:?} is not open in repository {:?}; call OpenWorkspace first",
                ws_name.as_str(),
                ctx.repo_id
            ))
        })?;
    let view_wc = repo
        .store()
        .get_commit_async(&wc_id)
        .await
        .map_err(|e| backend_status("load @ for RunActions", e))?;
    let mut tx = repo.start_transaction();
    tx.set_workspace_name(ws_name);
    let mut outcome = ActionBatchOutcome::default();

    let store = tx.repo().store().clone();
    let snapshotted_tree = if inline_changes.is_empty() {
        view_wc.tree()
    } else {
        apply_inline_changes_to_tree(
            &ctx.store,
            &ctx.project_id,
            &store,
            &view_wc.tree(),
            inline_changes,
        )
        .await?
    };
    let pre_action_actor_tree = snapshotted_tree.clone();
    let direct_commit = match req.actions.as_slice() {
        [single] => match single.action.as_ref() {
            Some(action::Action::Commit(c)) if c.paths.is_empty() => Some(c),
            _ => None,
        },
        _ => None,
    };
    if direct_commit.is_none()
        && snapshotted_tree.tree_ids_and_labels() != view_wc.tree().tree_ids_and_labels()
    {
        if req.actions.is_empty() {
            tx.set_is_snapshot(true);
            outcome.push_tx_desc("snapshot working copy");
        }
        let builder = tx
            .repo_mut()
            .rewrite_commit(&view_wc)
            .await
            .set_tree(snapshotted_tree.clone())
            .detach();
        let new_wc = write_commit_dedup(tx.repo_mut(), builder).await?;
        tx.repo_mut()
            .set_wc_commit(ws_name.clone(), new_wc.id().clone())
            .map_err(|e| backend_status("inline snapshot set_wc_commit", e))?;
        tx.repo_mut()
            .rebase_descendants()
            .await
            .map_err(|e| backend_status("inline snapshot rebase", e))?;
    }
    metrics.record_phase("ra_snapshot", t_snap.elapsed());

    let t_action = Instant::now();
    if let Some(c) = direct_commit {
        run_commit_with_snapshotted_tree(
            &mut tx,
            ws_name,
            &view_wc,
            snapshotted_tree,
            &c.message,
            &mut outcome,
        )
        .await?;
    } else {
        for act in &req.actions {
            execute_action(&mut tx, ws_name, act, &mut outcome).await?;
        }
    }
    get_or_create_wc_commit(tx.repo_mut(), ws_name, &mut outcome).await?;
    metrics.record_phase("ra_action", t_action.elapsed());

    // Materialize `working_copy_changes` and enforce size/entry caps BEFORE publishing so
    // `RESOURCE_EXHAUSTED` leaves the repository operation head and `Workspaces` row untouched.
    let final_wc_id = tx
        .repo()
        .view()
        .get_wc_commit_id(ws_name)
        .cloned()
        .ok_or_else(|| tonic::Status::internal("workspace has no @ after RunActions"))?;
    let final_wc = tx
        .repo()
        .store()
        .get_commit_async(&final_wc_id)
        .await
        .map_err(|e| backend_status("load final @", e))?;
    let working_copy_changes = diff_trees_to_changes(
        tx.repo().store(),
        &pre_action_actor_tree,
        &final_wc.tree(),
        max_diff_bytes,
        MAX_DIFF_CHANGE_ENTRIES,
    )
    .await?;

    let mut pre_publish_ws_op: Option<Result<Option<Vec<u8>>, ()>> = None;
    if tx.repo().has_changes() {
        pre_publish_ws_op = Some(
            read_pre_publish_workspace_op_id(&ctx.store, &ctx.repo_id, ws_name.as_str()).await,
        );
        let tx_desc = if outcome.tx_descriptions.is_empty() {
            "run actions".to_string()
        } else {
            outcome.tx_descriptions.join("; ")
        };
        let t_commit = Instant::now();
        let Some(published) = publish(ctx, tx, tx_desc).await? else {
            return Ok(None);
        };
        metrics.record_phase("ra_tx_commit", t_commit.elapsed());
        ctx.cache_repo(&published, cache_epoch);
        repo = published;
        if let Some(preds) = &repo.operation().store_operation().commit_predecessors {
            for cid in preds.keys() {
                outcome.record_touched(cid);
            }
        }
    }

    if let Some(Ok(expected_op)) = pre_publish_ws_op {
        sync_workspace_table_best_effort(
            &ctx.store,
            &ctx.project_id,
            &ctx.repo_id,
            ws_name.as_str(),
            ctx.identity.as_ref(),
            repo.operation(),
            &final_wc,
            expected_op.as_deref(),
        )
        .await;
    }

    let mut conflicted: BTreeSet<String> = collect_conflicted_paths(&final_wc.tree()).await?;
    if let Some(created_id) = &outcome.created_commit_id
        && let Ok(created) = repo.store().get_commit_async(created_id).await
    {
        conflicted.extend(collect_conflicted_paths(&created.tree()).await?);
    }
    let heads: Vec<CommitId> = repo.view().heads().iter().cloned().collect();
    for touched in &outcome.touched_commit_ids {
        let mut visible = false;
        for h in &heads {
            if h == touched || repo.index().is_ancestor(touched, h).await.unwrap_or(false) {
                visible = true;
                break;
            }
        }
        if visible && let Ok(c) = repo.store().get_commit_async(touched).await {
            conflicted.extend(collect_conflicted_paths(&c.tree()).await?);
        }
    }

    let created_commits = outcome.touched_commit_ids.len();
    Ok(Some(RunActionsResult {
        tree_id: final_wc.tree_ids().as_resolved().cloned(),
        created_commits,
        response: RunActionsResponse {
            wc_commit_id: final_wc.id().hex(),
            wc_change_id: change_id_hex(&final_wc),
            operation_id: repo.op_id().hex(),
            output: outcome.output,
            conflicted_paths: conflicted.into_iter().collect(),
            working_copy_changes,
            created_commit_id: outcome
                .created_commit_id
                .map(|id| id.hex())
                .unwrap_or_default(),
            touched_commit_ids: outcome
                .touched_commit_ids
                .iter()
                .map(|id| id.hex())
                .collect(),
        },
    }))
}

/// Loads the repository and `@` commit for `Query`, optionally snapshotting `inline_changes`
/// into `@` in one CAS-published transaction when the tree changes.
async fn snapshot_for_query(
    ctx: &RepoContext,
    ws_name: &WorkspaceNameBuf,
    inline_changes: &[PreparedInlineChange],
) -> Result<Option<(Arc<ReadonlyRepo>, Commit)>, tonic::Status> {
    if inline_changes.is_empty() {
        return load_for_query(ctx, ws_name).await.map(Some);
    }
    let cache_epoch = ctx.cache_epoch();
    let repo = ctx.load_at_single_head().await?;
    let wc_id = repo
        .view()
        .get_wc_commit_id(ws_name)
        .cloned()
        .ok_or_else(|| {
            tonic::Status::not_found(format!(
                "workspace {:?} is not open in repository {:?}; call OpenWorkspace first",
                ws_name.as_str(),
                ctx.repo_id
            ))
        })?;
    let view_wc = repo
        .store()
        .get_commit_async(&wc_id)
        .await
        .map_err(|e| backend_status("load @ for query snapshot", e))?;
    let mut tx = repo.start_transaction();
    tx.set_workspace_name(ws_name);
    let store = tx.repo().store().clone();
    let new_tree = apply_inline_changes_to_tree(
        &ctx.store,
        &ctx.project_id,
        &store,
        &view_wc.tree(),
        inline_changes,
    )
    .await?;
    let mut wc = view_wc.clone();
    if new_tree.tree_ids_and_labels() != view_wc.tree().tree_ids_and_labels() {
        tx.set_is_snapshot(true);
        let builder = tx
            .repo_mut()
            .rewrite_commit(&view_wc)
            .await
            .set_tree(new_tree)
            .detach();
        wc = write_commit_dedup(tx.repo_mut(), builder).await?;
        tx.repo_mut()
            .set_wc_commit(ws_name.clone(), wc.id().clone())
            .map_err(|e| backend_status("query snapshot set_wc_commit", e))?;
        tx.repo_mut()
            .rebase_descendants()
            .await
            .map_err(|e| backend_status("query snapshot rebase", e))?;
    }
    if !tx.repo().has_changes() {
        return Ok(Some((repo, wc)));
    }
    let pre_publish_ws_op =
        read_pre_publish_workspace_op_id(&ctx.store, &ctx.repo_id, ws_name.as_str()).await;
    let Some(published) = publish(ctx, tx, "snapshot working copy".to_string()).await? else {
        return Ok(None);
    };
    ctx.cache_repo(&published, cache_epoch);
    if let Ok(expected_op) = pre_publish_ws_op {
        sync_workspace_table_best_effort(
            &ctx.store,
            &ctx.project_id,
            &ctx.repo_id,
            ws_name.as_str(),
            ctx.identity.as_ref(),
            published.operation(),
            &wc,
            expected_op.as_deref(),
        )
        .await;
    }
    Ok(Some((published, wc)))
}

/// Loads the repository and `@` commit read-only for `Query`.
async fn load_for_query(
    ctx: &RepoContext,
    ws_name: &WorkspaceNameBuf,
) -> Result<(Arc<ReadonlyRepo>, Commit), tonic::Status> {
    let repo = ctx.load_single_head_readonly().await?;
    let wc_id = repo
        .view()
        .get_wc_commit_id(ws_name)
        .cloned()
        .ok_or_else(|| {
            tonic::Status::not_found(format!(
                "workspace {:?} is not open in repository {:?}; call OpenWorkspace first",
                ws_name.as_str(),
                ctx.repo_id
            ))
        })?;
    let wc = repo
        .store()
        .get_commit_async(&wc_id)
        .await
        .map_err(|e| backend_status("load @ for query", e))?;
    Ok((repo, wc))
}

async fn close_workspace_once(
    ctx: &RepoContext,
    ws_name: &WorkspaceNameBuf,
) -> Result<Option<bool>, tonic::Status> {
    let repo = ctx.load_at_single_head().await?;
    if repo.view().get_wc_commit_id(ws_name).is_none() {
        return Ok(Some(false));
    }
    let mut tx = repo.start_transaction();
    tx.set_workspace_name(ws_name);
    tx.repo_mut()
        .remove_workspace(ws_name)
        .await
        .map_err(|e| backend_status("forget workspace", e))?;
    tx.repo_mut()
        .rebase_descendants()
        .await
        .map_err(|e| backend_status("rebase descendants", e))?;
    let desc = format!("forget workspace {}", ws_name.as_str());
    Ok(publish(ctx, tx, desc).await?.map(|_| true))
}

/// Fast pre-filter before `ensure_foreign_commits_indexed` so queries without any full-length
/// hex commit ID in `args` skip starting a transaction.
fn args_may_contain_commit_hex(args: &[String]) -> bool {
    let hex_len = jj_server_common::COMMIT_ID_LENGTH * 2;
    args.iter().any(|arg| {
        let mut run = 0usize;
        for b in arg.bytes() {
            if b.is_ascii_hexdigit() {
                run += 1;
                if run >= hex_len {
                    return true;
                }
            } else {
                run = 0;
            }
        }
        false
    })
}

#[tonic::async_trait]
impl Workspaces for JjServerWorkspacesService {
    async fn open_workspace(
        &self,
        request: tonic::Request<OpenWorkspaceRequest>,
    ) -> Result<tonic::Response<OpenWorkspaceResponse>, tonic::Status> {
        let identity = caller_identity(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        let repo_id = req.repo_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        validate_identifier(&repo_id, "repo_id")?;
        let name = if req.name.is_empty() {
            DEFAULT_WORKSPACE_NAME.to_string()
        } else {
            validate_workspace_name(&req.name)?;
            req.name.trim().to_string()
        };

        let store = self
            .inner
            .authorizer
            .authorize_repo_write_identity(identity.as_ref(), &repo_id)?;
        store.check_project_access(&project_id)?;
        match store
            .resolve_repo_project(&repo_id, "opening a workspace")
            .await
        {
            Ok(bound_project) if bound_project != project_id => {
                return Err(tonic::Status::failed_precondition(format!(
                    "repository {repo_id:?} does not belong to project {project_id:?}"
                )));
            }
            Ok(_) | Err(crate::store::StoreError::RepoNotFound { .. }) => {}
            Err(err) => return Err(err.into()),
        }
        self.reject_if_quarantined(&repo_id)?;
        let bound_project = store
            .register_repo_in_project(&repo_id, Some(&project_id), None)
            .await?;
        if bound_project != project_id {
            return Err(tonic::Status::failed_precondition(format!(
                "repository {repo_id:?} does not belong to project {project_id:?}"
            )));
        }
        let ctx = RepoContext {
            store: store.composite_store(),
            project_id,
            repo_id: repo_id.clone(),
            identity,
            index_root: self.inner.index_dir.clone(),
            repo_cache: Arc::clone(&self.inner.repo_cache),
            kill_switch: self.inner.kill_switch.clone(),
            metrics: self.inner.metrics.clone(),
        };
        drop(store);

        let workspace_id = format!("{repo_id}/{name}");
        let base = req.base_commit_id;
        let ws_name = WorkspaceNameBuf::from(name.clone());
        let guard = self
            .inner
            .repo_write_locks
            .lock_repo_write(&ctx.repo_id)
            .await?;
        let (op_hex, wc) = run_jj_blocking(move || async move {
            let _guard = guard;
            for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                if let Some((repo, wc)) = open_workspace_once(&ctx, &ws_name, &base).await? {
                    return Ok((repo.op_id().hex(), wc));
                }
                if attempt + 1 < MAX_PUBLISH_ATTEMPTS {
                    cas_backoff(attempt).await?;
                }
            }
            Err(exhausted_retries(&ctx.repo_id))
        })
        .await?;

        self.inner.metrics.record_workspace_upsert(&repo_id, &name);
        Ok(tonic::Response::new(OpenWorkspaceResponse {
            workspace_id,
            wc_commit_id: wc.id().hex(),
            wc_change_id: change_id_hex(&wc),
            operation_id: op_hex,
            tree_id: primary_tree_hex(&wc),
        }))
    }

    async fn write_changes(
        &self,
        _request: tonic::Request<WriteChangesRequest>,
    ) -> Result<tonic::Response<WriteChangesResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "WriteChanges is not supported on stateless replicas; pass inline_changes on \
             RunActions or Query instead",
        ))
    }

    async fn run_actions(
        &self,
        request: tonic::Request<RunActionsRequest>,
    ) -> Result<tonic::Response<RunActionsResponse>, tonic::Status> {
        let t_ra = Instant::now();
        let identity = caller_identity(&request);
        let mut req = request.into_inner();
        let (repo_id, name) = parse_workspace_id(&req.workspace_id)?;
        if req.min_seq > 0 && !req.inline_changes.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "RunActions cannot set both min_seq > 0 and inline_changes",
            ));
        }
        Self::reject_if_min_seq_unsupported(req.min_seq)?;
        if req.actions.len() > MAX_ACTIONS_PER_REQUEST {
            return Err(tonic::Status::invalid_argument(format!(
                "RunActionsRequest.actions length {} exceeds maximum of {MAX_ACTIONS_PER_REQUEST}",
                req.actions.len()
            )));
        }
        let ctx = self
            .write_context(identity.as_ref(), &repo_id, "running workspace actions")
            .await?;
        self.reject_if_quarantined(&repo_id)?;

        let raw_inline = std::mem::take(&mut req.inline_changes);
        let prepared_inline =
            validate_and_persist_inline_changes(&ctx.store, &ctx.project_id, raw_inline).await?;

        let guard = self
            .inner
            .repo_write_locks
            .lock_repo_write(&ctx.repo_id)
            .await?;
        let metrics = self.inner.metrics.clone();
        let max_diff_bytes = self.inner.max_message_bytes;
        let result = run_jj_blocking(move || async move {
            let _guard = guard;
            let ws_name = WorkspaceNameBuf::from(name);
            for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                if let Some(res) = run_actions_once(
                    &ctx,
                    &metrics,
                    &ws_name,
                    &req,
                    max_diff_bytes,
                    &prepared_inline,
                )
                .await?
                {
                    return Ok(res);
                }
                if attempt + 1 < MAX_PUBLISH_ATTEMPTS {
                    cas_backoff(attempt).await?;
                }
            }
            Err(exhausted_retries(&ctx.repo_id))
        })
        .await?;

        for _ in 0..result.created_commits {
            self.inner.metrics.record_commit();
        }
        self.inner.metrics.record_phase("ra_total", t_ra.elapsed());
        let mut response = tonic::Response::new(result.response);
        if let Some(tid) = result.tree_id
            && let Ok(val) = tonic::metadata::MetadataValue::try_from(tid.hex().as_str())
        {
            response.metadata_mut().insert("x-wc-tree-id", val);
        }
        Ok(response)
    }

    async fn query(
        &self,
        request: tonic::Request<QueryRequest>,
    ) -> Result<tonic::Response<QueryResponse>, tonic::Status> {
        let t_q = Instant::now();
        reject_commit_scoped(&request)?;
        let identity = caller_identity(&request);
        let mut req = request.into_inner();
        let (repo_id, name) = parse_workspace_id(&req.workspace_id)?;
        if req.min_seq > 0 && !req.inline_changes.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "Query cannot set both min_seq > 0 and inline_changes",
            ));
        }
        Self::reject_if_min_seq_unsupported(req.min_seq)?;
        if req.max_bytes < 0 {
            return Err(tonic::Status::invalid_argument(
                "max_bytes must be non-negative",
            ));
        }
        let raw_inline = std::mem::take(&mut req.inline_changes);
        let ctx = if raw_inline.is_empty() {
            self.read_context(identity.as_ref(), &repo_id, "querying a workspace")
                .await?
        } else {
            let ctx = self
                .write_context(
                    identity.as_ref(),
                    &repo_id,
                    "snapshotting inline changes for query",
                )
                .await?;
            self.reject_if_quarantined(&repo_id)?;
            ctx
        };
        let parsed = ParsedQuery::parse(&req.command, &req.args, req.max_bytes)?;

        let prepared_inline =
            validate_and_persist_inline_changes(&ctx.store, &ctx.project_id, raw_inline).await?;
        let guard = if prepared_inline.is_empty() {
            None
        } else {
            Some(
                self.inner
                    .repo_write_locks
                    .lock_repo_write(&ctx.repo_id)
                    .await?,
            )
        };

        let resp = run_jj_blocking(move || async move {
            let ws_name = WorkspaceNameBuf::from(name);
            let (repo, wc) = if let Some(guard) = guard {
                let mut loaded = None;
                for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                    if let Some(pair) = snapshot_for_query(&ctx, &ws_name, &prepared_inline).await?
                    {
                        loaded = Some(pair);
                        break;
                    }
                    if attempt + 1 < MAX_PUBLISH_ATTEMPTS {
                        cas_backoff(attempt).await?;
                    }
                }
                drop(guard);
                loaded.ok_or_else(|| exhausted_retries(&ctx.repo_id))?
            } else {
                load_for_query(&ctx, &ws_name).await?
            };

            // Index full commit IDs from sibling repositories in memory only, scanning only
            // revset-bearing arguments (never `status`, `op log`, paths, or `--template` values)
            // and skipping a temporary transaction when none can contain a full commit hex ID.
            let revset_args: Vec<String> = parsed
                .revset_args()
                .into_iter()
                .map(str::to_string)
                .collect();
            let qres = if args_may_contain_commit_hex(&revset_args) {
                let mut tmp_tx = repo.start_transaction();
                let indexed_foreign =
                    ensure_foreign_commits_indexed(tmp_tx.repo_mut(), &revset_args).await?;
                if indexed_foreign {
                    parsed.execute(tmp_tx.repo(), &ws_name, &wc).await?
                } else {
                    drop(tmp_tx);
                    parsed.execute(repo.as_ref(), &ws_name, &wc).await?
                }
            } else {
                parsed.execute(repo.as_ref(), &ws_name, &wc).await?
            };
            Ok(QueryResponse {
                output: qres.output,
                exit_code: qres.exit_code,
                wc_commit_id: wc.id().hex(),
                operation_id: repo.op_id().hex(),
                resolved_commit_ids: qres.resolved_commit_ids,
                truncated: qres.truncated,
            })
        })
        .await?;
        self.inner.metrics.record_phase("q_total", t_q.elapsed());
        Ok(tonic::Response::new(resp))
    }

    async fn checkout(
        &self,
        request: tonic::Request<CheckoutRequest>,
    ) -> Result<tonic::Response<CheckoutResponse>, tonic::Status> {
        let identity = caller_identity(&request);
        let commit_scope = extract_commit_scope(&request)?;
        let req = request.into_inner();
        let project_id = req.project_id.trim().to_string();
        let repo_id = req.repo_id.trim().to_string();
        let to_commit = req.to_commit_id.trim().to_string();
        let from_tree_hex = req.from_tree_id.trim().to_string();
        validate_identifier(&project_id, "project_id")?;
        if to_commit.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "to_commit_id must not be empty",
            ));
        }
        let is_full_hex = to_commit.len() == jj_server_common::COMMIT_ID_LENGTH * 2
            && to_commit.bytes().all(|b| b.is_ascii_hexdigit());
        let store = self
            .inner
            .authorizer
            .authorize_read_identity(identity.as_ref());
        store.check_project_access(&project_id)?;
        if let Some(scope) = commit_scope.as_ref() {
            if scope.project_id != project_id {
                return Err(tonic::Status::permission_denied(format!(
                    "commit-scoped token is not authorized for project {project_id:?}"
                )));
            }
            if !is_full_hex || !to_commit.eq_ignore_ascii_case(&scope.commit_id) {
                return Err(tonic::Status::permission_denied(format!(
                    "commit-scoped token is restricted to commit {}",
                    scope.commit_id
                )));
            }
            if !from_tree_hex.is_empty()
                && !from_tree_hex.eq_ignore_ascii_case(jj_server_common::EMPTY_TREE_ID_HEX)
            {
                let from_bytes = hex::decode(&from_tree_hex)
                    .ok()
                    .filter(|b| b.len() == jj_server_common::TREE_ID_LENGTH)
                    .ok_or_else(|| {
                        tonic::Status::invalid_argument(format!(
                            "invalid from_tree_id {from_tree_hex:?}"
                        ))
                    })?;
                let authorized = self
                    .inner
                    .is_tree_authorized_for_commit_scope(
                        &store.composite_store(),
                        scope,
                        &from_bytes,
                    )
                    .await?;
                if !authorized {
                    return Err(tonic::Status::permission_denied(format!(
                        "commit-scoped token is not authorized for from_tree_id {from_tree_hex:?}"
                    )));
                }
            }
        }
        let ctx = if is_full_hex {
            if !repo_id.is_empty() {
                validate_identifier(&repo_id, "repo_id")?;
            }
            let resolved_project = store
                .resolve_project_namespace(&project_id, "checking out commits")
                .await?;
            RepoContext {
                store: store.composite_store(),
                project_id: resolved_project,
                repo_id: if repo_id.is_empty() {
                    project_id.clone()
                } else {
                    repo_id.clone()
                },
                identity,
                index_root: self.inner.index_dir.clone(),
                repo_cache: Arc::clone(&self.inner.repo_cache),
                kill_switch: self.inner.kill_switch.clone(),
                metrics: self.inner.metrics.clone(),
            }
        } else {
            if repo_id.is_empty() {
                return Err(tonic::Status::invalid_argument(format!(
                    "to_commit_id {to_commit:?} must be a {}-char hex digest (or specify repo_id)",
                    jj_server_common::COMMIT_ID_LENGTH * 2
                )));
            }
            validate_identifier(&repo_id, "repo_id")?;
            let bound = store.resolve_repo_project(&repo_id, "checking out").await?;
            if bound != project_id {
                return Err(tonic::Status::failed_precondition(format!(
                    "repository {repo_id:?} does not belong to project {project_id:?}"
                )));
            }
            RepoContext {
                store: store.composite_store(),
                project_id: bound,
                repo_id: repo_id.clone(),
                identity,
                index_root: self.inner.index_dir.clone(),
                repo_cache: Arc::clone(&self.inner.repo_cache),
                kill_switch: self.inner.kill_switch.clone(),
                metrics: self.inner.metrics.clone(),
            }
        };
        drop(store);

        let max_diff_bytes = self.inner.max_message_bytes;
        let resp = run_jj_blocking(move || async move {
            let commit = if is_full_hex {
                let jj_store = ctx.standalone_store()?;
                let bytes = hex::decode(&to_commit)
                    .map_err(|_| tonic::Status::invalid_argument("invalid to_commit_id hex"))?;
                jj_store
                    .get_commit_async(&CommitId::from_bytes(&bytes))
                    .await
                    .map_err(|e| match e {
                        jj_lib::backend::BackendError::ObjectNotFound { .. } => {
                            tonic::Status::not_found(format!(
                                "commit {to_commit:?} not found in project {project_id:?}"
                            ))
                        }
                        other => backend_status("load checkout commit", other),
                    })?
            } else {
                let repo = ctx.load_single_head_readonly().await?;
                evaluate_single_commit(repo.as_ref(), WorkspaceName::DEFAULT, &to_commit).await?
            };
            let jj_store = commit.store().clone();
            let from_tree = if from_tree_hex.is_empty() {
                MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone())
            } else {
                let bytes = hex::decode(&from_tree_hex)
                    .ok()
                    .filter(|b| b.len() == jj_server_common::TREE_ID_LENGTH)
                    .ok_or_else(|| {
                        tonic::Status::invalid_argument(format!(
                            "invalid from_tree_id {from_tree_hex:?}"
                        ))
                    })?;
                let tree_id = TreeId::from_bytes(&bytes);
                if tree_id != *jj_store.empty_tree_id() {
                    ctx.store
                        .get_tree(&ctx.project_id, &bytes)
                        .await
                        .map_err(|e| match e {
                            crate::store::StoreError::ObjectNotFound { .. } => {
                                tonic::Status::not_found(format!(
                                    "from_tree_id {from_tree_hex:?} not found in project {project_id:?}"
                                ))
                            }
                            other => tonic::Status::from(other),
                        })?;
                }
                MergedTree::resolved(jj_store.clone(), tree_id)
            };
            let changes = diff_trees_to_changes(
                &jj_store,
                &from_tree,
                &commit.tree(),
                max_diff_bytes,
                MAX_DIFF_CHANGE_ENTRIES,
            )
            .await?;
            Ok(CheckoutResponse {
                commit_id: commit.id().hex(),
                tree_id: primary_tree_hex(&commit),
                changes,
            })
        })
        .await?;
        Ok(tonic::Response::new(resp))
    }

    async fn close_workspace(
        &self,
        request: tonic::Request<CloseWorkspaceRequest>,
    ) -> Result<tonic::Response<CloseWorkspaceResponse>, tonic::Status> {
        let identity = caller_identity(&request);
        let req = request.into_inner();
        let (repo_id, name) = parse_workspace_id(&req.workspace_id)?;
        let ctx = match self
            .write_context(identity.as_ref(), &repo_id, "closing a workspace")
            .await
        {
            Ok(ctx) => ctx,
            Err(status) if status.code() == tonic::Code::NotFound => {
                return Ok(tonic::Response::new(CloseWorkspaceResponse {
                    closed: false,
                }));
            }
            Err(status) => return Err(status),
        };
        self.reject_if_quarantined(&repo_id)?;
        let ws_name = WorkspaceNameBuf::from(name.clone());
        let guard = self
            .inner
            .repo_write_locks
            .lock_repo_write(&ctx.repo_id)
            .await?;
        let closed = run_jj_blocking(move || async move {
            let _guard = guard;
            for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                if let Some(closed) = close_workspace_once(&ctx, &ws_name).await? {
                    if closed
                        && let Err(err) = ctx
                            .store
                            .delete_workspace_for_project(
                                &ctx.repo_id,
                                &ctx.project_id,
                                ws_name.as_str(),
                            )
                            .await
                    {
                        tracing::warn!(
                            repo_id = %ctx.repo_id,
                            workspace = %ws_name.as_str(),
                            error = %err,
                            "post-close Workspaces table delete failed"
                        );
                    }
                    return Ok(closed);
                }
                if attempt + 1 < MAX_PUBLISH_ATTEMPTS {
                    cas_backoff(attempt).await?;
                }
            }
            Err(exhausted_retries(&ctx.repo_id))
        })
        .await?;
        if closed {
            self.inner.metrics.record_workspace_deleted(&repo_id, &name);
        }
        Ok(tonic::Response::new(CloseWorkspaceResponse { closed }))
    }

    async fn read_tree(
        &self,
        request: tonic::Request<ReadTreeRequest>,
    ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
        use futures::StreamExt as _;

        let commit_scope = extract_commit_scope(&request)?;
        let store = self.inner.authorizer.authorize_read(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim();
        validate_identifier(project_id, "project_id")?;
        store.check_project_access(project_id)?;
        if let Some(scope) = commit_scope.as_ref()
            && scope.project_id != project_id
        {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped token is not authorized for project {project_id:?}"
            )));
        }
        if let Some(ref path) = req.path {
            jj_server_common::validate_optional_repo_path(path)
                .map_err(tonic::Status::invalid_argument)?;
        }

        let tree_id_bytes =
            parse_hex_digest(&req.tree_id, jj_server_common::TREE_ID_LENGTH, "tree_id")?;
        let canonical_tree_id = hex::encode(&tree_id_bytes);

        // Verify project existence before handling even the empty-tree sentinel so unknown
        // projects never return synthetic empty trees.
        let resolved_project = store
            .resolve_project_namespace(project_id, "reading trees")
            .await?;

        if let Some(scope) = commit_scope.as_ref() {
            if scope.project_id != resolved_project {
                return Err(tonic::Status::permission_denied(format!(
                    "commit-scoped token is not authorized for project {project_id:?}"
                )));
            }
            if !self
                .inner
                .is_tree_authorized_for_commit_scope(
                    &store.composite_store(),
                    scope,
                    &tree_id_bytes,
                )
                .await?
            {
                return Err(tonic::Status::permission_denied(format!(
                    "tree {canonical_tree_id} is not reachable from commit {}",
                    scope.commit_id
                )));
            }
        }

        if tree_id_bytes == jj_server_common::EMPTY_TREE_ID_BYTES {
            return Ok(tonic::Response::new(ReadTreeResponse {
                tree_id: canonical_tree_id,
                entries: Vec::new(),
            }));
        }

        let composite = store.composite_store();
        let raw_entries = composite
            .get_tree(&resolved_project, &tree_id_bytes)
            .await
            .map_err(tonic::Status::from)?;

        enum ValidatedEntry {
            File(jj_server_common::backend::File),
            Symlink(Vec<u8>),
            Tree(Vec<u8>),
        }

        const READ_TREE_ENTRY_OVERHEAD_BYTES: usize = 36;
        let max_response_bytes = self.inner.max_message_bytes;
        let base_header_bytes = canonical_tree_id.len().saturating_add(2);
        if base_header_bytes > max_response_bytes {
            return Err(tonic::Status::resource_exhausted(format!(
                "ReadTree response exceeded maximum size of {max_response_bytes} bytes"
            )));
        }

        let mut validated = Vec::with_capacity(raw_entries.len());
        let mut missing_size_ids = Vec::new();
        let mut seen_missing = HashSet::new();
        let mut symlink_ref_counts: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut min_response_bytes = base_header_bytes;
        for entry in raw_entries {
            let val = entry.value.and_then(|v| v.value).ok_or_else(|| {
                tonic::Status::internal(format!("tree entry {:?} missing TreeValue", entry.name))
            })?;
            let name_len = entry.name.len();
            let id_len = match val {
                tree_value::Value::File(file) => {
                    let id_len = file.id.len();
                    if file.size_bytes.is_none() && seen_missing.insert(file.id.clone()) {
                        missing_size_ids.push(file.id.clone());
                    }
                    validated.push((entry.name, ValidatedEntry::File(file)));
                    id_len
                }
                tree_value::Value::SymlinkId(sym_id) => {
                    let id_len = sym_id.len();
                    *symlink_ref_counts.entry(sym_id.clone()).or_insert(0) += 1;
                    validated.push((entry.name, ValidatedEntry::Symlink(sym_id)));
                    id_len
                }
                tree_value::Value::TreeId(sub_id) => {
                    let id_len = sub_id.len();
                    validated.push((entry.name, ValidatedEntry::Tree(sub_id)));
                    id_len
                }
                tree_value::Value::ConflictId(cid) => {
                    return Err(tonic::Status::failed_precondition(format!(
                        "tree entry {:?} has unresolved raw conflict {}",
                        entry.name,
                        hex::encode(&cid)
                    )));
                }
                tree_value::Value::GitSubmoduleId(submod_id) => {
                    return Err(tonic::Status::failed_precondition(format!(
                        "tree entry {:?} is a git submodule {} unsupported by ReadTree",
                        entry.name,
                        hex::encode(&submod_id)
                    )));
                }
            };
            min_response_bytes = min_response_bytes.saturating_add(
                name_len
                    .saturating_add(id_len.saturating_mul(2))
                    .saturating_add(READ_TREE_ENTRY_OVERHEAD_BYTES),
            );
        }
        if min_response_bytes > max_response_bytes {
            return Err(tonic::Status::resource_exhausted(format!(
                "ReadTree response exceeded maximum size of {max_response_bytes} bytes"
            )));
        }

        let blob_sizes = if missing_size_ids.is_empty() {
            HashMap::new()
        } else {
            composite
                .get_blob_sizes_batch(&resolved_project, &missing_size_ids)
                .await
                .map_err(tonic::Status::from)?
        };

        let mut symlink_targets: HashMap<Vec<u8>, String> = HashMap::new();
        if !symlink_ref_counts.is_empty() {
            let mut prefetched_response_bytes = min_response_bytes;
            let mut symlink_stream =
                futures::stream::iter(symlink_ref_counts.into_iter().map(|(sym_id, ref_count)| {
                    let composite = Arc::clone(&composite);
                    let proj = resolved_project.clone();
                    async move {
                        let target = composite
                            .get_symlink(&proj, &sym_id)
                            .await
                            .map_err(tonic::Status::from)?;
                        Ok::<_, tonic::Status>((sym_id, ref_count, target))
                    }
                }))
                .buffer_unordered(32);
            while let Some(fetched) = symlink_stream.next().await {
                let (sym_id, ref_count, target) = fetched?;
                let next_bytes = prefetched_response_bytes
                    .saturating_add(ref_count.saturating_mul(target.len()));
                if next_bytes > max_response_bytes {
                    return Err(tonic::Status::resource_exhausted(format!(
                        "ReadTree response exceeded maximum size of {max_response_bytes} bytes"
                    )));
                }
                prefetched_response_bytes = next_bytes;
                symlink_targets.insert(sym_id, target);
            }
        }

        let mut response_bytes = base_header_bytes;
        let charge_entry_bytes = |total: &mut usize,
                                  name_len: usize,
                                  object_id_bytes_len: usize,
                                  symlink_target_len: usize|
         -> Result<(), tonic::Status> {
            let entry_bytes = name_len
                .saturating_add(object_id_bytes_len.saturating_mul(2))
                .saturating_add(symlink_target_len)
                .saturating_add(READ_TREE_ENTRY_OVERHEAD_BYTES);
            let next = total.saturating_add(entry_bytes);
            if next > max_response_bytes {
                return Err(tonic::Status::resource_exhausted(format!(
                    "ReadTree response exceeded maximum size of {max_response_bytes} bytes"
                )));
            }
            *total = next;
            Ok(())
        };

        let initial_cap = validated
            .len()
            .min(max_response_bytes / READ_TREE_ENTRY_OVERHEAD_BYTES);
        let mut entries = Vec::with_capacity(initial_cap);
        for (name, val) in validated {
            let ws_entry = match val {
                ValidatedEntry::File(file) => {
                    let size_bytes = file
                        .size_bytes
                        .or_else(|| blob_sizes.get(&file.id).copied())
                        .ok_or_else(|| {
                            tonic::Status::not_found(format!(
                                "blob {} referenced by tree entry {:?} not found in project {:?}",
                                hex::encode(&file.id),
                                name,
                                resolved_project
                            ))
                        })?;
                    charge_entry_bytes(&mut response_bytes, name.len(), file.id.len(), 0)?;
                    let kind = if file.executable {
                        TreeEntryKind::Executable
                    } else {
                        TreeEntryKind::File
                    };
                    WsTreeEntry {
                        name,
                        kind: kind as i32,
                        object_id: hex::encode(&file.id),
                        size_bytes,
                        executable: file.executable,
                        symlink_target: String::new(),
                    }
                }
                ValidatedEntry::Symlink(sym_id) => {
                    let target = symlink_targets.get(&sym_id).ok_or_else(|| {
                        tonic::Status::internal(format!(
                            "symlink {} missing after prefetch",
                            hex::encode(&sym_id)
                        ))
                    })?;
                    charge_entry_bytes(
                        &mut response_bytes,
                        name.len(),
                        sym_id.len(),
                        target.len(),
                    )?;
                    let size_bytes = target.len() as u64;
                    WsTreeEntry {
                        name,
                        kind: TreeEntryKind::Symlink as i32,
                        object_id: hex::encode(&sym_id),
                        size_bytes,
                        executable: false,
                        symlink_target: target.clone(),
                    }
                }
                ValidatedEntry::Tree(sub_id) => {
                    charge_entry_bytes(&mut response_bytes, name.len(), sub_id.len(), 0)?;
                    WsTreeEntry {
                        name,
                        kind: TreeEntryKind::Tree as i32,
                        object_id: hex::encode(&sub_id),
                        size_bytes: 0,
                        executable: false,
                        symlink_target: String::new(),
                    }
                }
            };
            entries.push(ws_entry);
        }

        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(tonic::Response::new(ReadTreeResponse {
            tree_id: canonical_tree_id,
            entries,
        }))
    }

    type ReadBlobStream =
        tokio_stream::wrappers::ReceiverStream<Result<ReadBlobResponse, tonic::Status>>;

    async fn read_blob(
        &self,
        request: tonic::Request<ReadBlobRequest>,
    ) -> Result<tonic::Response<Self::ReadBlobStream>, tonic::Status> {
        const READ_BLOB_CHUNK_BYTES: usize = jj_server_common::FILE_STREAM_CHUNK_SIZE;

        let commit_scope = extract_commit_scope(&request)?;
        let store = self.inner.authorizer.authorize_read(&request);
        let req = request.into_inner();
        let project_id = req.project_id.trim();
        validate_identifier(project_id, "project_id")?;
        store.check_project_access(project_id)?;
        if let Some(scope) = commit_scope.as_ref()
            && scope.project_id != project_id
        {
            return Err(tonic::Status::permission_denied(format!(
                "commit-scoped token is not authorized for project {project_id:?}"
            )));
        }
        if let Some(ref path) = req.path {
            if path.is_empty() {
                return Err(tonic::Status::invalid_argument(
                    "ReadBlobRequest.path must not be empty when set",
                ));
            }
            jj_server_common::validate_optional_repo_path(path)
                .map_err(tonic::Status::invalid_argument)?;
        }

        let object_id_bytes = parse_hex_digest(
            &req.object_id,
            jj_server_common::FILE_ID_LENGTH,
            "object_id",
        )?;

        let resolved_project = store
            .resolve_project_namespace(project_id, "reading blobs")
            .await?;
        if let Some(scope) = commit_scope.as_ref() {
            if scope.project_id != resolved_project {
                return Err(tonic::Status::permission_denied(format!(
                    "commit-scoped token is not authorized for project {project_id:?}"
                )));
            }
            let reachable = self
                .inner
                .load_commit_reachable_objects(&store.composite_store(), scope)
                .await?;
            if !reachable.blobs.contains(&object_id_bytes) {
                return Err(tonic::Status::permission_denied(format!(
                    "blob {} is not reachable from commit {}",
                    hex::encode(&object_id_bytes),
                    scope.commit_id
                )));
            }
        }

        let max_bytes = if req.length == 0 {
            None
        } else {
            Some(req.length)
        };
        let (total_size, maybe_rx) = store
            .composite_store()
            .get_file_range_stream_with_size(
                &resolved_project,
                &object_id_bytes,
                req.offset,
                max_bytes,
            )
            .await
            .map_err(tonic::Status::from)?;

        let target_end = match max_bytes {
            None => total_size,
            Some(len) => req.offset.saturating_add(len).min(total_size),
        };
        let expected_len = target_end.saturating_sub(req.offset);

        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let span = tracing::Span::current();
        tokio::spawn(tracing::Instrument::instrument(
            async move {
                let Some(mut src_rx) = maybe_rx else {
                    let _ = tx
                        .send(Ok(ReadBlobResponse {
                            chunk: Vec::new(),
                            total_size,
                            eof: true,
                        }))
                        .await;
                    return;
                };

                let mut bytes_sent = 0u64;
                let mut pending_chunk: Option<Vec<u8>> = None;
                loop {
                    let item = tokio::select! {
                        biased;
                        () = tx.closed() => return,
                        next = src_rx.recv() => next,
                    };
                    let Some(item) = item else {
                        break;
                    };
                    match item {
                        Ok(bytes) => {
                            if bytes.is_empty() {
                                continue;
                            }
                            let remaining = expected_len.saturating_sub(bytes_sent);
                            if (bytes.len() as u64) > remaining {
                                let _ = tx
                                    .send(Err(tonic::Status::from(
                                        crate::store::StoreError::Corruption(format!(
                                            "blob stream exceeded expected length of {expected_len} bytes"
                                        )),
                                    )))
                                    .await;
                                return;
                            }
                            for sub in bytes.chunks(READ_BLOB_CHUNK_BYTES) {
                                if let Some(prev) = pending_chunk.replace(sub.to_vec())
                                    && tx
                                        .send(Ok(ReadBlobResponse {
                                            chunk: prev,
                                            total_size,
                                            eof: false,
                                        }))
                                        .await
                                        .is_err()
                                {
                                    return;
                                }
                                bytes_sent = bytes_sent.saturating_add(sub.len() as u64);
                            }
                        }
                        Err(err) => {
                            let _ = tx.send(Err(tonic::Status::from(err))).await;
                            return;
                        }
                    }
                }

                if bytes_sent != expected_len {
                    let _ = tx
                        .send(Err(tonic::Status::from(
                            crate::store::StoreError::Corruption(format!(
                                "blob stream terminated early after {bytes_sent}/{expected_len} bytes"
                            )),
                        )))
                        .await;
                    return;
                }
                let final_chunk = pending_chunk.unwrap_or_default();
                let _ = tx
                    .send(Ok(ReadBlobResponse {
                        chunk: final_chunk,
                        total_size,
                        eof: true,
                    }))
                    .await;
            },
            span,
        ));

        Ok(tonic::Response::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
    }
}
