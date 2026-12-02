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
//! table is kept in sync on `OpenWorkspace`, `RunActions`, and `CloseWorkspace`.
//!
//! # Concurrency and Merge Invariants
//! Each mutation loads the single operation head (merging divergent heads first while honoring
//! `ReconcileKillSwitch`) and publishes by compare-and-swap on that head; a CAS loss reloads and
//! re-runs the whole request, so concurrent `OpenWorkspace` calls on different replicas converge
//! on one `@` and one head.
//!
//! # Cross-Process and RPC Boundaries
//! All implemented RPCs (`OpenWorkspace`, `RunActions`, `Query`, `Checkout`, `CloseWorkspace`,
//! and `Admin`) are stateless across replicas. `WriteChanges` returns `UNIMPLEMENTED` until
//! durable database-backed staging lands. `ReadonlyRepo` is `!Send`, so `jj_lib` work runs on
//! Tokio's blocking pool behind a bounded semaphore.

mod actions;
mod admin;
mod engine;
mod query;
mod revset_eval;
mod snapshot;
#[cfg(test)]
mod tests;

pub use admin::JjServerAdminService;

use std::collections::{BTreeSet, HashSet};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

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
    CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest, CloseWorkspaceResponse,
    OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest, QueryResponse, RunActionsRequest,
    RunActionsResponse, WriteChangesRequest, WriteChangesResponse, action,
};

use self::actions::{
    ActionBatchOutcome, execute_action, get_or_create_wc_commit, run_commit_with_snapshotted_tree,
};
use self::engine::{
    MAX_PUBLISH_ATTEMPTS, RepoContext, RepoWriteLocks, backend_status, cas_backoff,
    is_cas_conflict, run_jj_blocking,
};
use self::query::ParsedQuery;
use self::revset_eval::{
    ensure_foreign_commits_indexed, evaluate_single_commit, write_commit_dedup,
};
use self::snapshot::{MAX_DIFF_CHANGE_ENTRIES, collect_conflicted_paths, diff_trees_to_changes};
use crate::auth::{AuthorizedStoreFactory, CallerIdentity, CallerKind, CommitTokenScope};
use crate::backend::validate_identifier;
use crate::metrics::ServerMetrics;
use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode, quarantine_status};

/// Tunables for the thin-client workspace service.
#[derive(Clone, Debug)]
pub struct WorkspacesConfig {
    /// Optional replica-local cache directory for per-repository `DefaultIndexStore` segments.
    /// When `None`, a randomized `0o700` temporary directory is created per service instance.
    pub index_dir: Option<PathBuf>,
    /// Per-repository op-head reconciliation kill switch (honored on mutations and merges).
    pub kill_switch: ReconcileKillSwitch,
    /// Maximum gRPC message size in bytes used to bound tree-diff materialization.
    pub max_message_bytes: usize,
}

impl Default for WorkspacesConfig {
    fn default() -> Self {
        Self {
            index_dir: None,
            kill_switch: ReconcileKillSwitch::new(),
            max_message_bytes: jj_server_common::MAX_GRPC_MESSAGE_BYTES,
        }
    }
}

#[derive(Default)]
struct CommitReachableObjects {
    trees: HashSet<Vec<u8>>,
}

const COMMIT_SCOPE_CACHE_CAPACITY: usize = 256;
const MAX_COMMIT_SCOPE_TREES: usize = 100_000;
const MAX_ACTIONS_PER_REQUEST: usize = 256;

fn push_reachable_tree(
    trees: &mut HashSet<Vec<u8>>,
    queue: &mut Vec<Vec<u8>>,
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
    trees.insert(tid.clone());
    queue.push(tid);
    Ok(())
}

async fn collect_reachable_trees_capped(
    composite: &crate::store::CompositeStore,
    project_id: &str,
    seed_trees: Vec<Vec<u8>>,
    max_trees: usize,
) -> Result<CommitReachableObjects, tonic::Status> {
    let mut reachable = CommitReachableObjects::default();
    reachable
        .trees
        .insert(jj_server_common::EMPTY_TREE_ID_BYTES.to_vec());
    let mut queue: Vec<Vec<u8>> = Vec::new();
    for tid in seed_trees {
        push_reachable_tree(&mut reachable.trees, &mut queue, tid, max_trees)?;
    }

    while let Some(tree_id) = queue.pop() {
        if tree_id == jj_server_common::EMPTY_TREE_ID_BYTES {
            continue;
        }
        let entries = composite
            .get_tree(project_id, &tree_id)
            .await
            .map_err(tonic::Status::from)?;
        for entry in entries {
            if let Some(tree_value::Value::TreeId(sub_id)) = entry.value.and_then(|v| v.value) {
                push_reachable_tree(&mut reachable.trees, &mut queue, sub_id, max_trees)?;
            }
        }
    }

    Ok(reachable)
}

struct Inner {
    authorizer: AuthorizedStoreFactory,
    metrics: ServerMetrics,
    commit_scope_cache: Mutex<lru::LruCache<CommitTokenScope, Arc<CommitReachableObjects>>>,
    repo_write_locks: RepoWriteLocks,
    index_dir: PathBuf,
    _owned_index_dir: Option<Arc<tempfile::TempDir>>,
    kill_switch: ReconcileKillSwitch,
    max_message_bytes: usize,
}

impl Inner {
    async fn is_tree_authorized_for_commit_scope(
        &self,
        composite: &crate::store::CompositeStore,
        scope: &CommitTokenScope,
        tree_id: &[u8],
    ) -> Result<bool, tonic::Status> {
        if tree_id == jj_server_common::EMPTY_TREE_ID_BYTES {
            return Ok(true);
        }
        if let Some(cached) = self
            .commit_scope_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(scope)
            .cloned()
        {
            return Ok(cached.trees.contains(tree_id));
        }

        let commit_bytes = hex::decode(&scope.commit_id).map_err(|_| {
            tonic::Status::unauthenticated("invalid commit_id in commit-scoped token")
        })?;
        let mut seed_trees: Vec<Vec<u8>> = Vec::new();
        if let Some(base_tree_hex) = scope.base_tree_id.as_deref() {
            let base_tree_bytes = hex::decode(base_tree_hex).map_err(|_| {
                tonic::Status::unauthenticated("invalid base_tree_id in commit-scoped token")
            })?;
            if base_tree_bytes.as_slice() == tree_id {
                return Ok(true);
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
                    if root_tid.as_slice() == tree_id {
                        return Ok(true);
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
                        if root_tid.as_slice() == tree_id {
                            return Ok(true);
                        }
                        seed_trees.push(root_tid);
                    }
                }
            }
        }

        let reachable = collect_reachable_trees_capped(
            composite,
            &scope.project_id,
            seed_trees,
            MAX_COMMIT_SCOPE_TREES,
        )
        .await?;
        let authorized = reachable.trees.contains(tree_id);
        let arc = Arc::new(reachable);
        self.commit_scope_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .put(scope.clone(), arc);
        Ok(authorized)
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
    tx: Transaction,
    description: String,
) -> Result<Option<Arc<ReadonlyRepo>>, tonic::Status> {
    match tx.commit(description).await {
        Ok(repo) => Ok(Some(repo)),
        Err(err) if is_cas_conflict(&err) => Ok(None),
        Err(err) => Err(backend_status("publish operation", err)),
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
        Self {
            inner: Arc::new(Inner {
                authorizer,
                metrics,
                commit_scope_cache: Mutex::new(lru::LruCache::new(
                    NonZeroUsize::new(COMMIT_SCOPE_CACHE_CAPACITY)
                        .expect("COMMIT_SCOPE_CACHE_CAPACITY > 0"),
                )),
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
                "min_seq > 0 requires durable WriteChanges staging, not yet implemented",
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
    let Some(published) = publish(tx, desc).await? else {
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

async fn run_actions_once(
    ctx: &RepoContext,
    metrics: &ServerMetrics,
    ws_name: &WorkspaceNameBuf,
    req: &RunActionsRequest,
    max_diff_bytes: usize,
) -> Result<Option<RunActionsResult>, tonic::Status> {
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

    let pre_action_actor_tree = view_wc.tree();
    let direct_commit = match req.actions.as_slice() {
        [single] => match single.action.as_ref() {
            Some(action::Action::Commit(c)) if c.paths.is_empty() => Some(c),
            _ => None,
        },
        _ => None,
    };
    metrics.record_phase("ra_snapshot", t_snap.elapsed());

    let t_action = Instant::now();
    if let Some(c) = direct_commit {
        run_commit_with_snapshotted_tree(
            &mut tx,
            ws_name,
            &view_wc,
            view_wc.tree(),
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
        let Some(published) = publish(tx, tx_desc).await? else {
            return Ok(None);
        };
        metrics.record_phase("ra_tx_commit", t_commit.elapsed());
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
    Ok(publish(tx, desc).await?.map(|_| true))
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
            "WriteChanges requires durable server-side staging, not yet implemented",
        ))
    }

    async fn run_actions(
        &self,
        request: tonic::Request<RunActionsRequest>,
    ) -> Result<tonic::Response<RunActionsResponse>, tonic::Status> {
        let t_ra = Instant::now();
        let identity = caller_identity(&request);
        let req = request.into_inner();
        let (repo_id, name) = parse_workspace_id(&req.workspace_id)?;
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
                if let Some(res) =
                    run_actions_once(&ctx, &metrics, &ws_name, &req, max_diff_bytes).await?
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
        let req = request.into_inner();
        let (repo_id, name) = parse_workspace_id(&req.workspace_id)?;
        Self::reject_if_min_seq_unsupported(req.min_seq)?;
        let parsed = ParsedQuery::parse(&req.command, &req.args, req.max_bytes)?;
        let ctx = self
            .read_context(identity.as_ref(), &repo_id, "querying a workspace")
            .await?;

        let resp = run_jj_blocking(move || async move {
            let ws_name = WorkspaceNameBuf::from(name);
            let (repo, wc) = load_for_query(&ctx, &ws_name).await?;

            // Index full commit IDs from sibling repositories in memory only, scanning only
            // revset-bearing arguments (never `status`, `op log`, paths, or `--template` values).
            let revset_args: Vec<String> = parsed
                .revset_args()
                .into_iter()
                .map(str::to_string)
                .collect();
            let qres = if revset_args.is_empty() {
                parsed.execute(repo.as_ref(), &ws_name, &wc).await?
            } else {
                let mut tmp_tx = repo.start_transaction();
                let indexed_foreign =
                    ensure_foreign_commits_indexed(tmp_tx.repo_mut(), &revset_args).await?;
                if indexed_foreign {
                    parsed.execute(tmp_tx.repo(), &ws_name, &wc).await?
                } else {
                    drop(tmp_tx);
                    parsed.execute(repo.as_ref(), &ws_name, &wc).await?
                }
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
        let commit_scope = request.extensions().get::<CommitTokenScope>().cloned();
        if identity
            .as_ref()
            .is_some_and(|id| id.kind == CallerKind::CommitScoped)
            && commit_scope.is_none()
        {
            return Err(tonic::Status::permission_denied(
                "commit-scoped token is missing required commit scope",
            ));
        }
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
}
