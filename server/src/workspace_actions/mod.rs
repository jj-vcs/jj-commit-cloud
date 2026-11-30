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

//! Thin-client `cloudjj.v1.Workspaces` and `cloudjj.v1.Admin` services running `jj_lib`
//! in-process against [`CompositeStore`].
//!
//! # Authority and Crash-Safety Ordering
//! A workspace's `@` is the View's `wc_commit_ids[name]`, so the operation log is the only
//! durable workspace state. `WriteChanges` persists file and symlink content before recording
//! pending entries; snapshots write trees and commits through [`ServerBackend`] before the
//! operation that references them is published.
//!
//! # Concurrency and Merge Invariants
//! Each mutation loads the single operation head (merging divergent heads first) and publishes
//! by compare-and-swap on that head; a CAS loss reloads and re-runs the whole request, so
//! concurrent `OpenWorkspace` calls on different replicas converge on one `@` and one head.
//!
//! # Cross-Process and RPC Boundaries
//! Pending `WriteChanges` entries are held only in the receiving replica's memory (bounded by
//! entry bytes and workspace count). Deployments with several replicas must route a
//! workspace's `WriteChanges` and the `RunActions`/`Query` that consume them to the same
//! replica (session affinity); otherwise the consumer times out waiting for `min_seq`.
//! `ReadonlyRepo` is `!Send`, so `jj_lib` work runs on Tokio's blocking pool.
//!
//! [`ServerBackend`]: crate::jj_lib_adapters::ServerBackend

mod actions;
mod admin;
mod engine;
mod pending;
mod query;
mod revset_eval;
mod snapshot;
#[cfg(test)]
mod tests;

pub use admin::CloudJjAdminService;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use cc_common::cloudjj_v1::workspaces_server::Workspaces;
use cc_common::cloudjj_v1::{
    ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest, CloseWorkspaceResponse,
    OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest, QueryResponse, RunActionsRequest,
    RunActionsResponse, WriteChangesRequest, WriteChangesResponse, action,
};
use jj_lib::backend::{CommitId, TreeId};
use jj_lib::commit::Commit;
use jj_lib::hex_util::encode_reverse_hex;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::{WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::transaction::Transaction;

use self::actions::{
    ActionBatchOutcome, execute_action, get_or_create_wc_commit, run_commit_with_snapshotted_tree,
};
use self::engine::{
    MAX_PUBLISH_ATTEMPTS, RepoCache, RepoContext, backend_status, cas_backoff, is_cas_conflict,
    repo_write_mutex, run_jj_blocking,
};
use self::pending::{PendingChange, PendingKind, PendingRegistry};
use self::query::execute_query;
use self::revset_eval::{
    ensure_foreign_commits_indexed, evaluate_single_commit, parse_safe_repo_path,
    write_commit_dedup,
};
use self::snapshot::{
    apply_pending_changes_to_tree, collect_conflicted_paths, diff_trees_to_changes,
};
use crate::auth::{AuthorizedStoreFactory, CallerIdentity};
use crate::backend::validate_identifier;
use crate::cas_mirror::CasMirror;
use crate::hash_utils::try_compute_git_blob_hash;
use crate::metrics::ServerMetrics;

/// Tunables for the thin-client workspace service.
#[derive(Clone, Debug)]
pub struct WorkspacesConfig {
    /// Replica-local cache directory for per-repository `DefaultIndexStore` segments.
    pub index_dir: PathBuf,
    /// Cap on un-snapshotted content bytes per workspace (`RESOURCE_EXHAUSTED` beyond it).
    pub max_pending_bytes: i64,
    /// How long `RunActions` and `Query` wait for `min_seq` to arrive.
    pub flush_timeout: Duration,
    /// Cap on workspaces tracked by the pending-change registry.
    pub max_tracked_workspaces: usize,
    /// Bazel CAS that `Admin.MirrorTree` uploads commit trees into (`None` disables it).
    pub cas_mirror: Option<Arc<CasMirror>>,
}

impl Default for WorkspacesConfig {
    fn default() -> Self {
        Self {
            index_dir: std::env::temp_dir()
                .join(format!("jj-cc-server-index-{}", std::process::id())),
            max_pending_bytes: 256 * 1024 * 1024,
            flush_timeout: Duration::from_secs(10),
            max_tracked_workspaces: 65_536,
            cas_mirror: None,
        }
    }
}

struct Inner {
    authorizer: AuthorizedStoreFactory,
    metrics: ServerMetrics,
    pending: PendingRegistry,
    repo_cache: Arc<RepoCache>,
    config: WorkspacesConfig,
}

/// `cloudjj.v1.Workspaces` implementation.
#[derive(Clone)]
pub struct CloudJjWorkspacesService {
    inner: Arc<Inner>,
}

const DEFAULT_WORKSPACE_NAME: &str = "default";

fn caller_identity<T>(request: &tonic::Request<T>) -> Option<CallerIdentity> {
    request.extensions().get::<CallerIdentity>().cloned()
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
    if name.is_empty() || name.len() > 256 || name.contains('/') || name.contains('\0') {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid workspace name {name:?}: must be 1..=256 bytes without '/' or NUL"
        )));
    }
    Ok(())
}

fn primary_tree_hex(commit: &Commit) -> String {
    match commit.tree_ids().as_resolved() {
        Some(tid) => tid.hex(),
        None => cc_common::EMPTY_TREE_ID_HEX.to_string(),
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

impl CloudJjWorkspacesService {
    pub fn new(
        authorizer: AuthorizedStoreFactory,
        metrics: ServerMetrics,
        config: WorkspacesConfig,
    ) -> Self {
        let pending = PendingRegistry::new(config.max_pending_bytes, config.max_tracked_workspaces);
        Self {
            inner: Arc::new(Inner {
                authorizer,
                metrics,
                pending,
                repo_cache: Arc::new(RepoCache::default()),
                config,
            }),
        }
    }

    /// Returns the `cloudjj.v1.Admin` service sharing this service's caches.
    pub fn admin_service(&self) -> CloudJjAdminService {
        CloudJjAdminService::new(self.inner.clone())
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
            index_root: self.inner.config.index_dir.clone(),
            repo_cache: Arc::clone(&self.inner.repo_cache),
        })
    }

    async fn wait_for_seq(&self, workspace_id: &str, min_seq: i64) -> Result<(), tonic::Status> {
        let mut timeout = self.inner.config.flush_timeout;
        if let Some(rem) = crate::resilience::remaining_rpc_deadline() {
            timeout = timeout.min(rem);
        }
        self.inner
            .pending
            .wait_for_seq(workspace_id, min_seq, timeout)
            .await
    }
}

async fn resolve_base_commit(
    repo: &ReadonlyRepo,
    workspace_name: &WorkspaceName,
    base: &str,
) -> Result<Commit, tonic::Status> {
    let trimmed = base.trim();
    if trimmed.len() == cc_common::COMMIT_ID_LENGTH * 2
        && let Ok(bytes) = hex::decode(trimmed)
    {
        return repo
            .store()
            .get_commit_async(&CommitId::from_bytes(&bytes))
            .await
            .map_err(|_| {
                tonic::Status::not_found(format!("base_commit_id {trimmed:?} not found in project"))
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
    let desc = format!("add workspace {}", ws_name.as_str());
    Ok(publish(tx, desc).await?.map(|repo| {
        ctx.cache_repo(&repo);
        (repo, new_wc)
    }))
}

struct RunActionsResult {
    response: RunActionsResponse,
    tree_id: Option<TreeId>,
    wc_commit: CommitId,
    created_commits: usize,
}

async fn run_actions_once(
    ctx: &RepoContext,
    metrics: &ServerMetrics,
    ws_name: &WorkspaceNameBuf,
    snap: &pending::PendingSnapshot,
    req: &RunActionsRequest,
) -> Result<Option<RunActionsResult>, tonic::Status> {
    let t_load = Instant::now();
    let mut repo = ctx.load_at_single_head().await?;
    metrics.record_phase("ra_load_repo", t_load.elapsed());
    let mut tx = repo.start_transaction();
    tx.set_workspace_name(ws_name);
    let mut outcome = ActionBatchOutcome::default();
    let store = tx.repo().store().clone();

    let t_snap = Instant::now();
    let view_wc = get_or_create_wc_commit(tx.repo_mut(), ws_name, &mut outcome).await?;
    // The client's disk reflects the `@` last reported to it plus its pending changes; when
    // another writer moved `@` meanwhile, diff against what the client actually has.
    let actor_last = snap
        .last_wc_commit
        .clone()
        .unwrap_or_else(|| view_wc.id().clone());
    let same_base = actor_last == *view_wc.id();
    let actor_base_tree = if same_base {
        view_wc.tree()
    } else {
        match store.get_commit_async(&actor_last).await {
            Ok(c) => c.tree(),
            Err(_) => view_wc.tree(),
        }
    };
    let pre_action_actor_tree = apply_pending_changes_to_tree(
        &ctx.store,
        &ctx.project_id,
        &store,
        &actor_base_tree,
        &snap.changes,
    )
    .await?;
    let snapshotted_wc_tree = if same_base {
        pre_action_actor_tree.clone()
    } else {
        apply_pending_changes_to_tree(
            &ctx.store,
            &ctx.project_id,
            &store,
            &view_wc.tree(),
            &snap.changes,
        )
        .await?
    };

    let direct_commit = match req.actions.as_slice() {
        [single] if same_base => match single.action.as_ref() {
            Some(action::Action::Commit(c)) if c.paths.is_empty() => Some(c),
            _ => None,
        },
        _ => None,
    };

    if direct_commit.is_none()
        && snapshotted_wc_tree.tree_ids_and_labels() != view_wc.tree().tree_ids_and_labels()
    {
        let builder = tx
            .repo_mut()
            .rewrite_commit(&view_wc)
            .set_tree(snapshotted_wc_tree.clone())
            .detach();
        let new_wc = write_commit_dedup(tx.repo_mut(), builder).await?;
        outcome.record_touched(new_wc.id());
        tx.repo_mut()
            .set_wc_commit(ws_name.clone(), new_wc.id().clone())
            .map_err(|e| backend_status("snapshot set_wc_commit", e))?;
        tx.repo_mut()
            .rebase_descendants()
            .await
            .map_err(|e| backend_status("snapshot rebase_descendants", e))?;
        if req.actions.is_empty() {
            tx.set_is_snapshot(true);
            outcome.push_tx_desc("snapshot working copy");
        }
    }
    metrics.record_phase("ra_snapshot", t_snap.elapsed());

    let t_action = Instant::now();
    if let Some(c) = direct_commit {
        run_commit_with_snapshotted_tree(
            &mut tx,
            ws_name,
            &view_wc,
            snapshotted_wc_tree,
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

    if tx.repo().has_changes() {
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
        ctx.cache_repo(&published);
        repo = published;
        if let Some(preds) = &repo.operation().store_operation().commit_predecessors {
            for cid in preds.keys() {
                outcome.record_touched(cid);
            }
        }
    }

    let final_wc_id = repo
        .view()
        .get_wc_commit_id(ws_name)
        .cloned()
        .ok_or_else(|| tonic::Status::internal("workspace has no @ after RunActions"))?;
    let final_wc = repo
        .store()
        .get_commit_async(&final_wc_id)
        .await
        .map_err(|e| backend_status("load final @", e))?;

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
    let working_copy_changes =
        diff_trees_to_changes(repo.store(), &pre_action_actor_tree, &final_wc.tree()).await?;

    let created_commits = outcome.touched_commit_ids.len();
    Ok(Some(RunActionsResult {
        tree_id: final_wc.tree_ids().as_resolved().cloned(),
        wc_commit: final_wc.id().clone(),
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

/// Snapshots pending changes into `@` when they change its tree. Returns the repo to query
/// (or `None` on a CAS loss) and the `@` commit.
async fn snapshot_for_query(
    ctx: &RepoContext,
    ws_name: &WorkspaceNameBuf,
    pending: &[PendingChange],
) -> Result<Option<(Arc<ReadonlyRepo>, Commit)>, tonic::Status> {
    let repo = ctx.load_at_single_head().await?;
    if pending.is_empty() {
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
        return Ok(Some((repo, wc)));
    }
    let mut tx = repo.start_transaction();
    tx.set_workspace_name(ws_name);
    let mut outcome = ActionBatchOutcome::default();
    let view_wc = get_or_create_wc_commit(tx.repo_mut(), ws_name, &mut outcome).await?;
    let store = tx.repo().store().clone();
    let new_tree: MergedTree = apply_pending_changes_to_tree(
        &ctx.store,
        &ctx.project_id,
        &store,
        &view_wc.tree(),
        pending,
    )
    .await?;
    let mut wc = view_wc.clone();
    if new_tree.tree_ids_and_labels() != view_wc.tree().tree_ids_and_labels() {
        tx.set_is_snapshot(true);
        let builder = tx
            .repo_mut()
            .rewrite_commit(&view_wc)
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
    Ok(publish(tx, "snapshot working copy".to_string())
        .await?
        .map(|repo| {
            ctx.cache_repo(&repo);
            (repo, wc)
        }))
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

async fn persist_change_entry(
    store: &crate::store::CompositeStore,
    project_id: &str,
    entry: cc_common::cloudjj_v1::ChangeEntry,
) -> Result<PendingChange, tonic::Status> {
    let kind = entry.kind();
    let (pending_kind, object_id, size_bytes) = match kind {
        ChangeKind::File | ChangeKind::Executable => {
            let file_id = try_compute_git_blob_hash(&entry.content)
                .map_err(tonic::Status::invalid_argument)?;
            let size = entry.content.len() as i64;
            store
                .put_file(project_id, &file_id, Bytes::from(entry.content))
                .await?;
            let pk = if kind == ChangeKind::Executable || entry.executable {
                PendingKind::Executable
            } else {
                PendingKind::File
            };
            (pk, Some(file_id), size)
        }
        ChangeKind::Symlink => {
            let symlink_id = try_compute_git_blob_hash(entry.symlink_target.as_bytes())
                .map_err(tonic::Status::invalid_argument)?;
            store
                .put_symlink(project_id, &symlink_id, &entry.symlink_target)
                .await?;
            (
                PendingKind::Symlink,
                Some(symlink_id),
                entry.symlink_target.len() as i64,
            )
        }
        ChangeKind::Delete => (PendingKind::Delete, None, 0),
        ChangeKind::Unspecified => unreachable!("validated above"),
    };
    Ok(PendingChange {
        path: entry.path,
        seq: entry.seq,
        kind: pending_kind,
        object_id,
        size_bytes,
    })
}

/// Fast pre-filter before `ensure_foreign_commits_indexed` so queries without any full-length
/// hex commit ID in `args` (such as `jj status` or `jj log -n 5`) skip starting a transaction.
fn args_may_contain_commit_hex(args: &[String]) -> bool {
    let hex_len = cc_common::COMMIT_ID_LENGTH * 2;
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
impl Workspaces for CloudJjWorkspacesService {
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
        let name = match req.name.trim() {
            "" => DEFAULT_WORKSPACE_NAME.to_string(),
            n => n.to_string(),
        };
        validate_workspace_name(&name)?;

        let store = self
            .inner
            .authorizer
            .authorize_repo_write_identity(identity.as_ref(), &repo_id)?;
        let bound_project = store
            .register_repo_in_project(&repo_id, Some(&project_id), None)
            .await?;
        if bound_project != project_id {
            return Err(tonic::Status::failed_precondition(format!(
                "repository {repo_id:?} belongs to project {bound_project:?}, not {project_id:?}"
            )));
        }
        let ctx = RepoContext {
            store: store.composite_store(),
            project_id,
            repo_id: repo_id.clone(),
            identity,
            index_root: self.inner.config.index_dir.clone(),
            repo_cache: Arc::clone(&self.inner.repo_cache),
        };
        drop(store);

        let workspace_id = format!("{repo_id}/{name}");
        let base = req.base_commit_id;
        let ws_name = WorkspaceNameBuf::from(name.clone());
        let (op_hex, wc) = run_jj_blocking(move || async move {
            let lock = repo_write_mutex(&ctx.repo_id);
            let _guard = lock.lock().await;
            for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                if let Some((repo, wc)) = open_workspace_once(&ctx, &ws_name, &base).await? {
                    return Ok((repo.op_id().hex(), wc));
                }
                cas_backoff(attempt).await;
            }
            Err(exhausted_retries(&ctx.repo_id))
        })
        .await?;

        self.inner
            .pending
            .finish_snapshot(&workspace_id, None, wc.id().clone())?;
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
        request: tonic::Request<WriteChangesRequest>,
    ) -> Result<tonic::Response<WriteChangesResponse>, tonic::Status> {
        let t_wc = Instant::now();
        let identity = caller_identity(&request);
        let req = request.into_inner();
        let (repo_id, _) = parse_workspace_id(&req.workspace_id)?;
        let store = self
            .inner
            .authorizer
            .authorize_repo_write_identity(identity.as_ref(), &repo_id)?;

        for (idx, entry) in req.changes.iter().enumerate() {
            let expected = req.first_seq + idx as i64;
            if entry.seq != expected {
                return Err(tonic::Status::invalid_argument(format!(
                    "non-consecutive ChangeEntry.seq={}, expected {expected}",
                    entry.seq
                )));
            }
            parse_safe_repo_path(&entry.path)?;
            match entry.kind() {
                ChangeKind::Unspecified => {
                    return Err(tonic::Status::invalid_argument(format!(
                        "ChangeEntry.kind must be specified for path {:?}",
                        entry.path
                    )));
                }
                ChangeKind::Symlink if entry.symlink_target.contains('\0') => {
                    return Err(tonic::Status::invalid_argument(format!(
                        "symlink target for {:?} must not contain NUL byte",
                        entry.path
                    )));
                }
                _ => {}
            }
        }
        // Fail fast on a sequence gap before writing any content.
        self.inner
            .pending
            .check_next_seq(&req.workspace_id, req.first_seq)?;

        let project_id = store
            .resolve_repo_project(&repo_id, "writing workspace changes")
            .await?;
        let composite = store.composite_store();
        let entries = if req.changes.len() <= 1 {
            let mut out = Vec::with_capacity(req.changes.len());
            for entry in req.changes {
                out.push(persist_change_entry(&composite, &project_id, entry).await?);
            }
            out
        } else {
            futures::future::try_join_all(
                req.changes
                    .into_iter()
                    .map(|entry| persist_change_entry(&composite, &project_id, entry)),
            )
            .await?
        };
        let outcome = self
            .inner
            .pending
            .record(&req.workspace_id, req.first_seq, entries)?;
        self.inner.metrics.record_phase("wc_total", t_wc.elapsed());
        Ok(tonic::Response::new(WriteChangesResponse {
            applied_seq: outcome.applied_seq,
            pending_bytes: outcome.pending_bytes,
        }))
    }

    async fn run_actions(
        &self,
        request: tonic::Request<RunActionsRequest>,
    ) -> Result<tonic::Response<RunActionsResponse>, tonic::Status> {
        let t_ra = Instant::now();
        let identity = caller_identity(&request);
        let req = request.into_inner();
        let (repo_id, name) = parse_workspace_id(&req.workspace_id)?;
        let ctx = self
            .write_context(identity.as_ref(), &repo_id, "running workspace actions")
            .await?;
        self.wait_for_seq(&req.workspace_id, req.min_seq).await?;

        let this = self.clone();
        let workspace_id = req.workspace_id.clone();
        let result = run_jj_blocking(move || async move {
            let ws_name = WorkspaceNameBuf::from(name);
            let lock = repo_write_mutex(&ctx.repo_id);
            let _guard = lock.lock().await;
            for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                let snap = this.inner.pending.snapshot(&workspace_id);
                if let Some(res) =
                    run_actions_once(&ctx, &this.inner.metrics, &ws_name, &snap, &req).await?
                {
                    this.inner.pending.finish_snapshot(
                        &workspace_id,
                        snap.max_seq,
                        res.wc_commit.clone(),
                    )?;
                    return Ok(res);
                }
                cas_backoff(attempt).await;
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
        let identity = caller_identity(&request);
        let req = request.into_inner();
        let (repo_id, name) = parse_workspace_id(&req.workspace_id)?;
        let ctx = self
            .write_context(identity.as_ref(), &repo_id, "querying a workspace")
            .await?;
        self.wait_for_seq(&req.workspace_id, req.min_seq).await?;

        let this = self.clone();
        let workspace_id = req.workspace_id.clone();
        let resp = run_jj_blocking(move || async move {
            let ws_name = WorkspaceNameBuf::from(name);
            let initial_snap = this.inner.pending.snapshot(&workspace_id);
            let (repo, wc) = if initial_snap.changes.is_empty() {
                snapshot_for_query(&ctx, &ws_name, &[])
                    .await?
                    .ok_or_else(|| exhausted_retries(&ctx.repo_id))?
            } else {
                let lock = repo_write_mutex(&ctx.repo_id);
                let _guard = lock.lock().await;
                let mut loaded = None;
                for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                    let snap = this.inner.pending.snapshot(&workspace_id);
                    if let Some((repo, wc)) =
                        snapshot_for_query(&ctx, &ws_name, &snap.changes).await?
                    {
                        if !snap.changes.is_empty() {
                            this.inner.pending.finish_snapshot(
                                &workspace_id,
                                snap.max_seq,
                                wc.id().clone(),
                            )?;
                        }
                        loaded = Some((repo, wc));
                        break;
                    }
                    cas_backoff(attempt).await;
                }
                loaded.ok_or_else(|| exhausted_retries(&ctx.repo_id))?
            };

            // Full commit IDs from sibling repositories in the project are indexed into an
            // unpublished operation so revsets can name them without moving the head.
            let query_repo = if args_may_contain_commit_hex(&req.args) {
                let mut tmp_tx = repo.start_transaction();
                ensure_foreign_commits_indexed(tmp_tx.repo_mut(), &req.args).await?;
                if tmp_tx.repo().has_changes() {
                    tmp_tx
                        .write("index commits for query")
                        .await
                        .map(|u| u.leave_unpublished())
                        .map_err(|e| backend_status("index commits for query", e))?
                } else {
                    repo.clone()
                }
            } else {
                repo.clone()
            };
            let qres = execute_query(
                &query_repo,
                &ws_name,
                &wc,
                &req.command,
                &req.args,
                req.max_bytes,
            )
            .await?;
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
        let is_full_hex = to_commit.len() == cc_common::COMMIT_ID_LENGTH * 2
            && to_commit.bytes().all(|b| b.is_ascii_hexdigit());
        let store = self
            .inner
            .authorizer
            .authorize_read_identity(identity.as_ref());
        let ctx = if is_full_hex {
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
                index_root: self.inner.config.index_dir.clone(),
                repo_cache: Arc::clone(&self.inner.repo_cache),
            }
        } else {
            if repo_id.is_empty() {
                return Err(tonic::Status::invalid_argument(format!(
                    "to_commit_id {to_commit:?} must be a {}-char hex digest (or specify repo_id)",
                    cc_common::COMMIT_ID_LENGTH * 2
                )));
            }
            validate_identifier(&repo_id, "repo_id")?;
            let bound = store.resolve_repo_project(&repo_id, "checking out").await?;
            if bound != project_id {
                return Err(tonic::Status::invalid_argument(format!(
                    "repository {repo_id:?} does not belong to project {project_id:?}"
                )));
            }
            RepoContext {
                store: store.composite_store(),
                project_id: bound,
                repo_id: repo_id.clone(),
                identity,
                index_root: self.inner.config.index_dir.clone(),
                repo_cache: Arc::clone(&self.inner.repo_cache),
            }
        };
        drop(store);

        let resp = run_jj_blocking(move || async move {
            let commit = if is_full_hex {
                let jj_store = ctx.standalone_store()?;
                let bytes = hex::decode(&to_commit)
                    .map_err(|_| tonic::Status::invalid_argument("invalid to_commit_id hex"))?;
                jj_store
                    .get_commit_async(&CommitId::from_bytes(&bytes))
                    .await
                    .map_err(|_| {
                        tonic::Status::not_found(format!(
                            "commit {to_commit:?} not found in project {project_id:?}"
                        ))
                    })?
            } else {
                let repo = ctx.load_at_single_head().await?;
                evaluate_single_commit(repo.as_ref(), WorkspaceName::DEFAULT, &to_commit).await?
            };
            let jj_store = commit.store().clone();
            let from_tree = if from_tree_hex.is_empty() {
                MergedTree::resolved(jj_store.clone(), jj_store.empty_tree_id().clone())
            } else {
                let bytes = hex::decode(&from_tree_hex)
                    .ok()
                    .filter(|b| b.len() == cc_common::TREE_ID_LENGTH)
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
                        .map_err(|_| {
                            tonic::Status::not_found(format!(
                                "from_tree_id {from_tree_hex:?} not found in project {project_id:?}"
                            ))
                        })?;
                }
                MergedTree::resolved(jj_store.clone(), tree_id)
            };
            let changes = diff_trees_to_changes(&jj_store, &from_tree, &commit.tree()).await?;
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
                self.inner.pending.remove(&req.workspace_id);
                return Ok(tonic::Response::new(CloseWorkspaceResponse {
                    closed: false,
                }));
            }
            Err(status) => return Err(status),
        };
        let ws_name = WorkspaceNameBuf::from(name.clone());
        let closed = run_jj_blocking(move || async move {
            let lock = repo_write_mutex(&ctx.repo_id);
            let _guard = lock.lock().await;
            for attempt in 0..MAX_PUBLISH_ATTEMPTS {
                if let Some(closed) = close_workspace_once(&ctx, &ws_name).await? {
                    return Ok(closed);
                }
                cas_backoff(attempt).await;
            }
            Err(exhausted_retries(&ctx.repo_id))
        })
        .await?;
        self.inner.pending.remove(&req.workspace_id);
        if closed {
            self.inner.metrics.record_workspace_deleted(&repo_id, &name);
        }
        Ok(tonic::Response::new(CloseWorkspaceResponse { closed }))
    }
}
