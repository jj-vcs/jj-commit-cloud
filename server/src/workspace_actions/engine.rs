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

//! In-process `jj_lib` repository loading and compare-and-swap publication for the
//! thin-client services.
//!
//! # Concurrency and Merge Invariants
//! [`RepoContext::load_at_single_head`] attaches `CasOpHeadsStore` so every `Transaction::commit`
//! publishes through `CompositeStore::compare_and_swap_op_heads_for_project` against its own base
//! head and fails with [`StoreError::CasConflict`] if another writer advanced the heads first.
//! An opt-in `RepoCache` (disabled by default) caches single-head `ReadonlyRepo` instances keyed
//! by `(project_id, repo_id, caller)` after auth and `get_op_heads_for_project`, hitting only on
//! a matching `op_id`.
//! Divergent heads are merged with `RepoLoader::load_at_head` under the same CAS before a
//! caller's transaction starts. In-process writers to one repository acquire
//! [`RepoWriteLocks::lock_repo_write`] asynchronously before entering [`run_jj_blocking`] so
//! queued waiters never occupy Tokio's blocking pool or starve other repositories.
//!
//! # Cross-Process and RPC Boundaries
//! `ReadonlyRepo` and `Transaction` are `!Send`, so [`run_jj_blocking`] bounds concurrent workers
//! behind a global semaphore before running each request on Tokio's blocking pool with the
//! caller's gRPC deadline, metrics, and drop-cancellation signal enforced inside `block_on`.
//! The `DefaultIndexStore` lives in a replica-local cache directory; it is rebuilt from the
//! operation log on demand and never holds authoritative state.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::default_index::DefaultIndexStore;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_heads_store::{OpHeadsStore, OpHeadsStoreError, OpHeadsStoreLock};
use jj_lib::op_store::{OpStore, OperationId};
use jj_lib::operation::Operation;
use jj_lib::repo::{ReadonlyRepo, RepoLoader};
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::store::Store as JjStore;
use lru::LruCache;
use sha2::{Digest as _, Sha256};

use crate::auth::{CallerIdentity, CallerKind};
use crate::jj_lib_adapters::{
    OpWalkBudget, OpWalkCapExceeded, ServerBackend, ServerOpHeadsStore, ServerOpHeadsStoreNoLock,
    ServerOpStore, ServerSubmoduleStore, ServerWorkspaceStore, with_op_walk_budget,
};
use crate::metrics::ServerMetrics;
use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode, quarantine_status};
use crate::store::{CompositeStore, StoreError};

/// Upper bound on operation reads per request. Building a cold `DefaultIndexStore` walks the
/// whole operation log once, so this is far above the reconciler's interactive budget.
const MAX_WORKSPACE_OP_READS: usize = 1_000_000;

/// Per-cached-repo caps on decoded operations and views kept inside `ServerOpStore`,
/// bounding total RAM across all entries in [`RepoCache`].
const CACHED_REPO_OP_CACHE_CAPACITY: usize = 512;
const CACHED_REPO_VIEW_CACHE_CAPACITY: usize = 64;

/// Attempts to publish one mutation before giving up with `ABORTED`.
pub(crate) const MAX_PUBLISH_ATTEMPTS: usize = 16;

/// Upper bound on concurrent [`run_jj_blocking`] workers occupying Tokio's blocking pool, kept
/// well below Tokio's default 512 blocking thread cap so inner storage `spawn_blocking` calls
/// (such as SQLite and local filesystem blobs) never starve.
pub(crate) const MAX_CONCURRENT_JJ_BLOCKING: usize = 128;

static JJ_BLOCKING_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_JJ_BLOCKING)));

/// Per-service map of weak async mutexes serializing in-process mutations per `repo_id`.
#[derive(Default)]
pub(crate) struct RepoWriteLocks {
    locks: Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

impl RepoWriteLocks {
    /// Returns the in-process async mutex serializing workspace mutations on `repo_id`.
    pub(crate) fn mutex_for(&self, repo_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        if locks.len() > 64 {
            locks.retain(|_, weak| weak.strong_count() > 0);
        }
        if let Some(existing) = locks.get(repo_id).and_then(std::sync::Weak::upgrade) {
            return existing;
        }
        let fresh = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(repo_id.to_string(), Arc::downgrade(&fresh));
        fresh
    }

    /// Acquires the per-repository async write mutex on the calling runtime, respecting the active
    /// gRPC deadline so waiters never block past `DEADLINE_EXCEEDED` or consume blocking threads.
    pub(crate) async fn lock_repo_write(
        &self,
        repo_id: &str,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, tonic::Status> {
        let lock = self.mutex_for(repo_id);
        match crate::resilience::remaining_rpc_deadline() {
            Some(rem) if rem.is_zero() => Err(tonic::Status::deadline_exceeded(
                "workspace action deadline exceeded waiting for repository lock",
            )),
            Some(rem) => match tokio::time::timeout(rem, lock.lock_owned()).await {
                Ok(guard) => Ok(guard),
                Err(_) => Err(tonic::Status::deadline_exceeded(
                    "workspace action deadline exceeded waiting for repository lock",
                )),
            },
            None => Ok(lock.lock_owned().await),
        }
    }
}

async fn acquire_jj_blocking_slot(
    slots: &Arc<tokio::sync::Semaphore>,
) -> Result<tokio::sync::OwnedSemaphorePermit, tonic::Status> {
    match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => Err(tonic::Status::deadline_exceeded(
            "workspace action deadline exceeded waiting for worker slot",
        )),
        Some(rem) => match tokio::time::timeout(rem, slots.clone().acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(tonic::Status::internal(
                "workspace actions concurrency limiter closed",
            )),
            Err(_) => Err(tonic::Status::deadline_exceeded(
                "workspace action deadline exceeded waiting for worker slot",
            )),
        },
        None => {
            slots.clone().acquire_owned().await.map_err(|_| {
                tonic::Status::internal("workspace actions concurrency limiter closed")
            })
        }
    }
}

/// Signals cancellation to the inner `handle.block_on` task when the outer [`run_jj_blocking`]
/// future is dropped before completion.
struct CancelOnDrop {
    tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl CancelOnDrop {
    fn new(tx: tokio::sync::oneshot::Sender<()>) -> Self {
        Self { tx: Some(tx) }
    }

    fn disarm(&mut self) {
        self.tx = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(());
        }
    }
}

/// Runs a `!Send` `jj_lib` future to completion on Tokio's blocking pool, bounded by
/// [`MAX_CONCURRENT_JJ_BLOCKING`], propagating the active gRPC deadline and metrics sink and
/// aborting the inner future promptly on caller cancellation or deadline expiry.
pub(crate) async fn run_jj_blocking<F, Fut, T>(f: F) -> Result<T, tonic::Status>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, tonic::Status>> + 'static,
    T: Send + 'static,
{
    run_jj_blocking_with_slots(&JJ_BLOCKING_SLOTS, f).await
}

pub(crate) async fn run_jj_blocking_with_slots<F, Fut, T>(
    slots: &Arc<tokio::sync::Semaphore>,
    f: F,
) -> Result<T, tonic::Status>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, tonic::Status>> + 'static,
    T: Send + 'static,
{
    let deadline = crate::resilience::current_rpc_deadline();
    let metrics = crate::resilience::current_rpc_metrics();
    let permit = acquire_jj_blocking_slot(slots).await?;
    let handle = tokio::runtime::Handle::current();
    let metrics_for_join = metrics.clone();
    let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let mut cancel_guard = CancelOnDrop::new(cancel_tx);
    let join = tokio::task::spawn_blocking(move || {
        // Hold the semaphore permit until this blocking OS thread exits.
        let _permit = permit;
        handle.block_on(crate::resilience::with_rpc_context(
            deadline,
            metrics,
            with_op_walk_budget(OpWalkBudget::new(MAX_WORKSPACE_OP_READS), async move {
                if matches!(
                    cancel_rx.try_recv(),
                    Ok(()) | Err(tokio::sync::oneshot::error::TryRecvError::Closed)
                ) {
                    return Err(tonic::Status::cancelled("workspace action cancelled"));
                }
                if let Some(d) = deadline
                    && d <= std::time::Instant::now()
                {
                    return Err(tonic::Status::deadline_exceeded(
                        "workspace action deadline exceeded",
                    ));
                }
                let deadline_fut = async {
                    match deadline {
                        Some(d) => {
                            tokio::time::sleep_until(tokio::time::Instant::from_std(d)).await
                        }
                        None => std::future::pending::<()>().await,
                    }
                };
                tokio::pin!(deadline_fut);
                let work_fut = f();
                tokio::pin!(work_fut);
                tokio::select! {
                    biased;
                    _ = &mut cancel_rx => {
                        Err(tonic::Status::cancelled("workspace action cancelled"))
                    }
                    () = &mut deadline_fut => {
                        Err(tonic::Status::deadline_exceeded(
                            "workspace action deadline exceeded",
                        ))
                    }
                    res = &mut work_fut => res,
                }
            }),
        ))
    });
    let join_res = join.await;
    cancel_guard.disarm();
    match join_res {
        Ok(res) => res,
        Err(join_err) => {
            let panicked = crate::resilience::handle_join_error(
                "workspace actions worker",
                join_err,
                metrics_for_join.as_ref(),
            );
            Err(if panicked {
                tonic::Status::internal("internal server error")
            } else {
                tonic::Status::cancelled("workspace actions worker cancelled")
            })
        }
    }
}

/// Walks `err`'s error chain including `jj_lib` `#[error(transparent)]` wrappers whose
/// `Error::source()` skips boxed inner errors (`Other(Box<dyn Error>)`, `RepoLoaderError`,
/// `TransactionCommitError`, `EditCommitError`, `DefaultIndexStoreError`, `UnifiedDiffError`,
/// `WalkPredecessorsError`, `OpsetEvaluationError`, `RevsetEvaluationError`,
/// `RevsetResolutionError`, `std::io::Error`).
pub(crate) fn find_typed_error<'a, T: std::error::Error + 'static>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    let mut current: Option<&'a (dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(typed) = e.downcast_ref::<T>() {
            return Some(typed);
        }
        if let Some(edit_err) = e.downcast_ref::<jj_lib::repo::EditCommitError>() {
            let inner: &(dyn std::error::Error + 'static) = match edit_err {
                jj_lib::repo::EditCommitError::WorkingCopyCommitNotFound(be)
                | jj_lib::repo::EditCommitError::BackendError(be) => be,
                jj_lib::repo::EditCommitError::RewriteRootCommit(r) => r,
                jj_lib::repo::EditCommitError::IndexError(ie) => ie,
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(be) = e.downcast_ref::<jj_lib::backend::BackendError>() {
            let inner: Option<&(dyn std::error::Error + 'static)> = match be {
                jj_lib::backend::BackendError::Other(s)
                | jj_lib::backend::BackendError::ReadObject { source: s, .. }
                | jj_lib::backend::BackendError::ReadAccessDenied { source: s, .. }
                | jj_lib::backend::BackendError::ReadFile { source: s, .. }
                | jj_lib::backend::BackendError::WriteObject { source: s, .. } => Some(s.as_ref()),
                jj_lib::backend::BackendError::ObjectNotFound {
                    source: Some(s), ..
                } => Some(s.as_ref()),
                _ => None,
            };
            if let Some(found) = inner.and_then(find_typed_error::<T>) {
                return Some(found);
            }
        } else if let Some(oe) = e.downcast_ref::<jj_lib::op_store::OpStoreError>() {
            let inner: Option<&(dyn std::error::Error + 'static)> = match oe {
                jj_lib::op_store::OpStoreError::Other(s)
                | jj_lib::op_store::OpStoreError::ReadObject { source: s, .. }
                | jj_lib::op_store::OpStoreError::WriteObject { source: s, .. } => Some(s.as_ref()),
                jj_lib::op_store::OpStoreError::ObjectNotFound {
                    source: Some(s), ..
                } => Some(s.as_ref()),
                jj_lib::op_store::OpStoreError::ObjectNotFound { source: None, .. } => None,
            };
            if let Some(found) = inner.and_then(find_typed_error::<T>) {
                return Some(found);
            }
        } else if let Some(ie) = e.downcast_ref::<jj_lib::index::IndexError>() {
            if let jj_lib::index::IndexError::Other(s) = ie
                && let Some(found) = find_typed_error::<T>(s.as_ref())
            {
                return Some(found);
            }
        } else if let Some(ise) = e.downcast_ref::<jj_lib::index_store::IndexStoreError>() {
            let inner = match ise {
                jj_lib::index_store::IndexStoreError::Read(s)
                | jj_lib::index_store::IndexStoreError::Write(s) => s.as_ref(),
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(dise) = e.downcast_ref::<jj_lib::default_index::DefaultIndexStoreError>()
        {
            let inner: Option<&(dyn std::error::Error + 'static)> = match dise {
                jj_lib::default_index::DefaultIndexStoreError::OpStore(oe) => Some(oe),
                jj_lib::default_index::DefaultIndexStoreError::IndexCommits { source, .. } => {
                    Some(source)
                }
                jj_lib::default_index::DefaultIndexStoreError::LoadIndex(le) => Some(le),
                _ => None,
            };
            if let Some(found) = inner.and_then(find_typed_error::<T>) {
                return Some(found);
            }
        } else if let Some(ude) =
            e.downcast_ref::<jj_lib::diff_presentation::unified::UnifiedDiffError>()
        {
            let inner: &(dyn std::error::Error + 'static) = match ude {
                jj_lib::diff_presentation::unified::UnifiedDiffError::Backend(be) => be,
                jj_lib::diff_presentation::unified::UnifiedDiffError::AccessDenied {
                    source,
                    ..
                } => source.as_ref(),
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(wpe) = e.downcast_ref::<jj_lib::evolution::WalkPredecessorsError>() {
            let inner: Option<&(dyn std::error::Error + 'static)> = match wpe {
                jj_lib::evolution::WalkPredecessorsError::Backend(be) => Some(be),
                jj_lib::evolution::WalkPredecessorsError::OpStore(oe) => Some(oe),
                jj_lib::evolution::WalkPredecessorsError::CycleDetected(_) => None,
            };
            if let Some(found) = inner.and_then(find_typed_error::<T>) {
                return Some(found);
            }
        } else if let Some(ose) = e.downcast_ref::<jj_lib::op_walk::OpsetEvaluationError>() {
            let inner: &(dyn std::error::Error + 'static) = match ose {
                jj_lib::op_walk::OpsetEvaluationError::OpsetResolution(re) => re,
                jj_lib::op_walk::OpsetEvaluationError::OpHeadsStore(ohe) => ohe,
                jj_lib::op_walk::OpsetEvaluationError::OpStore(oe) => oe,
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(ree) = e.downcast_ref::<jj_lib::revset::RevsetEvaluationError>() {
            let inner: &(dyn std::error::Error + 'static) = match ree {
                jj_lib::revset::RevsetEvaluationError::Backend(be) => be,
                jj_lib::revset::RevsetEvaluationError::Other(s) => s.as_ref(),
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(rre) = e.downcast_ref::<jj_lib::revset::RevsetResolutionError>() {
            let inner: Option<&(dyn std::error::Error + 'static)> = match rre {
                jj_lib::revset::RevsetResolutionError::Backend(be) => Some(be),
                jj_lib::revset::RevsetResolutionError::Other(s) => Some(s.as_ref()),
                _ => None,
            };
            if let Some(found) = inner.and_then(find_typed_error::<T>) {
                return Some(found);
            }
        } else if let Some(ohe) = e.downcast_ref::<jj_lib::op_heads_store::OpHeadsStoreError>() {
            let inner = match ohe {
                jj_lib::op_heads_store::OpHeadsStoreError::Read(s)
                | jj_lib::op_heads_store::OpHeadsStoreError::Write { source: s, .. }
                | jj_lib::op_heads_store::OpHeadsStoreError::Lock(s) => s.as_ref(),
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(tce) = e.downcast_ref::<jj_lib::transaction::TransactionCommitError>() {
            let inner: &(dyn std::error::Error + 'static) = match tce {
                jj_lib::transaction::TransactionCommitError::Index(e) => e,
                jj_lib::transaction::TransactionCommitError::IndexStore(e) => e,
                jj_lib::transaction::TransactionCommitError::OpHeadsStore(e) => e,
                jj_lib::transaction::TransactionCommitError::OpStore(e) => e,
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(rle) = e.downcast_ref::<jj_lib::repo::RepoLoaderError>() {
            let inner: &(dyn std::error::Error + 'static) = match rle {
                jj_lib::repo::RepoLoaderError::Backend(e) => e,
                jj_lib::repo::RepoLoaderError::Index(e) => e,
                jj_lib::repo::RepoLoaderError::IndexStore(e) => e,
                jj_lib::repo::RepoLoaderError::OpHeadsStoreError(e) => e,
                jj_lib::repo::RepoLoaderError::OpStore(e) => e,
                jj_lib::repo::RepoLoaderError::TransactionCommit(e) => e,
            };
            if let Some(found) = find_typed_error::<T>(inner) {
                return Some(found);
            }
        } else if let Some(io_err) = e.downcast_ref::<std::io::Error>()
            && let Some(inner) = io_err.get_ref()
            && let Some(found) = find_typed_error::<T>(inner)
        {
            return Some(found);
        }
        current = e.source();
    }
    None
}

/// Returns true when `err` (or any error in its source chain) is an operation-head
/// compare-and-swap conflict that the caller should retry against the new head.
pub(crate) fn is_cas_conflict(err: &(dyn std::error::Error + 'static)) -> bool {
    matches!(
        find_typed_error::<StoreError>(err),
        Some(StoreError::CasConflict(_))
    )
}

/// Returns true when `err` is or wraps an `IndexStoreError` whose underlying I/O cause is
/// `ErrorKind::NotFound` (for example, when a replica-local temp `index_dir` was reaped).
pub(crate) fn is_index_store_not_found(err: &(dyn std::error::Error + 'static)) -> bool {
    let Some(index_err) = find_typed_error::<jj_lib::index_store::IndexStoreError>(err) else {
        return false;
    };
    find_typed_error::<std::io::Error>(index_err)
        .is_some_and(|io_err| io_err.kind() == std::io::ErrorKind::NotFound)
}

/// Bounded jittered backoff between CAS retries that respects the active RPC deadline.
pub(crate) async fn cas_backoff(attempt: usize) -> Result<(), tonic::Status> {
    let base_ms = 5u64 << attempt.min(6);
    let jitter = rand::random::<u64>() % 10;
    let sleep_dur = Duration::from_millis(base_ms + jitter);
    if let Some(rem) = crate::resilience::remaining_rpc_deadline()
        && (rem.is_zero() || rem <= sleep_dur)
    {
        return Err(tonic::Status::deadline_exceeded(
            "workspace action deadline exceeded during CAS retry backoff",
        ));
    }
    tokio::time::sleep(sleep_dur).await;
    if crate::resilience::remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
        return Err(tonic::Status::deadline_exceeded(
            "workspace action deadline exceeded during CAS retry backoff",
        ));
    }
    Ok(())
}

fn map_jj_backend_error(
    context: &str,
    err: &jj_lib::backend::BackendError,
) -> Option<tonic::Status> {
    match err {
        jj_lib::backend::BackendError::Unsupported(msg) => Some(tonic::Status::invalid_argument(
            crate::resilience::sanitize_grpc_error_message(&format!("{context}: {msg}")),
        )),
        jj_lib::backend::BackendError::ObjectNotFound { .. } => Some(tonic::Status::not_found(
            crate::resilience::sanitize_grpc_error_message(&format!("{context}: {err}")),
        )),
        _ => None,
    }
}

pub(crate) fn try_backend_status(
    context: &str,
    err_ref: &(dyn std::error::Error + 'static),
) -> Option<tonic::Status> {
    if let Some(store_err) = find_typed_error::<StoreError>(err_ref) {
        return Some(tonic::Status::from(store_err.clone()));
    }
    if let Some(root_err) = find_typed_error::<jj_lib::repo::RewriteRootCommit>(err_ref) {
        return Some(tonic::Status::invalid_argument(
            crate::resilience::sanitize_grpc_error_message(&format!("{context}: {root_err}")),
        ));
    }
    if let Some(backend_err) = find_typed_error::<jj_lib::backend::BackendError>(err_ref)
        && let Some(status) = map_jj_backend_error(context, backend_err)
    {
        return Some(status);
    }
    if let Some(op_err) = find_typed_error::<jj_lib::op_store::OpStoreError>(err_ref)
        && matches!(
            op_err,
            jj_lib::op_store::OpStoreError::ObjectNotFound { .. }
        )
    {
        return Some(tonic::Status::not_found(
            crate::resilience::sanitize_grpc_error_message(&format!("{context}: {op_err}")),
        ));
    }
    if let Some(cap_err) = find_typed_error::<OpWalkCapExceeded>(err_ref) {
        return Some(tonic::Status::resource_exhausted(
            crate::resilience::sanitize_grpc_error_message(&format!("{context}: {cap_err}")),
        ));
    }
    None
}

/// Returns true when `err_ref` wraps an internal storage, index, or host I/O failure whose raw
/// error text must be redacted behind `backend_status` instead of surfaced as `INVALID_ARGUMENT`.
pub(crate) fn is_storage_or_index_error(err_ref: &(dyn std::error::Error + 'static)) -> bool {
    find_typed_error::<jj_lib::backend::BackendError>(err_ref).is_some()
        || find_typed_error::<jj_lib::op_store::OpStoreError>(err_ref).is_some()
        || find_typed_error::<jj_lib::op_heads_store::OpHeadsStoreError>(err_ref).is_some()
        || find_typed_error::<jj_lib::index::IndexError>(err_ref).is_some()
        || find_typed_error::<jj_lib::index_store::IndexStoreError>(err_ref).is_some()
        || find_typed_error::<jj_lib::default_index::DefaultIndexStoreError>(err_ref).is_some()
        || find_typed_error::<jj_lib::repo::RepoLoaderError>(err_ref).is_some()
        || find_typed_error::<std::io::Error>(err_ref).is_some()
}

pub(crate) fn backend_status<E: std::error::Error + 'static>(
    context: &str,
    err: E,
) -> tonic::Status {
    if let Some(status) = try_backend_status(context, &err) {
        return status;
    }
    tracing::error!(context = context, error = %err, "Workspace action backend error");
    tonic::Status::internal("internal server error")
}

fn sanitize_git_ident(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|&c| !matches!(c, '<' | '>' | '\r' | '\n'))
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.to_string()
    }
}

/// Author name and email that `jj_lib` stamps on commits and operations for `identity`.
pub(crate) fn author_for_identity(identity: Option<&CallerIdentity>) -> (String, String) {
    let Some(caller) = identity else {
        return ("jj-server".to_string(), "jj-server@localhost".to_string());
    };
    match caller.kind {
        CallerKind::OidcActor => {
            let raw_name = caller
                .actor_name
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or(&caller.subject);
            let name = sanitize_git_ident(raw_name, "jj-server");
            let raw_space = caller
                .atespace
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or("default");
            let space = sanitize_git_ident(raw_space, "default");
            let email = format!("{name}@{space}.actors.jj-server.local");
            (name, email)
        }
        CallerKind::K8sServiceAccount => {
            // `system:serviceaccount:<namespace>:<name>`
            let mut parts = caller.subject.rsplitn(2, ':');
            let raw_name = parts.next().unwrap_or_default();
            let raw_namespace = parts
                .next()
                .and_then(|rest| rest.rsplit(':').next())
                .unwrap_or("default");
            let name = sanitize_git_ident(raw_name, "jj-server");
            let namespace = sanitize_git_ident(raw_namespace, "default");
            let email = format!("{name}@{namespace}.svc.jj-server.local");
            (name, email)
        }
        CallerKind::OidcUser => {
            let name = sanitize_git_ident(&caller.subject, "jj-server");
            let email = if name.contains('@') {
                name.clone()
            } else {
                format!("{name}@users.jj-server.local")
            };
            (name, email)
        }
        CallerKind::StaticToken | CallerKind::CommitScoped => {
            ("jj-server".to_string(), "jj-server@localhost".to_string())
        }
    }
}

static BASE_JJ_CONFIG: LazyLock<StackedConfig> = LazyLock::new(StackedConfig::with_defaults);

static USER_SETTINGS_CACHE: LazyLock<Mutex<LruCache<(String, String), UserSettings>>> =
    LazyLock::new(|| Mutex::new(LruCache::new(NonZeroUsize::new(256).expect("non-zero"))));

fn build_user_settings(
    author_name: &str,
    author_email: &str,
) -> Result<UserSettings, tonic::Status> {
    let key = (author_name.to_string(), author_email.to_string());
    if let Some(cached) = USER_SETTINGS_CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .cloned()
    {
        return Ok(cached);
    }
    let mut config = BASE_JJ_CONFIG.clone();
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    for (k, value) in [
        ("user.name", author_name),
        ("user.email", author_email),
        ("operation.hostname", "jj-server"),
        ("operation.username", author_name),
    ] {
        layer
            .set_value(k, value)
            .map_err(|e| backend_status("build jj settings", e))?;
    }
    config.add_layer(layer);
    let settings = UserSettings::from_config_and_home_dir(config, None)
        .map_err(|e| backend_status("build jj settings", e))?;
    USER_SETTINGS_CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .put(key, settings.clone());
    Ok(settings)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct RepoCacheKey {
    project_id: String,
    repo_id: String,
    identity: Option<CallerIdentity>,
}

struct CachedRepoEntry {
    op_id: Vec<u8>,
    repo: Arc<ReadonlyRepo>,
}

struct RepoCacheState {
    lru: Option<LruCache<RepoCacheKey, CachedRepoEntry>>,
    epoch: u64,
    #[cfg(test)]
    hits: u64,
}

/// Opt-in bounded in-process cache of `(op_id, Arc<ReadonlyRepo>)` keyed by
/// `(project_id, repo_id, identity)`. Defaults to disabled (`0` entries) so server caches stay
/// per-request by default. When enabled, every load authorizes and checks
/// `get_op_heads_for_project` first and only hits on a single head matching the cached `op_id`.
pub(crate) struct RepoCache {
    enabled: bool,
    inner: Mutex<RepoCacheState>,
}

impl Default for RepoCache {
    fn default() -> Self {
        Self::new(0)
    }
}

impl RepoCache {
    pub(crate) fn new(capacity: usize) -> Self {
        let lru = NonZeroUsize::new(capacity).map(LruCache::new);
        Self {
            enabled: lru.is_some(),
            inner: Mutex::new(RepoCacheState {
                lru,
                epoch: 0,
                #[cfg(test)]
                hits: 0,
            }),
        }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        if !self.enabled {
            return 0;
        }
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lru
            .as_ref()
            .map_or(0, LruCache::len)
    }

    #[cfg(test)]
    pub(super) fn hits(&self) -> u64 {
        if !self.enabled {
            return 0;
        }
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).hits
    }

    pub(super) fn epoch(&self) -> u64 {
        if !self.enabled {
            return 0;
        }
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).epoch
    }

    fn get(&self, key: &RepoCacheKey, op_id: &[u8]) -> Option<Arc<ReadonlyRepo>> {
        if !self.enabled {
            return None;
        }
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let matches = state
            .lru
            .as_ref()
            .and_then(|lru| lru.peek(key))
            .is_some_and(|entry| entry.op_id.as_slice() == op_id);
        if !matches {
            return None;
        }
        let repo = state
            .lru
            .as_mut()
            .and_then(|lru| lru.get(key))
            .map(|entry| Arc::clone(&entry.repo));
        #[cfg(test)]
        if repo.is_some() {
            state.hits += 1;
        }
        repo
    }

    fn insert_if_epoch(
        &self,
        key: RepoCacheKey,
        op_id: Vec<u8>,
        repo: Arc<ReadonlyRepo>,
        expected_epoch: u64,
    ) {
        if !self.enabled {
            return;
        }
        let evicted = {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if state.epoch == expected_epoch
                && let Some(lru) = state.lru.as_mut()
            {
                lru.push(key, CachedRepoEntry { op_id, repo })
            } else {
                None
            }
        };
        drop(evicted);
    }

    /// Evicts every cached `ReadonlyRepo` for `repo_id`, advancing the cache epoch so an
    /// in-flight read that began before deletion cannot re-insert a stale repo, and returns
    /// the distinct `project_id`s that were cached for `repo_id`.
    pub(crate) fn invalidate_repo(&self, repo_id: &str) -> Vec<String> {
        if !self.enabled {
            return Vec::new();
        }
        let (projects, evicted) = {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            state.epoch = state.epoch.wrapping_add(1);
            let Some(lru) = state.lru.as_mut() else {
                return Vec::new();
            };
            let keys: Vec<RepoCacheKey> = lru
                .iter()
                .filter(|(k, _)| k.repo_id == repo_id)
                .map(|(k, _)| k.clone())
                .collect();
            let mut projects = Vec::new();
            let mut evicted = Vec::with_capacity(keys.len());
            for key in keys {
                if !projects.iter().any(|p| p == &key.project_id) {
                    projects.push(key.project_id.clone());
                }
                if let Some(entry) = lru.pop(&key) {
                    evicted.push(entry);
                }
            }
            (projects, evicted)
        };
        drop(evicted);
        projects
    }

    /// Evicts cached `ReadonlyRepo` entries for `repo_id` belonging to any of `projects`,
    /// advancing the cache epoch so an in-flight load cannot re-insert a stale handle.
    pub(crate) fn invalidate_repo_projects(&self, repo_id: &str, projects: &[&str]) {
        if !self.enabled {
            return;
        }
        let evicted = {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            state.epoch = state.epoch.wrapping_add(1);
            let Some(lru) = state.lru.as_mut() else {
                return;
            };
            let keys: Vec<RepoCacheKey> = lru
                .iter()
                .filter(|(k, _)| {
                    k.repo_id == repo_id && projects.iter().any(|p| *p == k.project_id)
                })
                .map(|(k, _)| k.clone())
                .collect();
            let mut evicted = Vec::with_capacity(keys.len());
            for key in keys {
                if let Some(entry) = lru.pop(&key) {
                    evicted.push(entry);
                }
            }
            evicted
        };
        drop(evicted);
    }
}

/// `OpHeadsStore` for cached single-head repositories: `update_op_heads` performs an exact
/// compare-and-swap against `old_ids` passed by `Transaction::commit`, so consecutive
/// transactions on a cached `ReadonlyRepo` each CAS from their own base operation head.
struct CasOpHeadsStore {
    store: Arc<CompositeStore>,
    repo_id: String,
    project_id: String,
}

impl std::fmt::Debug for CasOpHeadsStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasOpHeadsStore")
            .field("repo_id", &self.repo_id)
            .field("project_id", &self.project_id)
            .finish()
    }
}

#[async_trait]
impl OpHeadsStore for CasOpHeadsStore {
    fn name(&self) -> &str {
        "cas_op_heads_store"
    }

    async fn update_op_heads(
        &self,
        old_ids: &[OperationId],
        new_id: &OperationId,
    ) -> Result<(), OpHeadsStoreError> {
        let old_vec: Vec<Vec<u8>> = old_ids.iter().map(|id| id.as_bytes().to_vec()).collect();
        self.store
            .compare_and_swap_op_heads_for_project(
                &self.repo_id,
                &self.project_id,
                &old_vec,
                new_id.as_bytes(),
            )
            .await
            .map_err(|e| OpHeadsStoreError::Write {
                new_op_id: new_id.clone(),
                source: e.into(),
            })
    }

    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        let heads = self
            .store
            .get_op_heads_for_project(&self.repo_id, &self.project_id)
            .await
            .map_err(|e| OpHeadsStoreError::Read(e.into()))?;
        let mut out = Vec::with_capacity(heads.len());
        for raw in heads {
            if raw.len() != jj_server_common::OPERATION_ID_LENGTH {
                return Err(OpHeadsStoreError::Read(
                    StoreError::Corruption(format!(
                        "stored op_head in repo '{}' must be {} bytes (got {} bytes)",
                        self.repo_id,
                        jj_server_common::OPERATION_ID_LENGTH,
                        raw.len()
                    ))
                    .into(),
                ));
            }
            out.push(OperationId::from_bytes(&raw));
        }
        Ok(out)
    }

    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        Ok(Box::new(ServerOpHeadsStoreNoLock))
    }
}

/// Replica-local `DefaultIndexStore` directory for one repository.
pub(crate) fn repo_index_dir(index_root: &Path, project_id: &str, repo_id: &str) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(project_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(repo_id.as_bytes());
    index_root.join(hex::encode(&hasher.finalize()[..16]))
}

pub(crate) fn ensure_private_dir(path: &Path, context: &str) -> Result<(), tonic::Status> {
    let reject_non_dir = |meta: &std::fs::Metadata| -> Result<(), tonic::Status> {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(backend_status(
                context,
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!(
                        "index path '{}' must be a real directory, not a symlink",
                        path.display()
                    ),
                ),
            ));
        }
        Ok(())
    };
    match std::fs::symlink_metadata(path) {
        Ok(meta) => reject_non_dir(&meta)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt as _;
                let mut builder = std::fs::DirBuilder::new();
                builder.recursive(true).mode(0o700);
                builder
                    .create(path)
                    .map_err(|e| backend_status(context, e))?;
            }
            #[cfg(not(unix))]
            {
                std::fs::create_dir_all(path).map_err(|e| backend_status(context, e))?;
            }
            let meta = std::fs::symlink_metadata(path).map_err(|e| backend_status(context, e))?;
            reject_non_dir(&meta)?;
        }
        Err(e) => return Err(backend_status(context, e)),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| backend_status(context, e))?;
    }
    Ok(())
}

fn validate_op_head_lengths(repo_id: &str, heads: &[Vec<u8>]) -> Result<(), tonic::Status> {
    for head in heads {
        if head.len() != jj_server_common::OPERATION_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "repository {repo_id:?} has invalid operation head length {} (expected {})",
                head.len(),
                jj_server_common::OPERATION_ID_LENGTH
            ))
            .into());
        }
    }
    Ok(())
}

/// Everything needed to construct `jj_lib` adapters for one repository and caller.
#[derive(Clone)]
pub(crate) struct RepoContext {
    pub store: Arc<CompositeStore>,
    pub project_id: String,
    pub repo_id: String,
    pub identity: Option<CallerIdentity>,
    pub index_root: PathBuf,
    pub repo_cache: Arc<RepoCache>,
    pub kill_switch: ReconcileKillSwitch,
    pub metrics: ServerMetrics,
}

impl RepoContext {
    pub(super) fn cache_key(&self) -> RepoCacheKey {
        RepoCacheKey {
            project_id: self.project_id.clone(),
            repo_id: self.repo_id.clone(),
            identity: self.identity.clone(),
        }
    }

    /// Snapshots the current [`RepoCache`] invalidation epoch before loading/publishing so
    /// [`Self::cache_repo`] will not re-insert a stale repo across a concurrent deletion.
    pub fn cache_epoch(&self) -> u64 {
        self.repo_cache.epoch()
    }

    /// Caches a freshly published single-head `ReadonlyRepo` so the next request on this
    /// replica avoids reloading the operation, view, index, and store caches, guarded by
    /// `expected_epoch`.
    pub fn cache_repo(&self, repo: &Arc<ReadonlyRepo>, expected_epoch: u64) {
        if !self.repo_cache.is_enabled() {
            return;
        }
        let key = self.cache_key();
        self.repo_cache.insert_if_epoch(
            key,
            repo.op_id().as_bytes().to_vec(),
            Arc::clone(repo),
            expected_epoch,
        );
    }

    /// Evicts cached `ReadonlyRepo` entries for this `(project_id, repo_id)` when `err` is an
    /// `IndexStoreError` caused by `ErrorKind::NotFound` (for example, a reaped temp
    /// `index_dir`), so the next attempt recreates `index_dir` and rebuilds the index cleanly.
    pub(crate) fn evict_if_index_not_found(&self, err: &(dyn std::error::Error + 'static)) {
        if is_index_store_not_found(err) {
            self.repo_cache
                .invalidate_repo_projects(&self.repo_id, &[self.project_id.as_str()]);
        }
    }

    fn jj_store(
        &self,
        settings: &UserSettings,
        detached_cached_read_deadline: bool,
    ) -> Result<Arc<JjStore>, tonic::Status> {
        let signer =
            signer_from_settings(settings).map_err(|e| backend_status("init jj signer", e))?;
        let merge_options = settings
            .merge_options()
            .map_err(|e| backend_status("init jj merge options", e))?;
        let backend = ServerBackend::with_project(
            self.store.clone(),
            self.repo_id.clone(),
            self.project_id.clone(),
        )
        .with_actor_identity(self.identity.clone())
        .with_detached_cached_read_deadline(detached_cached_read_deadline);
        Ok(JjStore::new(Box::new(backend), signer, merge_options))
    }

    /// Builds a commit store without an operation log (for `Checkout`).
    pub fn standalone_store(&self) -> Result<Arc<JjStore>, tonic::Status> {
        let (name, email) = author_for_identity(self.identity.as_ref());
        let settings = build_user_settings(&name, &email)?;
        self.jj_store(&settings, false)
    }

    fn loader(
        &self,
        expected_heads: Option<Vec<Vec<u8>>>,
        bounded_op_cache: bool,
    ) -> Result<RepoLoader, tonic::Status> {
        let (name, email) = author_for_identity(self.identity.as_ref());
        let settings = build_user_settings(&name, &email)?;
        let jj_store = self.jj_store(&settings, bounded_op_cache)?;
        let op_store: Arc<dyn OpStore> = if bounded_op_cache {
            Arc::new(ServerOpStore::with_project_id_budget_and_cache_capacities(
                self.store.clone(),
                self.repo_id.clone(),
                self.project_id.clone(),
                OpWalkBudget::new(MAX_WORKSPACE_OP_READS),
                CACHED_REPO_OP_CACHE_CAPACITY,
                CACHED_REPO_VIEW_CACHE_CAPACITY,
            ))
        } else {
            Arc::new(ServerOpStore::with_project_id_and_budget(
                self.store.clone(),
                self.repo_id.clone(),
                self.project_id.clone(),
                OpWalkBudget::new(MAX_WORKSPACE_OP_READS),
            ))
        };
        let op_heads_store: Arc<dyn OpHeadsStore> = match expected_heads {
            Some(heads) => Arc::new(ServerOpHeadsStore::with_expected_heads_for_project(
                self.store.clone(),
                self.repo_id.clone(),
                self.project_id.clone(),
                heads,
            )),
            None => Arc::new(CasOpHeadsStore {
                store: self.store.clone(),
                repo_id: self.repo_id.clone(),
                project_id: self.project_id.clone(),
            }),
        };
        ensure_private_dir(&self.index_root, "create workspace index root directory")?;
        let index_dir = repo_index_dir(&self.index_root, &self.project_id, &self.repo_id);
        let index_store = if index_dir.join("op_links").is_dir()
            && index_dir.join("segments").is_dir()
            && index_dir.join("changed_paths").is_dir()
        {
            DefaultIndexStore::load(&index_dir)
        } else {
            ensure_private_dir(&index_dir, "create workspace index directory")?;
            DefaultIndexStore::init(&index_dir)
                .map_err(|e| backend_status("init workspace index", e))?
        };
        Ok(RepoLoader::new(
            settings,
            jj_store,
            Arc::new(ServerWorkspaceStore),
            op_store,
            op_heads_store,
            Arc::new(index_store),
            Arc::new(ServerSubmoduleStore),
        ))
    }

    /// Loads the repository at its single operation head without mutating or reconciling
    /// divergent heads. Used by read-only RPCs (`Query` and `Checkout`) so unprivileged readers
    /// can never publish merge operations.
    pub async fn load_single_head_readonly(&self) -> Result<Arc<ReadonlyRepo>, tonic::Status> {
        let cache_enabled = self.repo_cache.is_enabled();
        let cache_epoch = if cache_enabled {
            self.repo_cache.epoch()
        } else {
            0
        };
        let heads = self
            .store
            .get_op_heads_for_project(&self.repo_id, &self.project_id)
            .await?;
        match heads.len() {
            0 => Err(tonic::Status::internal(format!(
                "repository {:?} has no operation heads",
                self.repo_id
            ))),
            1 => {
                validate_op_head_lengths(&self.repo_id, &heads)?;
                let cache_key = if cache_enabled {
                    let key = self.cache_key();
                    if let Some(cached) = self.repo_cache.get(&key, &heads[0]) {
                        return Ok(cached);
                    }
                    Some(key)
                } else {
                    None
                };
                let loader = self.loader(None, cache_enabled)?;
                let op = loader
                    .load_operation(&OperationId::from_bytes(&heads[0]))
                    .await
                    .map_err(|e| backend_status("load operation head", e))?;
                let repo = loader.load_at(&op).await.map_err(|e| {
                    self.evict_if_index_not_found(&e);
                    backend_status("load repository", e)
                })?;
                if let Some(key) = cache_key {
                    self.repo_cache.insert_if_epoch(
                        key,
                        heads[0].clone(),
                        Arc::clone(&repo),
                        cache_epoch,
                    );
                }
                Ok(repo)
            }
            n => Err(tonic::Status::failed_precondition(format!(
                "repository {:?} has {n} divergent operation heads; reconcile heads before \
                 resolving revsets in read-only Query/Checkout",
                self.repo_id
            ))),
        }
    }

    /// Loads the repository at its single operation head, first merging divergent heads with
    /// `jj_lib` under compare-and-swap. The returned repo's op-heads store performs exact CAS
    /// against its transaction base head, so committing fails with a CAS conflict if another
    /// writer moved the head.
    pub async fn load_at_single_head(&self) -> Result<Arc<ReadonlyRepo>, tonic::Status> {
        let cache_enabled = self.repo_cache.is_enabled();
        for attempt in 0..MAX_PUBLISH_ATTEMPTS {
            if self.kill_switch.mode_for(&self.repo_id) == ReconcileRepoMode::Quarantine {
                self.metrics.record_reconcile_kill_switch_quarantine();
                return Err(quarantine_status(&self.repo_id));
            }
            let cache_epoch = if cache_enabled {
                self.repo_cache.epoch()
            } else {
                0
            };
            let heads = self
                .store
                .get_op_heads_for_project(&self.repo_id, &self.project_id)
                .await?;
            if heads.is_empty() {
                return Err(tonic::Status::internal(format!(
                    "repository {:?} has no operation heads",
                    self.repo_id
                )));
            }
            validate_op_head_lengths(&self.repo_id, &heads)?;
            if heads.len() == 1 {
                let cache_key = if cache_enabled {
                    let key = self.cache_key();
                    if let Some(cached) = self.repo_cache.get(&key, &heads[0]) {
                        return Ok(cached);
                    }
                    Some(key)
                } else {
                    None
                };
                let loader = self.loader(None, cache_enabled)?;
                let op = loader
                    .load_operation(&OperationId::from_bytes(&heads[0]))
                    .await
                    .map_err(|e| backend_status("load operation head", e))?;
                let repo = loader.load_at(&op).await.map_err(|e| {
                    self.evict_if_index_not_found(&e);
                    backend_status("load repository", e)
                })?;
                if let Some(key) = cache_key {
                    self.repo_cache.insert_if_epoch(
                        key,
                        heads[0].clone(),
                        Arc::clone(&repo),
                        cache_epoch,
                    );
                }
                return Ok(repo);
            }
            match self.kill_switch.mode_for(&self.repo_id) {
                ReconcileRepoMode::Normal => {}
                ReconcileRepoMode::Quarantine => {
                    self.metrics.record_reconcile_kill_switch_quarantine();
                    return Err(quarantine_status(&self.repo_id));
                }
                ReconcileRepoMode::Bypass => {
                    return Err(tonic::Status::failed_precondition(format!(
                        "repository {:?} has server-side op-head reconciliation bypassed; \
                         resolve divergent heads with the CLI before using Workspaces",
                        self.repo_id
                    )));
                }
            }
            let loader = self.loader(Some(heads), false)?;
            match loader.load_at_head(None).await {
                Ok(merged_repo) => {
                    let merged_op_id = merged_repo.operation().id().clone();
                    let merged_op_data = merged_repo.operation().store_operation().clone();
                    drop(merged_repo);
                    drop(loader);
                    let pinned_loader = self.loader(None, cache_enabled)?;
                    let merged_op = Operation::new(
                        pinned_loader.op_store().clone(),
                        merged_op_id,
                        merged_op_data,
                    );
                    let repo = pinned_loader.load_at(&merged_op).await.map_err(|e| {
                        self.evict_if_index_not_found(&e);
                        backend_status("load repository", e)
                    })?;
                    if cache_enabled {
                        self.repo_cache.insert_if_epoch(
                            self.cache_key(),
                            merged_op.id().as_bytes().to_vec(),
                            Arc::clone(&repo),
                            cache_epoch,
                        );
                    }
                    return Ok(repo);
                }
                Err(err) if is_cas_conflict(&err) => {
                    if attempt + 1 < MAX_PUBLISH_ATTEMPTS {
                        cas_backoff(attempt).await?;
                    }
                }
                Err(err) => {
                    self.evict_if_index_not_found(&err);
                    return Err(backend_status("merge divergent operation heads", err));
                }
            }
        }
        Err(tonic::Status::aborted(format!(
            "operation heads of repository {:?} kept changing; retry the request",
            self.repo_id
        )))
    }
}
