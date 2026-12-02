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

//! Server-side operation-head reconciliation engine executing `jj_lib`'s 3-way view and
//! tree merge algebra against [`CompositeStore`].
//!
//! # Authority and Crash-Safety Ordering
//! `reconcile_repo_op_heads_proto` resolves `project_id` once per attempt alongside `heads`,
//! pins all adapters (`ServerBackend`, `ServerOpStore`, `ServerOpHeadsStore`, `ServerIndex`,
//! `ServerIndexStore`) to it, and writes the merged `View` and `Operation` via project-pinned
//! `*_for_project` calls before atomically swapping the validated head snapshot via
//! [`ServerOpHeadsStore::with_expected_heads_for_project`] CAS.
//!
//! # Concurrency and Merge Invariants
//! In-process callers per `repo_id` serialize behind an owned async mutex guard moved into the
//! worker so RPC cancellation never unlocks `repo_id` early; cross-process writers retry
//! [`StoreError::CasConflict`] through rewrite-safety checks. Divergent rewrites, abandons,
//! missing `commit_predecessors`, walks exceeding caps, or [`ReconcileRepoMode::Bypass`] on
//! divergent heads fail closed (`client_resolution_required = true`).
//! [`ReconcileRepoMode::Quarantine`] fails closed before reads or locks with non-retryable
//! `FAILED_PRECONDITION`.
//!
//! # Cross-Process and RPC Boundaries
//! Runs `!Send` `RepoLoader::load_at_head()` via `pollster::block_on` on a dedicated OS thread
//! bounded by [`DEFAULT_MAX_CONCURRENT_RECONCILES`] and entered into Tokio so `spawn_blocking`
//! stores (e.g. SQLite) never deadlock. Propagates [`crate::resilience::current_rpc_deadline`],
//! preserves typed [`StoreError`] statuses, and bounds transient backoff to the caller deadline.

#![allow(elided_lifetimes_in_paths)]

mod errors;
mod kill_switch;
#[cfg(test)]
mod tests;

pub use kill_switch::{ReconcileKillSwitch, ReconcileRepoMode};

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use jj_lib::backend::CommitId;
use jj_lib::files::MergeOptions;
use jj_lib::index::Index as _;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_heads_store::OpHeadsStore;
use jj_lib::op_store::{OpStore, OperationId};
use jj_lib::operation::Operation as JjOperation;
use jj_lib::repo::RepoLoader;
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::store::Store as JjStore;

use self::errors::{
    ReconcileError, is_op_walk_cap_exceeded_in_op_store, is_walk_budget_exceeded_in_index,
    is_walk_budget_exceeded_in_repo_loader,
};
use crate::jj_lib_adapters::{
    IndexWalkBudget, IndexWalkLimits, MAX_ANCESTRY_WALK_COMMITS, MAX_OP_WALK_VISITED, OpWalkBudget,
    ServerBackend, ServerIndex, ServerIndexStore, ServerOpHeadsStore, ServerOpStore,
    ServerSubmoduleStore, ServerWorkspaceStore,
};
use crate::store::{CompositeStore, StoreError};

const MAX_COMMIT_WALK_VISITED: usize = MAX_ANCESTRY_WALK_COMMITS;
const MAX_DIVERGENT_OP_HEADS: usize = 32;
/// Maximum number of concurrent dedicated reconciliation OS threads active across all
/// repositories; excess callers wait asynchronously without consuming Tokio blocking threads.
pub const DEFAULT_MAX_CONCURRENT_RECONCILES: usize = 32;

static GLOBAL_RECONCILE_SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> = LazyLock::new(|| {
    Arc::new(tokio::sync::Semaphore::new(
        DEFAULT_MAX_CONCURRENT_RECONCILES,
    ))
});

static RECONCILER_ENV: LazyLock<(UserSettings, MergeOptions)> = LazyLock::new(|| {
    let mut config = jj_lib::config::StackedConfig::with_defaults();
    config.add_layer(
        jj_lib::config::ConfigLayer::parse(
            jj_lib::config::ConfigSource::Default,
            "operation.hostname = \"jj-server\"\noperation.username = \"jj-server\"\n",
        )
        .expect("reconciler config layer should parse"),
    );
    let user_settings = UserSettings::from_config_and_home_dir(config, None)
        .expect("default user settings should load");
    let merge_options = user_settings
        .merge_options()
        .expect("default merge options should initialize");
    (user_settings, merge_options)
});

static REPO_RECONCILE_LOCKS: LazyLock<
    Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn repo_reconcile_mutex(repo_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut locks = REPO_RECONCILE_LOCKS
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    locks.retain(|_, weak| weak.strong_count() > 0);
    if let Some(existing) = locks.get(repo_id).and_then(std::sync::Weak::upgrade) {
        return existing;
    }
    let fresh = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(repo_id.to_string(), Arc::downgrade(&fresh));
    fresh
}

fn single_head_response(
    repo_id: &str,
    heads: Vec<Vec<u8>>,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    let op_head = heads
        .into_iter()
        .next()
        .unwrap_or_else(|| jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec());
    if op_head.len() != jj_server_common::OPERATION_ID_LENGTH {
        return Err(StoreError::Corruption(format!(
            "stored op_head in repo '{repo_id}' must be {} bytes (got {} bytes)",
            jj_server_common::OPERATION_ID_LENGTH,
            op_head.len()
        ))
        .into());
    }
    Ok(jj_server_common::op_store::ReconcileOpHeadsResponse {
        current_op_head_ids: vec![op_head.clone()],
        op_head,
        client_resolution_required: false,
    })
}

pub(crate) fn quarantine_status(repo_id: &str) -> tonic::Status {
    tonic::Status::failed_precondition(format!(
        "repository '{repo_id}' is quarantined by the op-head reconciliation kill switch"
    ))
}

enum ReconcileOutcome {
    Merged(jj_server_common::op_store::ReconcileOpHeadsResponse),
    ClientFallback(jj_server_common::op_store::ReconcileOpHeadsResponse),
    KillSwitchBypass(jj_server_common::op_store::ReconcileOpHeadsResponse),
}

enum ReconcilePolicyError {
    Quarantined(tonic::Status),
    Other(tonic::Status),
}

impl From<tonic::Status> for ReconcilePolicyError {
    fn from(status: tonic::Status) -> Self {
        Self::Other(status)
    }
}

impl From<StoreError> for ReconcilePolicyError {
    fn from(err: StoreError) -> Self {
        Self::Other(err.into())
    }
}

fn check_quarantine(
    kill_switch: Option<&ReconcileKillSwitch>,
    repo_id: &str,
    attempt: Option<usize>,
) -> Result<ReconcileRepoMode, ReconcilePolicyError> {
    let mode = kill_switch
        .map(|ks| ks.mode_for(repo_id))
        .unwrap_or(ReconcileRepoMode::Normal);
    if mode == ReconcileRepoMode::Quarantine {
        if let Some(attempt) = attempt {
            tracing::debug!(
                repo_id = %repo_id,
                attempt = attempt + 1,
                "Server op-head reconciliation quarantined by per-repo kill switch"
            );
        } else {
            tracing::debug!(
                repo_id = %repo_id,
                "Server op-head reconciliation quarantined by per-repo kill switch"
            );
        }
        return Err(ReconcilePolicyError::Quarantined(quarantine_status(
            repo_id,
        )));
    }
    Ok(mode)
}

fn bypass_response(
    repo_id: &str,
    heads: Vec<Vec<u8>>,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    for head in &heads {
        if head.len() != jj_server_common::OPERATION_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored op_head in repo '{repo_id}' must be {} bytes (got {} bytes)",
                jj_server_common::OPERATION_ID_LENGTH,
                head.len()
            ))
            .into());
        }
    }
    tracing::debug!(
        repo_id = %repo_id,
        head_count = heads.len(),
        "Server op-head reconciliation bypassed by per-repo kill switch; returning active heads for client resolution"
    );
    Ok(jj_server_common::op_store::ReconcileOpHeadsResponse {
        op_head: Vec::new(),
        client_resolution_required: true,
        current_op_head_ids: heads,
    })
}

/// Reconciles operation heads for `repo_id` under an optional per-repository
/// [`ReconcileKillSwitch`] policy and records outcome metrics when `metrics` is provided.
///
/// Mode semantics:
/// - [`ReconcileRepoMode::Quarantine`]: checked upfront before any store read, per-repo lock,
///   or global worker slot, re-checked ahead of the pre-lock and in-loop `heads.len() <= 1`
///   single-head fast paths, after lock and worker-slot acquisition, and before retry backoff
///   or fallback responses, so dynamic toggles fail closed with non-retryable
///   `FAILED_PRECONDITION` even on converged repositories. Together with `UpdateOpHeads` and
///   `PublishOperation` quarantine gating in `JjServerOpStoreService`, this intentionally
///   causes a full `jj` client outage for that repo (including read commands like `jj log` and
///   `jj st`). Increments `reconcile_kill_switch_quarantine_total` without incrementing
///   `reconcile_op_heads_total`.
/// - [`ReconcileRepoMode::Bypass`]: allows already-converged repositories (`heads.len() <= 1`)
///   to take the zero-merge single-head fast path (`reconcile_merged_total`), and on divergent
///   heads (`heads.len() > 1`) skips `jj_lib` merging and DB writes to return
///   `client_resolution_required = true` with validated `current_op_head_ids`, incrementing both
///   `reconcile_client_fallback_total` and `reconcile_kill_switch_bypass_total`. Re-checked
///   inside the retry loop after lock and worker-slot acquisition and after transient failures
///   so dynamic toggles take effect immediately without waiting on backoff sleep. Use `Bypass`
///   when CLI reads and off-server recovery must remain available.
pub async fn reconcile_repo_op_heads_proto_with_policy_and_metrics(
    store: Arc<CompositeStore>,
    repo_id: &str,
    kill_switch: Option<&ReconcileKillSwitch>,
    metrics: Option<&crate::metrics::ServerMetrics>,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    reconcile_repo_op_heads_proto_with_access_policy(store, repo_id, kill_switch, metrics, None)
        .await
}

pub(crate) async fn reconcile_repo_op_heads_proto_with_access_policy(
    store: Arc<CompositeStore>,
    repo_id: &str,
    kill_switch: Option<&ReconcileKillSwitch>,
    metrics: Option<&crate::metrics::ServerMetrics>,
    project_access: Option<(&crate::auth::ProjectAccessPolicy, &str)>,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    match reconcile_repo_op_heads_with_policy_budgets_and_access(
        store,
        repo_id,
        kill_switch,
        IndexWalkLimits::default(),
        MAX_OP_WALK_VISITED,
        GLOBAL_RECONCILE_SLOTS.clone(),
        metrics,
        project_access,
    )
    .await
    {
        Ok(ReconcileOutcome::Merged(response)) => {
            if let Some(m) = metrics {
                m.record_reconcile_op_heads(false);
            }
            Ok(response)
        }
        Ok(ReconcileOutcome::ClientFallback(response)) => {
            if let Some(m) = metrics {
                m.record_reconcile_op_heads(true);
            }
            Ok(response)
        }
        Ok(ReconcileOutcome::KillSwitchBypass(response)) => {
            if let Some(m) = metrics {
                m.record_reconcile_kill_switch_bypass();
            }
            Ok(response)
        }
        Err(ReconcilePolicyError::Quarantined(status)) => {
            if let Some(m) = metrics {
                m.record_reconcile_kill_switch_quarantine();
            }
            Err(status)
        }
        Err(ReconcilePolicyError::Other(status)) => Err(status),
    }
}

pub async fn reconcile_repo_op_heads_proto(
    store: Arc<CompositeStore>,
    repo_id: &str,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    reconcile_repo_op_heads_proto_with_policy(store, repo_id, None).await
}

/// Reconciles operation heads for `repo_id` while enforcing an optional per-repository
/// [`ReconcileKillSwitch`] policy.
pub async fn reconcile_repo_op_heads_proto_with_policy(
    store: Arc<CompositeStore>,
    repo_id: &str,
    kill_switch: Option<&ReconcileKillSwitch>,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    reconcile_repo_op_heads_proto_with_policy_and_metrics(store, repo_id, kill_switch, None).await
}

#[cfg(test)]
pub(crate) async fn reconcile_repo_op_heads_with_limits(
    store: Arc<CompositeStore>,
    repo_id: &str,
    walk_limits: IndexWalkLimits,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    reconcile_repo_op_heads_with_budgets(store, repo_id, walk_limits, MAX_OP_WALK_VISITED).await
}

#[cfg(test)]
pub(crate) async fn reconcile_repo_op_heads_with_budgets(
    store: Arc<CompositeStore>,
    repo_id: &str,
    walk_limits: IndexWalkLimits,
    max_op_walk_visited: usize,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    reconcile_repo_op_heads_with_slots(
        store,
        repo_id,
        walk_limits,
        max_op_walk_visited,
        GLOBAL_RECONCILE_SLOTS.clone(),
    )
    .await
}

#[cfg(test)]
async fn reconcile_repo_op_heads_with_slots(
    store: Arc<CompositeStore>,
    repo_id: &str,
    walk_limits: IndexWalkLimits,
    max_op_walk_visited: usize,
    reconcile_slots: Arc<tokio::sync::Semaphore>,
) -> Result<jj_server_common::op_store::ReconcileOpHeadsResponse, tonic::Status> {
    match reconcile_repo_op_heads_with_policy_and_budgets(
        store,
        repo_id,
        None,
        walk_limits,
        max_op_walk_visited,
        reconcile_slots,
        None,
    )
    .await
    {
        Ok(
            ReconcileOutcome::Merged(response)
            | ReconcileOutcome::ClientFallback(response)
            | ReconcileOutcome::KillSwitchBypass(response),
        ) => Ok(response),
        Err(ReconcilePolicyError::Quarantined(status) | ReconcilePolicyError::Other(status)) => {
            Err(status)
        }
    }
}

#[cfg(test)]
async fn reconcile_repo_op_heads_with_policy_and_budgets(
    store: Arc<CompositeStore>,
    repo_id: &str,
    kill_switch: Option<&ReconcileKillSwitch>,
    walk_limits: IndexWalkLimits,
    max_op_walk_visited: usize,
    reconcile_slots: Arc<tokio::sync::Semaphore>,
    metrics: Option<&crate::metrics::ServerMetrics>,
) -> Result<ReconcileOutcome, ReconcilePolicyError> {
    reconcile_repo_op_heads_with_policy_budgets_and_access(
        store,
        repo_id,
        kill_switch,
        walk_limits,
        max_op_walk_visited,
        reconcile_slots,
        metrics,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_repo_op_heads_with_policy_budgets_and_access(
    store: Arc<CompositeStore>,
    repo_id: &str,
    kill_switch: Option<&ReconcileKillSwitch>,
    walk_limits: IndexWalkLimits,
    max_op_walk_visited: usize,
    reconcile_slots: Arc<tokio::sync::Semaphore>,
    metrics: Option<&crate::metrics::ServerMetrics>,
    project_access: Option<(&crate::auth::ProjectAccessPolicy, &str)>,
) -> Result<ReconcileOutcome, ReconcilePolicyError> {
    const MAX_RETRIES: usize = 6;
    const BASE_BACKOFF_MS: u64 = 20;
    const MAX_JITTER_MS: u64 = 15;

    // Shed load before touching MetadataStore when a thrashing repository is quarantined.
    check_quarantine(kill_switch, repo_id, None)?;

    if crate::resilience::remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
        return Err(StoreError::DeadlineExceeded(
            "gRPC deadline expired before op-head reconciliation".to_string(),
        )
        .into());
    }
    // Fast path when heads are already converged (single atomic project + op_heads lookup);
    // Quarantine still fails closed first.
    let (initial_project_id, initial_heads) = store.get_repo_project_and_op_heads(repo_id).await?;
    if let Some((policy, sa_sub)) = project_access {
        policy.check_service_account(&initial_project_id, sa_sub)?;
    }
    let mode = check_quarantine(kill_switch, repo_id, None)?;
    if initial_heads.len() <= 1 {
        return Ok(ReconcileOutcome::Merged(single_head_response(
            repo_id,
            initial_heads,
        )?));
    }
    if mode == ReconcileRepoMode::Bypass {
        return Ok(ReconcileOutcome::KillSwitchBypass(bypass_response(
            repo_id,
            initial_heads,
        )?));
    }

    // Coalesce concurrent in-process reconcile calls for the same `repo_id`. Acquiring the
    // per-repo lock before a global reconcile slot ensures queued callers on one slow repo
    // never starve other repositories, and moving `repo_guard` into the worker prevents RPC
    // cancellation from unlocking `repo_id` while the worker is still running.
    let repo_lock = repo_reconcile_mutex(repo_id);
    let mut repo_guard = match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => {
            return Err(StoreError::DeadlineExceeded(
                "gRPC deadline expired waiting for reconciliation lock".to_string(),
            )
            .into());
        }
        Some(rem) => match tokio::time::timeout(rem, repo_lock.lock_owned()).await {
            Ok(guard) => guard,
            Err(_) => {
                return Err(StoreError::DeadlineExceeded(
                    "gRPC deadline exceeded waiting for reconciliation lock".to_string(),
                )
                .into());
            }
        },
        None => repo_lock.lock_owned().await,
    };

    let mut attempt = 0usize;
    loop {
        check_quarantine(kill_switch, repo_id, Some(attempt))?;

        if crate::resilience::remaining_rpc_deadline().is_some_and(|rem| rem.is_zero()) {
            return Err(StoreError::DeadlineExceeded(
                "gRPC deadline expired before op-head reconciliation attempt".to_string(),
            )
            .into());
        }
        let (project_id, heads) = store.get_repo_project_and_op_heads(repo_id).await?;
        if let Some((policy, sa_sub)) = project_access {
            policy.check_service_account(&project_id, sa_sub)?;
        }
        let mode = check_quarantine(kill_switch, repo_id, Some(attempt))?;
        if heads.len() <= 1 {
            return Ok(ReconcileOutcome::Merged(single_head_response(
                repo_id, heads,
            )?));
        }
        if mode == ReconcileRepoMode::Bypass {
            return Ok(ReconcileOutcome::KillSwitchBypass(bypass_response(
                repo_id, heads,
            )?));
        }
        let heads_snapshot = heads.clone();

        let store_clone = store.clone();
        let repo_id_owned = repo_id.to_string();
        let project_id_owned = project_id.clone();
        // Propagate the caller's `RPC_DEADLINE` and `RPC_METRICS` into the dedicated OS worker
        // thread so Spanner/PostgreSQL/SQLite calls inside
        // `ServerOpStore`/`ServerBackend`/`ServerOpHeadsStore` inherit them.
        let rpc_deadline = crate::resilience::current_rpc_deadline();
        let rpc_metrics = metrics
            .cloned()
            .or_else(crate::resilience::current_rpc_metrics);

        let global_permit = match acquire_reconcile_slot(&reconcile_slots).await {
            Ok(permit) => permit,
            Err(err) => {
                check_quarantine(kill_switch, repo_id, Some(attempt))?;
                return Err(ReconcilePolicyError::Other(err.status));
            }
        };
        let mode = check_quarantine(kill_switch, repo_id, Some(attempt))?;
        if mode == ReconcileRepoMode::Bypass {
            drop(global_permit);
            return Ok(ReconcileOutcome::KillSwitchBypass(bypass_response(
                repo_id, heads,
            )?));
        }

        let worker_outcome =
            spawn_reconcile_worker_with_permit(global_permit, repo_guard, metrics, move || {
                pollster::block_on(crate::resilience::with_rpc_context(
                    rpc_deadline,
                    rpc_metrics,
                    async move {
                        let work = async move {
                            let op_walk_budget = OpWalkBudget::new(max_op_walk_visited);
                            let op_store: Arc<dyn OpStore> =
                                Arc::new(ServerOpStore::with_project_id_and_budget_verified(
                                    store_clone.clone(),
                                    repo_id_owned.clone(),
                                    project_id_owned.clone(),
                                    op_walk_budget,
                                ));
                            let walk_budget = IndexWalkBudget::new(walk_limits);
                            let index = ServerIndex::with_budget_and_project(
                                store_clone.clone(),
                                repo_id_owned.clone(),
                                project_id_owned.clone(),
                                walk_budget,
                            );
                            if requires_client_rewrite_resolution(
                                &store_clone,
                                &repo_id_owned,
                                &project_id_owned,
                                &op_store,
                                &index,
                                &heads,
                                max_op_walk_visited,
                            )
                            .await?
                            {
                                return Ok(None);
                            }

                            let (ref user_settings, ref merge_options) = *RECONCILER_ENV;
                            let signer = signer_from_settings(user_settings).map_err(|e| {
                                tracing::error!(
                                    error = %e,
                                    "Failed to initialize op-head reconciliation signer"
                                );
                                ReconcileError {
                                    status: tonic::Status::internal("internal server error"),
                                    transient: false,
                                }
                            })?;
                            let index_store = Arc::new(ServerIndexStore::from_index(index));
                            let submodule_store = Arc::new(ServerSubmoduleStore);

                            let server_backend = Box::new(ServerBackend::with_project(
                                store_clone.clone(),
                                repo_id_owned.clone(),
                                project_id_owned.clone(),
                            ));
                            let jj_store =
                                JjStore::new(server_backend, signer, merge_options.clone());
                            // Pin both `project_id` and the validated `heads` snapshot so
                            // `RepoLoader::load_at_head()` merges strictly within `project_id` and
                            // atomically CAS-swaps the full snapshot via
                            // `compare_and_swap_op_heads_for_project`.
                            let op_heads_store: Arc<dyn OpHeadsStore> =
                                Arc::new(ServerOpHeadsStore::with_expected_heads_for_project(
                                    store_clone,
                                    repo_id_owned,
                                    project_id_owned,
                                    heads,
                                ));

                            let repo_loader = RepoLoader::new(
                                user_settings.clone(),
                                jj_store,
                                Arc::new(ServerWorkspaceStore),
                                op_store,
                                op_heads_store,
                                index_store,
                                submodule_store,
                            );

                            match repo_loader.load_at_head(None).await {
                                Ok(repo) => Ok(Some(repo.op_id().as_bytes().to_vec())),
                                Err(err) if is_walk_budget_exceeded_in_repo_loader(&err) => {
                                    Ok(None)
                                }
                                Err(err) => Err(ReconcileError::from_repo_loader(err)),
                            }
                        };

                        // Bound the worker future itself by the active RPC deadline so CPU-heavy or
                        // Memory/SQLite walks also abort promptly when the caller's budget elapses.
                        match crate::resilience::remaining_rpc_deadline() {
                            Some(rem) if rem.is_zero() => {
                                Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                                    "gRPC deadline expired before op-head reconciliation worker"
                                        .to_string(),
                                )))
                            }
                            Some(rem) => match tokio::time::timeout(rem, work).await {
                                Ok(res) => res,
                                Err(_) => {
                                    Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                                        "gRPC deadline exceeded during op-head reconciliation"
                                            .to_string(),
                                    )))
                                }
                            },
                            None => work.await,
                        }
                    },
                ))
            })
            .await;

        let reconcile_result = match worker_outcome {
            Ok((res, returned_guard)) => {
                repo_guard = returned_guard;
                res
            }
            Err(err) => {
                check_quarantine(kill_switch, repo_id, Some(attempt))?;
                return Err(ReconcilePolicyError::Other(err.status));
            }
        };

        match reconcile_result {
            Ok(Some(op_id)) => {
                return Ok(ReconcileOutcome::Merged(
                    jj_server_common::op_store::ReconcileOpHeadsResponse {
                        current_op_head_ids: vec![op_id.clone()],
                        op_head: op_id,
                        client_resolution_required: false,
                    },
                ));
            }
            Ok(None) => {
                check_quarantine(kill_switch, repo_id, Some(attempt))?;
                return Ok(ReconcileOutcome::ClientFallback(
                    jj_server_common::op_store::ReconcileOpHeadsResponse {
                        op_head: Vec::new(),
                        client_resolution_required: true,
                        current_op_head_ids: heads_snapshot,
                    },
                ));
            }
            Err(err) => {
                let mode = check_quarantine(kill_switch, repo_id, Some(attempt))?;
                if mode == ReconcileRepoMode::Bypass && err.transient {
                    let (bypass_project_id, heads) =
                        store.get_repo_project_and_op_heads(repo_id).await?;
                    if let Some((policy, sa_sub)) = project_access {
                        policy.check_service_account(&bypass_project_id, sa_sub)?;
                    }
                    check_quarantine(kill_switch, repo_id, Some(attempt))?;
                    if heads.len() <= 1 {
                        return Ok(ReconcileOutcome::Merged(single_head_response(
                            repo_id, heads,
                        )?));
                    }
                    return Ok(ReconcileOutcome::KillSwitchBypass(bypass_response(
                        repo_id, heads,
                    )?));
                }
                if attempt + 1 < MAX_RETRIES && err.transient {
                    let jitter = rand::random::<u64>() % MAX_JITTER_MS;
                    let sleep_ms = (BASE_BACKOFF_MS << attempt.min(5)) + jitter;
                    let sleep_dur = Duration::from_millis(sleep_ms);
                    if let Some(rem) = crate::resilience::remaining_rpc_deadline()
                        && rem <= sleep_dur
                    {
                        return Err(StoreError::DeadlineExceeded(
                            "gRPC deadline insufficient for op-head reconciliation retry backoff"
                                .to_string(),
                        )
                        .into());
                    }
                    tracing::warn!(
                        repo_id = %repo_id,
                        attempt = attempt + 1,
                        error = %err.status,
                        "Transient op-head reconciliation failure; retrying"
                    );
                    tokio::time::sleep(sleep_dur).await;
                    attempt += 1;
                } else {
                    if let Some((policy, sa_sub)) = project_access
                        && err.status.code() == tonic::Code::FailedPrecondition
                        && err.status.message().contains("belongs to project '")
                    {
                        match crate::auth::parse_repo_project_mismatch_actual(
                            err.status.message(),
                            repo_id,
                            &project_id,
                        ) {
                            Some(actual_project_id) => {
                                policy.check_service_account(actual_project_id, sa_sub)?;
                            }
                            None => {
                                policy.check_service_account("", sa_sub)?;
                            }
                        }
                    }
                    return Err(ReconcilePolicyError::Other(err.status));
                }
            }
        }
    }
}

async fn acquire_reconcile_slot(
    reconcile_slots: &Arc<tokio::sync::Semaphore>,
) -> Result<tokio::sync::OwnedSemaphorePermit, ReconcileError> {
    match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => {
            Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                "gRPC deadline expired waiting for reconciliation worker slot".to_string(),
            )))
        }
        Some(rem) => match tokio::time::timeout(rem, reconcile_slots.clone().acquire_owned()).await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(ReconcileError {
                transient: false,
                status: tonic::Status::internal("reconciliation concurrency limiter closed"),
            }),
            Err(_) => Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                "gRPC deadline exceeded waiting for reconciliation worker slot".to_string(),
            ))),
        },
        None => reconcile_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ReconcileError {
                transient: false,
                status: tonic::Status::internal("reconciliation concurrency limiter closed"),
            }),
    }
}

#[cfg(test)]
async fn spawn_reconcile_worker_with_metrics<T, F>(
    reconcile_slots: &Arc<tokio::sync::Semaphore>,
    repo_guard: tokio::sync::OwnedMutexGuard<()>,
    metrics: Option<&crate::metrics::ServerMetrics>,
    work: F,
) -> Result<(Result<T, ReconcileError>, tokio::sync::OwnedMutexGuard<()>), ReconcileError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ReconcileError> + Send + 'static,
{
    let global_permit = acquire_reconcile_slot(reconcile_slots).await?;
    spawn_reconcile_worker_with_permit(global_permit, repo_guard, metrics, work).await
}

async fn spawn_reconcile_worker_with_permit<T, F>(
    global_permit: tokio::sync::OwnedSemaphorePermit,
    repo_guard: tokio::sync::OwnedMutexGuard<()>,
    metrics: Option<&crate::metrics::ServerMetrics>,
    work: F,
) -> Result<(Result<T, ReconcileError>, tokio::sync::OwnedMutexGuard<()>), ReconcileError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ReconcileError> + Send + 'static,
{
    let rt = tokio::runtime::Handle::current();
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let span = tracing::Span::current();
    let panic_metrics = metrics
        .cloned()
        .or_else(crate::resilience::current_rpc_metrics);
    let (tx, rx) = tokio::sync::oneshot::channel();
    // Run the `!Send` `jj_lib` walk on a bounded OS thread outside Tokio's blocking pool so
    // inner `spawn_blocking` storage calls (e.g. SQLite) can never exhaust or deadlock the pool.
    if let Err(err) = std::thread::Builder::new()
        .name("jj-server-reconcile".to_string())
        .spawn(move || {
            let _dispatch = tracing::dispatcher::set_default(&dispatch);
            let _entered = span.enter();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let _enter = rt.enter();
                work()
            }));
            match outcome {
                Ok(res) => {
                    // Release permits in reverse acquisition order (`global_permit` before
                    // `repo_guard`) so any waiter woken by `repo_guard` immediately sees the
                    // freed global concurrency slot.
                    drop(global_permit);
                    if tx.is_closed() {
                        drop(repo_guard);
                    } else {
                        let _ = tx.send(Ok((res, repo_guard)));
                    }
                }
                Err(payload) => {
                    let summary = crate::resilience::extract_panic_summary(&*payload);
                    tracing::error!(
                        context = "reconciliation worker",
                        panic_summary = %summary,
                        "Caught panic in reconciliation worker thread"
                    );
                    crate::resilience::record_panic_with_fallback(panic_metrics.as_ref());
                    drop(global_permit);
                    drop(repo_guard);
                    let _ = tx.send(Err(ReconcileError {
                        transient: false,
                        status: tonic::Status::internal("reconciliation worker panicked"),
                    }));
                }
            }
        })
    {
        tracing::error!(
            error = %err,
            "Failed to spawn reconciliation worker thread"
        );
        return Err(ReconcileError {
            transient: false,
            status: tonic::Status::internal("failed to spawn reconciliation worker thread"),
        });
    }
    run_reconcile_join(rx).await
}

async fn run_reconcile_join<T>(
    rx: tokio::sync::oneshot::Receiver<Result<T, ReconcileError>>,
) -> Result<T, ReconcileError> {
    let recv_res = match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => {
            return Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                "gRPC deadline expired waiting for reconciliation worker".to_string(),
            )));
        }
        Some(rem) => match tokio::time::timeout(rem, rx).await {
            Ok(res) => res,
            Err(_) => {
                return Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                    "gRPC deadline exceeded waiting for reconciliation worker".to_string(),
                )));
            }
        },
        None => rx.await,
    };
    match recv_res {
        Ok(res) => res,
        Err(_) => {
            tracing::warn!(
                context = "reconciliation worker",
                "Reconciliation worker channel closed before completing"
            );
            Err(ReconcileError {
                transient: false,
                status: tonic::Status::cancelled("reconciliation worker cancelled"),
            })
        }
    }
}

/// Walks commits reachable from `wanted_heads` that are not ancestors of `unwanted_heads`,
/// returning `Ok(Some(exclusive_map))` or `Ok(None)` if `MAX_COMMIT_WALK_VISITED` is exceeded.
async fn collect_exclusive_commits(
    store: &CompositeStore,
    project_id: &str,
    index: &ServerIndex,
    wanted_heads: &HashSet<CommitId>,
    unwanted_heads: &HashSet<CommitId>,
) -> Result<Option<HashMap<CommitId, Vec<CommitId>>>, ReconcileError> {
    // Seed only heads absent from `unwanted_heads` so repositories with thousands of unchanged
    // heads neither exhaust `MAX_COMMIT_WALK_VISITED` nor incur unnecessary commit fetches.
    let mut stack: Vec<CommitId> = wanted_heads
        .difference(unwanted_heads)
        .filter(|cid| cid.as_bytes() != jj_server_common::ROOT_COMMIT_ID_BYTES)
        .cloned()
        .collect();
    // Probe newly added heads (`unwanted_heads \ wanted_heads`) before unchanged heads so
    // fast-forward advancements match in O(1) while still handling unnormalized views whose
    // interior ancestors sit below an unchanged head.
    let newly_added_unwanted: Vec<&CommitId> = unwanted_heads.difference(wanted_heads).collect();
    let unchanged_unwanted: Vec<&CommitId> = unwanted_heads.intersection(wanted_heads).collect();
    let mut visited = HashSet::new();
    let mut exclusive = HashMap::new();
    while let Some(cid) = stack.pop() {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                "gRPC deadline expired during op-head commit ancestry walk".to_string(),
            )));
        }
        if !visited.insert(cid.clone()) {
            continue;
        }
        if visited.len() > MAX_COMMIT_WALK_VISITED
            || index.walk_budget().check_walk_count(visited.len()).is_err()
            || index.walk_budget().record_aggregate_visit().is_err()
        {
            return Ok(None);
        }
        let mut in_unwanted = false;
        for u in newly_added_unwanted.iter().chain(unchanged_unwanted.iter()) {
            if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
                return Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                    "gRPC deadline expired during op-head commit ancestry walk".to_string(),
                )));
            }
            match index.is_ancestor(&cid, u).await {
                Ok(true) => {
                    in_unwanted = true;
                    break;
                }
                Ok(false) => {}
                Err(err) if is_walk_budget_exceeded_in_index(&err) => {
                    return Ok(None);
                }
                Err(err) => return Err(ReconcileError::from_index(err)),
            }
        }
        if in_unwanted {
            continue;
        }
        let proto_commit = store
            .get_commit(project_id, cid.as_bytes())
            .await
            .map_err(ReconcileError::from_store)?;
        let mut parents = Vec::with_capacity(proto_commit.parent_commit_ids.len());
        for p in &proto_commit.parent_commit_ids {
            if p.len() != jj_server_common::COMMIT_ID_LENGTH {
                return Err(ReconcileError::from_store(StoreError::Corruption(format!(
                    "stored commit {} parent_commit_ids entry must be {} bytes (got {} bytes)",
                    cid.hex(),
                    jj_server_common::COMMIT_ID_LENGTH,
                    p.len()
                ))));
            }
            parents.push(CommitId::from_bytes(p));
        }
        for p in &parents {
            if p.as_bytes() != jj_server_common::ROOT_COMMIT_ID_BYTES
                && !unwanted_heads.contains(p)
                && !visited.contains(p)
            {
                stack.push(p.clone());
            }
        }
        exclusive.insert(cid, parents);
    }
    Ok(Some(exclusive))
}

const MARK_LEFT: u8 = 1;
const MARK_RIGHT: u8 = 2;
const MARK_BOTH: u8 = MARK_LEFT | MARK_RIGHT;

#[derive(Clone, Debug)]
struct SmallBitSet {
    words: Vec<u64>,
}

impl SmallBitSet {
    fn new(bits: usize) -> Self {
        Self {
            words: vec![0; bits.div_ceil(64).max(1)],
        }
    }

    fn all_ones(bits: usize) -> Self {
        let mut bs = Self::new(bits);
        for i in 0..bits {
            bs.set(i);
        }
        bs
    }

    fn singleton(bits: usize, idx: usize) -> Self {
        let mut bs = Self::new(bits);
        bs.set(idx);
        bs
    }

    fn set(&mut self, idx: usize) {
        self.words[idx / 64] |= 1u64 << (idx % 64);
    }

    fn clear(&mut self, idx: usize) {
        self.words[idx / 64] &= !(1u64 << (idx % 64));
    }

    fn contains(&self, idx: usize) -> bool {
        (self.words[idx / 64] & (1u64 << (idx % 64))) != 0
    }

    fn union_with(&mut self, other: &Self) -> bool {
        let mut changed = false;
        for (dst, &src) in self.words.iter_mut().zip(&other.words) {
            let next = *dst | src;
            if next != *dst {
                *dst = next;
                changed = true;
            }
        }
        changed
    }

    fn contains_all(&self, required: &Self) -> bool {
        self.words
            .iter()
            .zip(&required.words)
            .all(|(&have, &req)| (have & req) == req)
    }

    fn count_ones(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }
}

async fn fetch_op_bounded(
    op_store: &Arc<dyn OpStore>,
    id: &OperationId,
    ops: &mut HashMap<OperationId, JjOperation>,
    visited_count: &mut usize,
    max_visited: usize,
) -> Result<Option<JjOperation>, ReconcileError> {
    if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
        return Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
            "gRPC deadline expired during op-head operation walk".to_string(),
        )));
    }
    if let Some(op) = ops.get(id) {
        return Ok(Some(op.clone()));
    }
    *visited_count = visited_count.saturating_add(1);
    if *visited_count > max_visited {
        return Ok(None);
    }
    match op_store.read_operation(id).await {
        Ok(data) => {
            let op = JjOperation::new(op_store.clone(), id.clone(), data);
            ops.insert(id.clone(), op.clone());
            Ok(Some(op))
        }
        Err(err) if is_op_walk_cap_exceeded_in_op_store(&err) => Ok(None),
        Err(err) => Err(ReconcileError::from_op_store(err)),
    }
}

/// Filters `head_ops` to maximal heads via a single-visit, timestamp-independent BFS that
/// expands all frontier nodes in lockstep and terminates once every remaining unexpanded
/// frontier node is already reachable from every surviving candidate head.
/// Returns `Ok(None)` if `max_visited` or the `OpStore` read budget is exceeded.
async fn filter_maximal_op_heads(
    op_store: &Arc<dyn OpStore>,
    head_ops: Vec<JjOperation>,
    max_visited: usize,
) -> Result<Option<Vec<JjOperation>>, ReconcileError> {
    let mut unique_heads = Vec::with_capacity(head_ops.len());
    let mut head_index_by_id = HashMap::new();
    for op in head_ops {
        if !head_index_by_id.contains_key(op.id()) {
            let idx = unique_heads.len();
            head_index_by_id.insert(op.id().clone(), idx);
            unique_heads.push(op);
        }
    }
    let k = unique_heads.len();
    if k <= 1 {
        return Ok(Some(unique_heads));
    }
    let mut visited_count = k;
    if visited_count > max_visited {
        return Ok(None);
    }

    let mut surviving = SmallBitSet::all_ones(k);
    let mut surviving_shrank = false;
    let mut reach: HashMap<OperationId, SmallBitSet> = HashMap::with_capacity(k);
    let mut ops: HashMap<OperationId, JjOperation> = HashMap::with_capacity(k);
    let mut parents_map: HashMap<OperationId, Vec<OperationId>> = HashMap::new();
    let mut queue = VecDeque::with_capacity(k);
    let mut non_full_queued: HashSet<OperationId> = HashSet::with_capacity(k);
    for (idx, op) in unique_heads.iter().enumerate() {
        let id = op.id().clone();
        reach.insert(id.clone(), SmallBitSet::singleton(k, idx));
        ops.insert(id.clone(), op.clone());
        non_full_queued.insert(id.clone());
        queue.push_back(id);
    }

    while let Some(u) = queue.pop_front() {
        if surviving.count_ones() <= 1 {
            break;
        }
        non_full_queued.remove(&u);
        if parents_map.contains_key(&u) {
            continue;
        }
        // Keep expanding full-reach nodes while any queued frontier node still lacks bits
        // from `surviving` so shared ancestors under merge ops inherit full reach instead
        // of walking single-side branches to root; stop immediately once all queued nodes
        // cover `surviving`.
        if reach[&u].contains_all(&surviving) {
            if surviving_shrank {
                non_full_queued.retain(|id| !reach[id].contains_all(&surviving));
                surviving_shrank = false;
            }
            if non_full_queued.is_empty() {
                break;
            }
        }
        let Some(op_u) =
            fetch_op_bounded(op_store, &u, &mut ops, &mut visited_count, max_visited).await?
        else {
            return Ok(None);
        };
        let p_ids: Vec<OperationId> = op_u.parent_ids().to_vec();
        parents_map.insert(u.clone(), p_ids.clone());
        let u_reach = reach[&u].clone();

        for p in p_ids {
            if let Some(&idx) = head_index_by_id.get(&p)
                && surviving.contains(idx)
            {
                surviving.clear(idx);
                surviving_shrank = true;
            }
            if let Some(existing) = reach.get_mut(&p) {
                if existing.union_with(&u_reach) {
                    if parents_map.contains_key(&p) {
                        let mut prop_q = VecDeque::from([p]);
                        while let Some(curr) = prop_q.pop_front() {
                            let curr_reach = reach[&curr].clone();
                            if let Some(curr_parents) = parents_map.get(&curr) {
                                for gp in curr_parents {
                                    if let Some(gp_reach) = reach.get_mut(gp)
                                        && gp_reach.union_with(&curr_reach)
                                    {
                                        if parents_map.contains_key(gp) {
                                            prop_q.push_back(gp.clone());
                                        } else if gp_reach.contains_all(&surviving) {
                                            non_full_queued.remove(gp);
                                        }
                                    }
                                }
                            }
                        }
                    } else if existing.contains_all(&surviving) {
                        non_full_queued.remove(&p);
                    }
                }
            } else {
                let is_full = u_reach.contains_all(&surviving);
                reach.insert(p.clone(), u_reach.clone());
                if !is_full {
                    non_full_queued.insert(p.clone());
                }
                queue.push_back(p);
            }
        }
    }

    let maximal = unique_heads
        .into_iter()
        .enumerate()
        .filter_map(|(idx, op)| surviving.contains(idx).then_some(op))
        .collect();
    Ok(Some(maximal))
}

fn reaches_all_targets<'a>(
    start: &'a OperationId,
    required_targets: &HashSet<&OperationId>,
    adj: &'a HashMap<OperationId, Vec<OperationId>>,
    allowed: Option<&HashMap<OperationId, u8>>,
) -> bool {
    if required_targets.is_empty() {
        return true;
    }
    if allowed.is_some_and(|m| !m.contains_key(start)) {
        return false;
    }
    let mut seen = HashSet::new();
    let mut q = VecDeque::new();
    seen.insert(start);
    q.push_back(start);
    let mut matched = usize::from(required_targets.contains(start));
    if matched == required_targets.len() {
        return true;
    }
    while let Some(curr) = q.pop_front() {
        if let Some(neighbors) = adj.get(curr) {
            for next in neighbors {
                if allowed.is_some_and(|m| !m.contains_key(next)) {
                    continue;
                }
                if seen.insert(next) {
                    if required_targets.contains(next) {
                        matched += 1;
                        if matched == required_targets.len() {
                            return true;
                        }
                    }
                    q.push_back(next);
                }
            }
        }
    }
    false
}

fn propagate_both_in_memory(
    start: &OperationId,
    marks: &mut HashMap<OperationId, u8>,
    parents_map: &HashMap<OperationId, Vec<OperationId>>,
    strictly_under_both: &mut HashSet<OperationId>,
    unexpanded_non_both: &mut HashSet<OperationId>,
    mut active_both: Option<(&mut VecDeque<OperationId>, &mut HashSet<OperationId>)>,
) {
    let mut q = VecDeque::from([start.clone()]);
    while let Some(curr) = q.pop_front() {
        if let Some(curr_parents) = parents_map.get(&curr) {
            for gp in curr_parents {
                // Record every parent of an expanded BOTH node unconditionally so a
                // previously-BOTH ancestor discovered via a newly-BOTH path is still
                // excluded from closest common ancestors.
                strictly_under_both.insert(gp.clone());
                if marks.get(gp).copied() != Some(MARK_BOTH) {
                    marks.insert(gp.clone(), MARK_BOTH);
                    unexpanded_non_both.remove(gp);
                    if parents_map.contains_key(gp) {
                        q.push_back(gp.clone());
                    } else if let Some((active, active_set)) = active_both.as_mut()
                        && active_set.insert(gp.clone())
                    {
                        active.push_back(gp.clone());
                    }
                }
            }
        }
    }
}

fn all_active_both_inert(
    active_both: &VecDeque<OperationId>,
    marks: &HashMap<OperationId, u8>,
    strictly_under_both: &HashSet<OperationId>,
    parents_map: &HashMap<OperationId, Vec<OperationId>>,
    children_map: &HashMap<OperationId, Vec<OperationId>>,
) -> bool {
    if active_both.is_empty() {
        return true;
    }
    let unexpanded_active: HashSet<&OperationId> = active_both
        .iter()
        .filter(|w| !parents_map.contains_key(*w))
        .collect();
    if unexpanded_active.is_empty() {
        return true;
    }
    let required: HashSet<&OperationId> = marks
        .iter()
        .filter(|&(id, &m)| m != MARK_BOTH || !strictly_under_both.contains(id))
        .map(|(id, _)| id)
        .collect();
    if required.is_empty() {
        return true;
    }

    // Reduce `required` to its minimal elements (nodes with no parent inside `required`).
    // In any acyclic graph, being an ancestor of every minimal element implies being an
    // ancestor of every node in `required` via upward `children_map` edges; verify full
    // upward coverage inside `required` so cyclic inputs safely fall back to full `required`.
    let min_required: HashSet<&OperationId> = required
        .iter()
        .copied()
        .filter(|&id| {
            !parents_map
                .get(id)
                .is_some_and(|ps| ps.iter().any(|p| required.contains(p)))
        })
        .collect();
    let effective_required = if !min_required.is_empty() {
        let mut covered: HashSet<&OperationId> = min_required.clone();
        let mut cover_q: VecDeque<&OperationId> = min_required.iter().copied().collect();
        while let Some(curr) = cover_q.pop_front() {
            if let Some(children) = children_map.get(curr) {
                for c in children {
                    if required.contains(c) && covered.insert(c) {
                        cover_q.push_back(c);
                    }
                }
            }
        }
        if covered.len() == required.len() {
            min_required
        } else {
            required
        }
    } else {
        required
    };

    if effective_required.len() <= unexpanded_active.len() {
        effective_required
            .iter()
            .all(|r| reaches_all_targets(r, &unexpanded_active, parents_map, Some(marks)))
    } else {
        unexpanded_active
            .iter()
            .all(|w| reaches_all_targets(w, &effective_required, children_map, None))
    }
}

/// Computes `(::left \ ::right, ::right \ ::left, closest_common_ancestors(left, right))`
/// via an iterative, single-visit, timestamp-independent BFS bounded by `max_visited` ops.
/// Returns `Ok(None)` if `max_visited` or the `OpStore` read budget is exceeded.
async fn collect_exclusive_ops_and_common_ancestors(
    op_store: &Arc<dyn OpStore>,
    left_head: &JjOperation,
    right_head: &JjOperation,
    max_visited: usize,
) -> Result<Option<(Vec<JjOperation>, Vec<JjOperation>, Vec<JjOperation>)>, ReconcileError> {
    if left_head.id() == right_head.id() {
        return Ok(Some((Vec::new(), Vec::new(), vec![left_head.clone()])));
    }
    let mut visited_count = 2usize;
    if visited_count > max_visited {
        return Ok(None);
    }

    let left_id = left_head.id().clone();
    let right_id = right_head.id().clone();

    let mut marks: HashMap<OperationId, u8> =
        HashMap::from([(left_id.clone(), MARK_LEFT), (right_id.clone(), MARK_RIGHT)]);
    let mut ops: HashMap<OperationId, JjOperation> = HashMap::from([
        (left_id.clone(), left_head.clone()),
        (right_id.clone(), right_head.clone()),
    ]);
    let mut parents_map: HashMap<OperationId, Vec<OperationId>> = HashMap::new();
    let mut children_map: HashMap<OperationId, Vec<OperationId>> = HashMap::new();
    let mut strictly_under_both: HashSet<OperationId> = HashSet::new();
    let mut queue = VecDeque::from([left_id.clone(), right_id.clone()]);
    let mut unexpanded_non_both = HashSet::from([left_id, right_id]);

    // Phase A: advance LEFT, RIGHT, and BOTH frontier nodes in lockstep FIFO BFS order so
    // BOTH nodes propagate into shared ancestors under merge ops before single-side branches
    // can walk past them to root; stop as soon as zero unexpanded non-BOTH nodes remain.
    while !unexpanded_non_both.is_empty() {
        let Some(u) = queue.pop_front() else {
            break;
        };
        unexpanded_non_both.remove(&u);
        if parents_map.contains_key(&u) {
            continue;
        }
        let u_mark = marks[&u];
        let Some(op_u) =
            fetch_op_bounded(op_store, &u, &mut ops, &mut visited_count, max_visited).await?
        else {
            return Ok(None);
        };
        let p_ids: Vec<OperationId> = op_u.parent_ids().to_vec();
        parents_map.insert(u.clone(), p_ids.clone());

        for p in p_ids {
            children_map.entry(p.clone()).or_default().push(u.clone());
            if u_mark == MARK_BOTH {
                strictly_under_both.insert(p.clone());
            }
            match marks.get(&p).copied() {
                None => {
                    marks.insert(p.clone(), u_mark);
                    if u_mark != MARK_BOTH {
                        unexpanded_non_both.insert(p.clone());
                    }
                    queue.push_back(p);
                }
                Some(prev_mark) => {
                    let next_mark = prev_mark | u_mark;
                    if next_mark != prev_mark {
                        marks.insert(p.clone(), next_mark);
                        if next_mark == MARK_BOTH {
                            unexpanded_non_both.remove(&p);
                            if parents_map.contains_key(&p) {
                                propagate_both_in_memory(
                                    &p,
                                    &mut marks,
                                    &parents_map,
                                    &mut strictly_under_both,
                                    &mut unexpanded_non_both,
                                    None,
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    // Phase B: mirror `filter_maximal_op_heads`'s lockstep-all-frontier rule. Keep expanding
    // all deduplicated unexpanded BOTH frontier nodes in FIFO BFS order without dropping
    // individual inert nodes while any non-inert frontier node remains, so shared parents link
    // into `children_map` from every frontier branch; stop once `all_active_both_inert`
    // confirms every remaining unexpanded BOTH node reaches all non-BOTH and boundary nodes.
    let mut active_both = VecDeque::new();
    let mut active_both_set = HashSet::new();
    for id in queue {
        if !parents_map.contains_key(&id) && active_both_set.insert(id.clone()) {
            active_both.push_back(id);
        }
    }

    if !all_active_both_inert(
        &active_both,
        &marks,
        &strictly_under_both,
        &parents_map,
        &children_map,
    ) {
        let mut merged_since_check = false;
        let mut expansions_since_check = 0usize;
        while let Some(u) = active_both.pop_front() {
            active_both_set.remove(&u);
            if parents_map.contains_key(&u) {
                continue;
            }
            let Some(op_u) =
                fetch_op_bounded(op_store, &u, &mut ops, &mut visited_count, max_visited).await?
            else {
                return Ok(None);
            };
            let p_ids: Vec<OperationId> = op_u.parent_ids().to_vec();
            parents_map.insert(u.clone(), p_ids.clone());
            expansions_since_check += 1;

            if p_ids.is_empty() {
                merged_since_check = true;
            }
            for p in p_ids {
                children_map.entry(p.clone()).or_default().push(u.clone());
                strictly_under_both.insert(p.clone());
                match marks.get(&p).copied() {
                    None => {
                        marks.insert(p.clone(), MARK_BOTH);
                        if active_both_set.insert(p.clone()) {
                            active_both.push_back(p);
                        }
                    }
                    Some(prev_mark) => {
                        merged_since_check = true;
                        if prev_mark != MARK_BOTH {
                            marks.insert(p.clone(), MARK_BOTH);
                            if parents_map.contains_key(&p) {
                                propagate_both_in_memory(
                                    &p,
                                    &mut marks,
                                    &parents_map,
                                    &mut strictly_under_both,
                                    &mut unexpanded_non_both,
                                    Some((&mut active_both, &mut active_both_set)),
                                );
                            } else if active_both_set.insert(p.clone()) {
                                active_both.push_back(p);
                            }
                        }
                    }
                }
            }

            if active_both.is_empty() {
                break;
            }
            const PHASE_B_INERT_CHECK_COOLDOWN: usize = 16;
            if merged_since_check
                && (marks.len() <= 128 || expansions_since_check >= PHASE_B_INERT_CHECK_COOLDOWN)
            {
                merged_since_check = false;
                expansions_since_check = 0;
                if all_active_both_inert(
                    &active_both,
                    &marks,
                    &strictly_under_both,
                    &parents_map,
                    &children_map,
                ) {
                    break;
                }
            }
        }
    }

    let max_boundary: Vec<OperationId> = marks
        .iter()
        .filter(|&(id, &mark)| mark == MARK_BOTH && !strictly_under_both.contains(id))
        .map(|(id, _)| id.clone())
        .collect();
    let mut closest_common = Vec::with_capacity(max_boundary.len());
    for b_id in max_boundary {
        let Some(op) =
            fetch_op_bounded(op_store, &b_id, &mut ops, &mut visited_count, max_visited).await?
        else {
            return Ok(None);
        };
        closest_common.push(op);
    }

    let mut exclusive_left = Vec::new();
    let mut exclusive_right = Vec::new();
    for (id, &mark) in &marks {
        if mark == MARK_LEFT {
            let Some(op) =
                fetch_op_bounded(op_store, id, &mut ops, &mut visited_count, max_visited).await?
            else {
                return Ok(None);
            };
            exclusive_left.push(op);
        } else if mark == MARK_RIGHT {
            let Some(op) =
                fetch_op_bounded(op_store, id, &mut ops, &mut visited_count, max_visited).await?
            else {
                return Ok(None);
            };
            exclusive_right.push(op);
        }
    }

    Ok(Some((exclusive_left, exclusive_right, closest_common)))
}

async fn branch_conflicts_with_sibling(
    store: &CompositeStore,
    project_id: &str,
    index: &ServerIndex,
    branch_view: &jj_lib::view::View,
    other_view: &jj_lib::view::View,
    exclusive_ops: &[JjOperation],
    pair_base_views: &[jj_lib::view::View],
) -> Result<bool, ReconcileError> {
    let mut created_in_branch = HashSet::new();
    let mut affected_preds = HashSet::new();
    for op in exclusive_ops {
        // Fail closed when `commit_predecessors` metadata was not recorded.
        let Some(cp_map) = &op.store_operation().commit_predecessors else {
            return Ok(true);
        };
        // `jj_lib 0.47` records empty `predecessor_ids` for newly created commits; only
        // non-empty predecessor lists denote commit rewrites.
        let has_rewrites = cp_map.values().any(|preds| !preds.is_empty());
        for (new_cid, preds) in cp_map {
            created_in_branch.insert(new_cid.clone());
            if has_rewrites {
                for p in preds {
                    affected_preds.insert(p.clone());
                }
            }
        }
    }
    affected_preds.retain(|p| !created_in_branch.contains(p));

    // Also detect commits abandoned on this branch (`jj abandon` records an empty
    // `commit_predecessors` map or new working-copy commits with empty predecessors): any
    // commit reachable from `bv.heads()` that is no longer reachable from
    // `branch_view.heads()` was rewritten or abandoned.
    for bv in pair_base_views {
        let Some(removed) =
            collect_exclusive_commits(store, project_id, index, bv.heads(), branch_view.heads())
                .await?
        else {
            return Ok(true);
        };
        affected_preds.extend(removed.into_keys());
    }

    if affected_preds.is_empty() {
        return Ok(false);
    }

    for bv in pair_base_views {
        let Some(added_in_other) =
            collect_exclusive_commits(store, project_id, index, other_view.heads(), bv.heads())
                .await?
        else {
            return Ok(true);
        };
        if added_in_other
            .values()
            .any(|parents| parents.iter().any(|p| affected_preds.contains(p)))
        {
            return Ok(true);
        }
        for pred in &affected_preds {
            if bv.heads().contains(pred) && !other_view.heads().contains(pred) {
                return Ok(true);
            }
        }
    }

    for pred in &affected_preds {
        if other_view.local_bookmarks().any(|(_, target)| {
            target.present_adds().any(|id| id == pred)
                || target.present_removes().any(|id| id == pred)
        }) {
            return Ok(true);
        }
        if other_view.all_remote_bookmarks().any(|(_, remote_ref)| {
            remote_ref.target.present_adds().any(|id| id == pred)
                || remote_ref.target.present_removes().any(|id| id == pred)
        }) {
            return Ok(true);
        }
        for (ws_name, wc_id) in other_view.wc_commit_ids() {
            if wc_id == pred
                && (!pair_base_views
                    .iter()
                    .all(|bv| bv.wc_commit_ids().get(ws_name) == Some(pred))
                    || branch_view.wc_commit_ids().get(ws_name) == Some(pred))
            {
                return Ok(true);
            }
        }
    }

    Ok(false)
}

/// Returns `true` when divergent operation branches contain commit rewrites, abandonments,
/// missing `commit_predecessors` metadata, or walks exceeding safety caps that require
/// `DefaultIndexStore` descendant rebasing on the client.
async fn requires_client_rewrite_resolution(
    store: &CompositeStore,
    repo_id: &str,
    project_id: &str,
    op_store: &Arc<dyn OpStore>,
    index: &ServerIndex,
    raw_head_ids: &[Vec<u8>],
    max_op_walk_visited: usize,
) -> Result<bool, ReconcileError> {
    let mut head_ops = Vec::with_capacity(raw_head_ids.len());
    for raw in raw_head_ids {
        if raw.len() != jj_server_common::OPERATION_ID_LENGTH {
            return Err(ReconcileError::from_store(StoreError::Corruption(format!(
                "stored op_head in repo '{repo_id}' must be {} bytes (got {} bytes)",
                jj_server_common::OPERATION_ID_LENGTH,
                raw.len()
            ))));
        }
        let id = OperationId::from_bytes(raw);
        let data = match op_store.read_operation(&id).await {
            Ok(data) => data,
            Err(err) if is_op_walk_cap_exceeded_in_op_store(&err) => return Ok(true),
            Err(err) => return Err(ReconcileError::from_op_store(err)),
        };
        head_ops.push(JjOperation::new(op_store.clone(), id, data));
    }

    let Some(filtered_vec) =
        filter_maximal_op_heads(op_store, head_ops, max_op_walk_visited).await?
    else {
        return Ok(true);
    };
    if filtered_vec.len() <= 1 {
        return Ok(false);
    }
    if filtered_vec.len() > MAX_DIVERGENT_OP_HEADS {
        return Ok(true);
    }

    let mut head_views = Vec::with_capacity(filtered_vec.len());
    for h in &filtered_vec {
        let view = match h.view().await {
            Ok(v) => v,
            Err(err) if is_op_walk_cap_exceeded_in_op_store(&err) => return Ok(true),
            Err(err) => return Err(ReconcileError::from_op_store(err)),
        };
        head_views.push(view);
    }

    for i in 0..filtered_vec.len() {
        for j in (i + 1)..filtered_vec.len() {
            if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
                return Err(ReconcileError::from_store(StoreError::DeadlineExceeded(
                    "gRPC deadline expired during op-head rewrite analysis".to_string(),
                )));
            }
            // Evaluate operations exclusive to each branch relative to the other (`::H_i ~ ::H_j`
            // and `::H_j ~ ::H_i`) alongside their closest common ancestors in a single bounded
            // timestamp-independent BFS so skewed timestamps or deep histories cannot blow up.
            let Some((exclusive_i, exclusive_j, pair_base_ops)) =
                collect_exclusive_ops_and_common_ancestors(
                    op_store,
                    &filtered_vec[i],
                    &filtered_vec[j],
                    max_op_walk_visited,
                )
                .await?
            else {
                return Ok(true);
            };
            let mut pair_base_views = Vec::with_capacity(pair_base_ops.len());
            for b in &pair_base_ops {
                let view = match b.view().await {
                    Ok(v) => v,
                    Err(err) if is_op_walk_cap_exceeded_in_op_store(&err) => return Ok(true),
                    Err(err) => return Err(ReconcileError::from_op_store(err)),
                };
                pair_base_views.push(view);
            }

            if branch_conflicts_with_sibling(
                store,
                project_id,
                index,
                &head_views[i],
                &head_views[j],
                &exclusive_i,
                &pair_base_views,
            )
            .await?
            {
                return Ok(true);
            }
            if branch_conflicts_with_sibling(
                store,
                project_id,
                index,
                &head_views[j],
                &head_views[i],
                &exclusive_j,
                &pair_base_views,
            )
            .await?
            {
                return Ok(true);
            }
        }
    }

    Ok(false)
}
