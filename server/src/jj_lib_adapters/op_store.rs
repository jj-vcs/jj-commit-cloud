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

//! Server-side `jj_lib::op_store::OpStore` adapter backed by [`CompositeStore`].
//!
//! # Authority and Crash-Safety Ordering
//! Validates persisted operation and view digests on read, persists new views and
//! operations through [`CompositeStore`], enforces [`OpWalkBudget`] on every operation read
//! (including cache hits via [`with_op_walk_budget`]), and keeps bounded decoded operation and
//! view caches with explicit capacities (16,384 operations and 1,024 views per request by
//! default, or tighter caller-supplied caps when cached across requests).

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use async_trait::async_trait;
use jj_lib::object_id::{HexPrefix, ObjectId, PrefixResolution};
use jj_lib::op_store::{
    OpStore, OpStoreError, OpStoreResult, Operation, OperationId, View, ViewId,
};
use jj_server_lib::op_store::{
    operation_from_proto, operation_to_proto, view_from_proto, view_to_proto,
};

use super::BoundedCache;
use crate::hash_utils::{hash_operation, hash_view};
use crate::store::{CompositeStore, IdPrefixResolution, StoreError};

/// Maximum number of operation reads (including per-request cache hits) permitted during a
/// single server-side reconciliation attempt before failing closed to client resolution.
pub const MAX_OP_WALK_VISITED: usize = 10_000;

const OPERATION_CACHE_CAPACITY: usize = 16_384;

const VIEW_CACHE_CAPACITY: usize = 1_024;

tokio::task_local! {
    static ACTIVE_OP_WALK_BUDGET: OpWalkBudget;
}

/// Runs `fut` with `budget` overriding [`ServerOpStore`]'s embedded [`OpWalkBudget`] for
/// the current Tokio task, so a `ServerOpStore` cached across requests enforces a fresh
/// per-request read cap without accumulating reads across requests.
pub async fn with_op_walk_budget<Fut: std::future::Future>(
    budget: OpWalkBudget,
    fut: Fut,
) -> Fut::Output {
    ACTIVE_OP_WALK_BUDGET.scope(budget, fut).await
}

/// Typed error returned inside `OpStoreError::Other` when operation reads exceed
/// [`OpWalkBudget`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpWalkCapExceeded {
    pub limit: usize,
}

impl fmt::Display for OpWalkCapExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "operation graph walk exceeded budget of {} operation reads",
            self.limit
        )
    }
}

impl std::error::Error for OpWalkCapExceeded {}

/// Shared per-request operation read budget enforced on every [`ServerOpStore::read_operation`]
/// call (including per-request cache hits).
#[derive(Debug, Clone)]
pub struct OpWalkBudget {
    limit: usize,
    reads: Arc<AtomicUsize>,
}

impl Default for OpWalkBudget {
    fn default() -> Self {
        Self::new(MAX_OP_WALK_VISITED)
    }
}

impl OpWalkBudget {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            reads: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn reads(&self) -> usize {
        self.reads.load(AtomicOrdering::Relaxed)
    }

    pub fn record_read(&self) -> Result<(), OpWalkCapExceeded> {
        let prev = self.reads.fetch_add(1, AtomicOrdering::Relaxed);
        if prev >= self.limit {
            return Err(OpWalkCapExceeded { limit: self.limit });
        }
        Ok(())
    }
}

fn validate_stored_operation(
    id: &OperationId,
    op: &jj_server_common::op_store::Operation,
) -> Result<(), StoreError> {
    if op.view_id.len() != jj_server_common::VIEW_ID_LENGTH {
        return Err(StoreError::Corruption(format!(
            "stored operation {} view_id must be {} bytes (got {} bytes)",
            id.hex(),
            jj_server_common::VIEW_ID_LENGTH,
            op.view_id.len()
        )));
    }
    for parent in &op.parents {
        if parent.len() != jj_server_common::OPERATION_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored operation {} parent must be {} bytes (got {} bytes)",
                id.hex(),
                jj_server_common::OPERATION_ID_LENGTH,
                parent.len()
            )));
        }
    }
    for entry in &op.commit_predecessors {
        if entry.commit_id.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored operation {} commit_predecessors.commit_id must be {} bytes (got {} bytes)",
                id.hex(),
                jj_server_common::COMMIT_ID_LENGTH,
                entry.commit_id.len()
            )));
        }
        for pred in &entry.predecessor_ids {
            if pred.len() != jj_server_common::COMMIT_ID_LENGTH {
                return Err(StoreError::Corruption(format!(
                    "stored operation {} commit_predecessors.predecessor_ids entry must be {} bytes (got {} bytes)",
                    id.hex(),
                    jj_server_common::COMMIT_ID_LENGTH,
                    pred.len()
                )));
            }
        }
    }
    Ok(())
}

fn validate_stored_ref_target(
    view_id: &ViewId,
    field: &str,
    target: &jj_server_common::op_store::RefTarget,
) -> Result<(), StoreError> {
    for term in target.adds.iter().chain(target.removes.iter()) {
        if term.commit_id.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored view {} {field} commit_id must be {} bytes (got {} bytes)",
                view_id.hex(),
                jj_server_common::COMMIT_ID_LENGTH,
                term.commit_id.len()
            )));
        }
    }
    Ok(())
}

fn validate_stored_view(
    id: &ViewId,
    view: &jj_server_common::op_store::View,
) -> Result<(), StoreError> {
    for head in &view.head_ids {
        if head.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored view {} head_ids entry must be {} bytes (got {} bytes)",
                id.hex(),
                jj_server_common::COMMIT_ID_LENGTH,
                head.len()
            )));
        }
    }
    for cid in view.wc_commit_ids.values() {
        if cid.len() != jj_server_common::COMMIT_ID_LENGTH {
            return Err(StoreError::Corruption(format!(
                "stored view {} wc_commit_ids entry must be {} bytes (got {} bytes)",
                id.hex(),
                jj_server_common::COMMIT_ID_LENGTH,
                cid.len()
            )));
        }
    }
    for target in view.local_bookmarks.values() {
        validate_stored_ref_target(id, "local_bookmarks", target)?;
    }
    for remote in view.remote_bookmarks.values() {
        if let Some(target) = &remote.target {
            validate_stored_ref_target(id, "remote_bookmarks", target)?;
        }
    }
    Ok(())
}

pub struct ServerOpStore {
    store: Arc<CompositeStore>,
    repo_id: String,
    pinned_project_id: Option<String>,
    root_operation_id: OperationId,
    budget: OpWalkBudget,
    repo_verified: OnceLock<()>,
    operation_cache: Mutex<BoundedCache<OperationId, Operation>>,
    view_cache: Mutex<BoundedCache<ViewId, Arc<View>>>,
}

impl Debug for ServerOpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerOpStore")
            .field("repo_id", &self.repo_id)
            .field("pinned_project_id", &self.pinned_project_id)
            .field("budget_limit", &self.budget.limit())
            .finish()
    }
}

impl ServerOpStore {
    pub fn new(store: Arc<CompositeStore>, repo_id: String) -> Self {
        Self::with_budget(store, repo_id, OpWalkBudget::default())
    }

    pub fn with_budget(store: Arc<CompositeStore>, repo_id: String, budget: OpWalkBudget) -> Self {
        Self {
            store,
            repo_id,
            pinned_project_id: None,
            root_operation_id: OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES),
            budget,
            repo_verified: OnceLock::new(),
            operation_cache: Mutex::new(BoundedCache::with_capacity(OPERATION_CACHE_CAPACITY)),
            view_cache: Mutex::new(BoundedCache::with_capacity(VIEW_CACHE_CAPACITY)),
        }
    }

    pub fn with_project_id(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
    ) -> Self {
        Self::with_project_id_and_budget(store, repo_id, project_id, OpWalkBudget::default())
    }

    pub fn with_project_id_and_budget(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        budget: OpWalkBudget,
    ) -> Self {
        Self::with_project_id_budget_and_cache_capacities(
            store,
            repo_id,
            project_id,
            budget,
            OPERATION_CACHE_CAPACITY,
            VIEW_CACHE_CAPACITY,
        )
    }

    pub fn with_project_id_budget_and_cache_capacities(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        budget: OpWalkBudget,
        operation_cache_capacity: usize,
        view_cache_capacity: usize,
    ) -> Self {
        Self {
            store,
            repo_id,
            pinned_project_id: Some(project_id),
            root_operation_id: OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES),
            budget,
            repo_verified: OnceLock::new(),
            operation_cache: Mutex::new(BoundedCache::with_capacity(operation_cache_capacity)),
            view_cache: Mutex::new(BoundedCache::with_capacity(view_cache_capacity)),
        }
    }

    #[cfg(test)]
    pub(super) fn cache_capacities(&self) -> (usize, usize) {
        let op_cap = self
            .operation_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity();
        let view_cap = self
            .view_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity();
        (op_cap, view_cap)
    }

    pub(crate) fn with_project_id_and_budget_verified(
        store: Arc<CompositeStore>,
        repo_id: String,
        project_id: String,
        budget: OpWalkBudget,
    ) -> Self {
        let verified = OnceLock::new();
        let _ = verified.set(());
        Self {
            store,
            repo_id,
            pinned_project_id: Some(project_id),
            root_operation_id: OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES),
            budget,
            repo_verified: verified,
            operation_cache: Mutex::new(BoundedCache::with_capacity(OPERATION_CACHE_CAPACITY)),
            view_cache: Mutex::new(BoundedCache::with_capacity(VIEW_CACHE_CAPACITY)),
        }
    }

    pub fn walk_budget(&self) -> &OpWalkBudget {
        &self.budget
    }

    fn check_rpc_deadline() -> OpStoreResult<()> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(OpStoreError::Other(
                StoreError::DeadlineExceeded(
                    "gRPC deadline expired during server op-store operation".to_string(),
                )
                .into(),
            ));
        }
        Ok(())
    }

    async fn ensure_repo_verified(&self, action: &str) -> OpStoreResult<()> {
        if self.repo_verified.get().is_some() {
            return Ok(());
        }
        match &self.pinned_project_id {
            Some(pid) => self
                .store
                .verify_repo_project(&self.repo_id, pid, action)
                .await
                .map_err(|e| OpStoreError::Other(e.into()))?,
            None => self
                .store
                .ensure_repo_registered(&self.repo_id, action)
                .await
                .map_err(|e| OpStoreError::Other(e.into()))?,
        }
        let _ = self.repo_verified.set(());
        Ok(())
    }
}

#[async_trait]
impl OpStore for ServerOpStore {
    fn name(&self) -> &str {
        "server_op_store"
    }

    fn root_operation_id(&self) -> &OperationId {
        &self.root_operation_id
    }

    async fn read_operation(&self, id: &OperationId) -> OpStoreResult<Operation> {
        Self::check_rpc_deadline()?;
        ACTIVE_OP_WALK_BUDGET
            .try_with(OpWalkBudget::record_read)
            .unwrap_or_else(|_| self.budget.record_read())
            .map_err(|e| OpStoreError::Other(Box::new(e)))?;

        if let Some(op) = self
            .operation_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned()
        {
            return Ok(op);
        }

        let stored_op = match &self.pinned_project_id {
            Some(pid) => {
                let op = self
                    .store
                    .get_operation_for_project(&self.repo_id, pid, id.as_bytes())
                    .await
                    .map_err(|e| OpStoreError::Other(e.into()))?;
                let _ = self.repo_verified.set(());
                op
            }
            None => {
                self.ensure_repo_verified("reading operations").await?;
                self.store
                    .get_operation_in_repo(&self.repo_id, id.as_bytes())
                    .await
                    .map_err(|e| OpStoreError::Other(e.into()))?
            }
        };
        if let Some(op) = stored_op {
            validate_stored_operation(id, &op).map_err(|e| OpStoreError::Other(e.into()))?;
            let converted = operation_from_proto(op)?;
            self.operation_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(id.clone(), converted.clone());
            return Ok(converted);
        }

        if id.as_bytes() == jj_server_common::ROOT_OPERATION_ID_BYTES {
            let root_op = jj_server_common::op_store::Operation {
                view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
                parents: vec![],
                metadata: Some(jj_server_common::op_store::OperationMetadata {
                    start_time_millis: 0,
                    end_time_millis: 0,
                    description: "root()".to_string(),
                    hostname: String::new(),
                    username: String::new(),
                    is_snapshot: false,
                    workspace_name: None,
                    attributes: HashMap::new(),
                }),
                commit_predecessors: vec![],
                commit_predecessors_set: true,
            };
            let converted = operation_from_proto(root_op)?;
            self.operation_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(id.clone(), converted.clone());
            return Ok(converted);
        }

        Err(OpStoreError::ObjectNotFound {
            object_type: "operation".into(),
            hash: id.hex(),
            source: Some("operation not found in server store".into()),
        })
    }

    async fn write_operation(&self, operation: &Operation) -> OpStoreResult<OperationId> {
        Self::check_rpc_deadline()?;
        let op_proto = operation_to_proto(operation);
        let op_id_bytes = hash_operation(&op_proto).map_err(|e| OpStoreError::Other(e.into()))?;
        let project_id = match &self.pinned_project_id {
            Some(pid) => pid.clone(),
            None => self
                .store
                .resolve_repo_project(&self.repo_id, "writing operations")
                .await
                .map_err(|e| OpStoreError::Other(e.into()))?,
        };
        self.store
            .put_operation_for_project(&self.repo_id, &project_id, &op_id_bytes, &op_proto)
            .await
            .map_err(|e| OpStoreError::Other(e.into()))?;
        let _ = self.repo_verified.set(());
        let op_id = OperationId::from_bytes(&op_id_bytes);
        self.operation_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(op_id.clone(), operation.clone());
        Ok(op_id)
    }

    async fn read_view(&self, id: &ViewId) -> OpStoreResult<View> {
        Self::check_rpc_deadline()?;
        let cached = self
            .view_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned();
        if let Some(view) = cached {
            return Ok((*view).clone());
        }
        let stored_view = match &self.pinned_project_id {
            Some(pid) => {
                let view = self
                    .store
                    .get_view_for_project(&self.repo_id, pid, id.as_bytes())
                    .await
                    .map_err(|e| OpStoreError::Other(e.into()))?;
                let _ = self.repo_verified.set(());
                view
            }
            None => {
                self.ensure_repo_verified("reading views").await?;
                self.store
                    .get_view_in_repo(&self.repo_id, id.as_bytes())
                    .await
                    .map_err(|e| OpStoreError::Other(e.into()))?
            }
        };
        if let Some(view) = stored_view {
            validate_stored_view(id, &view).map_err(|e| OpStoreError::Other(e.into()))?;
            let converted = Arc::new(view_from_proto(view)?);
            self.view_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(id.clone(), Arc::clone(&converted));
            return Ok((*converted).clone());
        }

        if id.as_bytes() == jj_server_common::ROOT_VIEW_ID_BYTES {
            let root_view = jj_server_common::op_store::View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            };
            let converted = Arc::new(view_from_proto(root_view)?);
            self.view_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(id.clone(), Arc::clone(&converted));
            return Ok((*converted).clone());
        }

        Err(OpStoreError::ObjectNotFound {
            object_type: "view".into(),
            hash: id.hex(),
            source: Some("view not found in server store".into()),
        })
    }

    async fn write_view(&self, view: &View) -> OpStoreResult<ViewId> {
        Self::check_rpc_deadline()?;
        let view_proto = view_to_proto(view)?;
        // Canonicalize via view_from_proto so cached reads match uncached reads (which
        // simplify RefTargets and drop empty RemoteViews).
        let canonical = Arc::new(view_from_proto(view_proto.clone())?);
        let view_id_bytes = hash_view(&view_proto).map_err(|e| OpStoreError::Other(e.into()))?;
        match &self.pinned_project_id {
            Some(pid) => {
                self.store
                    .put_view_for_project(&self.repo_id, pid, &view_id_bytes, &view_proto)
                    .await
                    .map_err(|e| OpStoreError::Other(e.into()))?;
            }
            None => {
                self.store
                    .put_view(&self.repo_id, &view_id_bytes, &view_proto)
                    .await
                    .map_err(|e| OpStoreError::Other(e.into()))?;
            }
        }
        let view_id = ViewId::from_bytes(&view_id_bytes);
        self.view_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(view_id.clone(), canonical);
        Ok(view_id)
    }

    async fn resolve_operation_id_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> OpStoreResult<PrefixResolution<OperationId>> {
        Self::check_rpc_deadline()?;
        let hex_str = prefix.hex();
        let res = match &self.pinned_project_id {
            Some(pid) => self
                .store
                .resolve_operation_prefix_for_project(&self.repo_id, pid, &hex_str)
                .await
                .map_err(|e| OpStoreError::Other(e.into()))?,
            None => self
                .store
                .resolve_operation_prefix(&self.repo_id, &hex_str)
                .await
                .map_err(|e| OpStoreError::Other(e.into()))?,
        };
        Ok(match res {
            IdPrefixResolution::NoMatch => PrefixResolution::NoMatch,
            IdPrefixResolution::SingleMatch(id) => {
                if id.len() != jj_server_common::OPERATION_ID_LENGTH {
                    return Err(OpStoreError::Other(
                        StoreError::Corruption(format!(
                            "stored operation prefix match has invalid length {} (expected {})",
                            id.len(),
                            jj_server_common::OPERATION_ID_LENGTH
                        ))
                        .into(),
                    ));
                }
                PrefixResolution::SingleMatch(OperationId::from_bytes(&id))
            }
            IdPrefixResolution::AmbiguousMatch => PrefixResolution::AmbiguousMatch,
        })
    }

    async fn gc(
        &self,
        _target_op_ids: &[OperationId],
        _keep_newer: SystemTime,
    ) -> OpStoreResult<()> {
        Ok(())
    }
}
