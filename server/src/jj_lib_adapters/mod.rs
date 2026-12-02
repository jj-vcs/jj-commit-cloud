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

//! Server-side `jj_lib` storage adapters (`ServerBackend`, `ServerOpStore`,
//! `ServerOpHeadsStore`, and `ServerIndexStore`) backed by [`CompositeStore`].
//!
//! # Authority and Crash-Safety Ordering
//! When `jj_lib` resolves divergent operation heads on jj-server, any synthesized
//! merged trees, commits, views, and operations are persisted through [`CompositeStore`]
//! (preserving write-before-publish ordering and bottom-up dependency validation) before
//! [`ServerOpHeadsStore::update_op_heads`] advances the operation head set.
//!
//! # Concurrency and Merge Invariants
//! [`ServerOpHeadsStore::with_expected_heads_for_project`] pins a validated head snapshot
//! and `project_id` and swaps it atomically via [`CompositeStore::compare_and_swap_op_heads_for_project`].
//! [`ServerIndex`] prunes `is_ancestor`, `heads`, and `common_ancestors` walks using commit
//! generation numbers, enforces per-walk and aggregate visit budgets, caches commit graph
//! nodes per request, and surfaces missing or malformed rows as [`StoreError::Corruption`].
//! [`ServerOpStore`] validates persisted digests, pins writes to `project_id`, enforces
//! [`OpWalkBudget`] on every operation read (including cache hits via [`with_op_walk_budget`]),
//! and keeps bounded decoded operation and view caches (16,384 operations and 1,024 views per
//! request by default, or tighter caller-supplied caps when cached across requests).
//!
//! # Cross-Process and RPC Boundaries
//! Executes in-process inside jj-server with zero loopback gRPC serialization.

#![allow(elided_lifetimes_in_paths)]

mod backend;
mod index;
mod op_heads;
mod op_store;
#[cfg(test)]
mod tests;

pub use backend::ServerBackend;
pub use index::{
    EmptyRevset, IndexWalkBudget, IndexWalkBudgetExceeded, IndexWalkLimits,
    MAX_ANCESTRY_WALK_COMMITS, MAX_RECONCILE_TOTAL_COMMIT_VISITS, ServerChangeIdIndex, ServerIndex,
    ServerIndexStore,
};
pub use op_heads::{ServerOpHeadsStore, ServerOpHeadsStoreNoLock};
pub use op_store::{
    MAX_OP_WALK_VISITED, OpWalkBudget, OpWalkCapExceeded, ServerOpStore, with_op_walk_budget,
};

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

use jj_lib::ref_name::WorkspaceName;
use jj_lib::submodule_store::SubmoduleStore;
use jj_lib::workspace_store::{WorkspaceStore, WorkspaceStoreError};

struct BoundedCache<K, V> {
    map: HashMap<K, V>,
    order: VecDeque<K>,
    capacity: usize,
}

impl<K: Eq + Hash + Clone, V> BoundedCache<K, V> {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity,
        }
    }

    fn get(&self, key: &K) -> Option<&V> {
        self.map.get(key)
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.capacity
    }

    fn insert(&mut self, key: K, value: V) {
        if self.capacity == 0 {
            return;
        }
        if let std::collections::hash_map::Entry::Occupied(mut occupied) =
            self.map.entry(key.clone())
        {
            occupied.insert(value);
            return;
        }
        if self.map.len() >= self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.map.remove(&oldest);
        }
        self.order.push_back(key.clone());
        self.map.insert(key, value);
    }
}

#[derive(Debug, Default)]
pub struct ServerSubmoduleStore;

impl SubmoduleStore for ServerSubmoduleStore {
    fn name(&self) -> &str {
        "server"
    }
}

/// No-op [`WorkspaceStore`] for server-side operations. The server never checks
/// out workspaces on disk, so there are no workspace paths to record.
#[derive(Debug, Default)]
pub struct ServerWorkspaceStore;

impl WorkspaceStore for ServerWorkspaceStore {
    fn name(&self) -> &str {
        "server"
    }

    fn add(
        &self,
        _workspace_name: &WorkspaceName,
        _path: &std::path::Path,
    ) -> Result<(), WorkspaceStoreError> {
        Ok(())
    }

    fn forget(&self, _workspace_names: &[&WorkspaceName]) -> Result<(), WorkspaceStoreError> {
        Ok(())
    }

    fn rename(
        &self,
        _old_name: &WorkspaceName,
        _new_name: &WorkspaceName,
    ) -> Result<(), WorkspaceStoreError> {
        Ok(())
    }

    fn get_workspace_path(
        &self,
        _workspace_name: &WorkspaceName,
    ) -> Result<Option<std::path::PathBuf>, WorkspaceStoreError> {
        Ok(None)
    }
}
