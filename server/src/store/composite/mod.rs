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

//! `CompositeStore` coordinator, namespace cache, and project/repository registration.
//!
//! # Authority and Crash-Safety Ordering
//! `CompositeStore` persists project and repository bindings in `MetadataStore` before
//! caching project IDs or permitting object, operation, or workspace mutations.
//!
//! # Concurrency and Merge Invariants
//! Cross-request namespace caches (`registered_projects`, `repo_projects`) are disabled by
//! default (`registered_projects_cache_capacity = 0`) and opt-in for single-replica setups
//! (`delete_repository` and `RepoNotFound`/mismatch errors evict `repo_projects`); a shared
//! semaphore bounds concurrent streaming memory usage.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{
    BlobStore, DEFAULT_STREAM_MEMORY_BUDGET_BYTES, MemoryBlobStore, MemoryMetadataStore,
    MetadataStore, StoreError, StoreResult,
};

mod objects;
mod ops;
mod workspace;

pub use ops::{apply_op_heads_mutation, op_heads_sets_equal};
pub(crate) use ops::{collect_non_root_op_parents, verify_optional_repo_project};
pub(crate) use workspace::check_workspace_cas_precondition;

#[derive(Clone, Debug)]
pub struct CompositeStoreConfig {
    /// Blobs with byte length `<= inline_blob_threshold` are stored inline in `MetadataStore`
    /// without an object-store roundtrip. `0` sends all non-empty blobs to `BlobStore`.
    pub inline_blob_threshold: usize,
    /// Enforce bottom-up dependency existence checks on tree, commit, operation, and op-head
    /// writes.
    pub validate_dependencies: bool,
    /// Capacity for the opt-in cross-request project/repository registration cache.
    /// Single-replica only: `0` (default) disables cross-request namespace caching and must
    /// stay `0` on multi-replica deployments so replicas never serve stale deleted or
    /// re-registered repository bindings.
    pub registered_projects_cache_capacity: usize,
}

impl Default for CompositeStoreConfig {
    fn default() -> Self {
        Self {
            inline_blob_threshold: 0,
            validate_dependencies: true,
            registered_projects_cache_capacity: 0,
        }
    }
}

const MAX_TREE_PAGE_SIZE: usize = 20_000;

pub(super) struct BoundedNamespaceCache<V> {
    map: HashMap<String, V>,
    order: VecDeque<String>,
    capacity: usize,
}

impl<V> BoundedNamespaceCache<V> {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    pub(super) fn contains(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }

    pub(super) fn get(&self, key: &str) -> Option<&V> {
        self.map.get(key)
    }

    pub(super) fn remove(&mut self, key: &str) -> Option<V> {
        let removed = self.map.remove(key)?;
        self.order.retain(|k| k != key);
        Some(removed)
    }

    pub(super) fn insert(&mut self, key: String, value: V) {
        if let Some(existing) = self.map.get_mut(&key) {
            *existing = value;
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

/// Coordinates `MetadataStore` and `BlobStore` operations with write-before-publish
/// crash safety and bottom-up dependency validation.
#[derive(Clone)]
pub struct CompositeStore {
    pub(super) metadata: Arc<dyn MetadataStore>,
    blobs: Arc<dyn BlobStore>,
    config: CompositeStoreConfig,
    registered_projects: Option<Arc<RwLock<BoundedNamespaceCache<()>>>>,
    repo_projects: Option<Arc<RwLock<BoundedNamespaceCache<String>>>>,
    stream_memory_budget: Arc<Semaphore>,
    stream_memory_budget_bytes: usize,
}

impl CompositeStore {
    pub fn new(metadata: Arc<dyn MetadataStore>, blobs: Arc<dyn BlobStore>) -> Self {
        Self::with_config(metadata, blobs, CompositeStoreConfig::default())
    }

    pub fn with_config(
        metadata: Arc<dyn MetadataStore>,
        blobs: Arc<dyn BlobStore>,
        config: CompositeStoreConfig,
    ) -> Self {
        let cache_cap = config.registered_projects_cache_capacity;
        let (registered_projects, repo_projects) = if cache_cap > 0 {
            (
                Some(Arc::new(RwLock::new(BoundedNamespaceCache::with_capacity(
                    cache_cap,
                )))),
                Some(Arc::new(RwLock::new(BoundedNamespaceCache::with_capacity(
                    cache_cap,
                )))),
            )
        } else {
            (None, None)
        };
        Self {
            metadata,
            blobs,
            config,
            registered_projects,
            repo_projects,
            stream_memory_budget: Arc::new(Semaphore::new(DEFAULT_STREAM_MEMORY_BUDGET_BYTES)),
            stream_memory_budget_bytes: DEFAULT_STREAM_MEMORY_BUDGET_BYTES,
        }
    }

    pub fn with_stream_memory_budget(mut self, budget_bytes: usize) -> Self {
        self.stream_memory_budget = Arc::new(Semaphore::new(budget_bytes));
        self.stream_memory_budget_bytes = budget_bytes;
        self
    }

    pub fn stream_memory_budget(&self) -> &Arc<Semaphore> {
        &self.stream_memory_budget
    }

    pub fn stream_memory_budget_bytes(&self) -> usize {
        self.stream_memory_budget_bytes
    }

    /// Maximum blob size accepted for uploads persisted through this store, if the configured
    /// `BlobStore` imposes a cap (for example the 256 MiB in-memory fallback cap on
    /// `MemoryBlobStore`).
    pub fn max_blob_size_bytes(&self) -> Option<u64> {
        let blob_cap = self.blobs.max_blob_size_bytes()?;
        let inline_cap = self
            .config
            .inline_blob_threshold
            .min(self.stream_memory_budget_bytes) as u64;
        Some(blob_cap.max(inline_cap))
    }

    pub fn try_acquire_stream_memory_permit(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let permits = u32::try_from(bytes).ok()?;
        self.stream_memory_budget
            .clone()
            .try_acquire_many_owned(permits)
            .ok()
    }

    pub fn in_memory() -> Self {
        Self::new(
            Arc::new(MemoryMetadataStore::new()),
            Arc::new(MemoryBlobStore::new()),
        )
    }

    #[cfg(test)]
    pub(crate) fn metadata(&self) -> &Arc<dyn MetadataStore> {
        &self.metadata
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn blobs(&self) -> &Arc<dyn BlobStore> {
        &self.blobs
    }

    /// Resolves the `project_id` bound to `repo_id` (consulting the opt-in cache when
    /// enabled), returning `StoreError::RepoNotFound` when `repo_id` has not been registered.
    pub async fn resolve_repo_project(&self, repo_id: &str, action: &str) -> StoreResult<String> {
        let (project_id, _) = self
            .resolve_repo_project_with_cache_status(repo_id, action)
            .await?;
        Ok(project_id)
    }

    pub(crate) async fn resolve_repo_project_with_cache_status(
        &self,
        repo_id: &str,
        action: &str,
    ) -> StoreResult<(String, bool)> {
        if let Some(cache) = &self.repo_projects
            && let Some(cached) = cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(repo_id)
                .cloned()
        {
            return Ok((cached, true));
        }
        let project_id = self
            .metadata
            .get_repo_project_id(repo_id)
            .await?
            .ok_or_else(|| StoreError::RepoNotFound {
                repo_id: repo_id.to_string(),
                action: action.to_string(),
            })?;
        if let Some(cache) = &self.repo_projects {
            cache
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(repo_id.to_string(), project_id.clone());
        }
        Ok((project_id, false))
    }

    pub(crate) async fn get_repo_project_id_uncached(
        &self,
        repo_id: &str,
    ) -> StoreResult<Option<String>> {
        let actual = self.metadata.get_repo_project_id(repo_id).await?;
        match &actual {
            None => self.evict_repo_project(repo_id),
            Some(actual_proj) => self.evict_repo_project_if_cached_differs(repo_id, actual_proj),
        }
        Ok(actual)
    }

    pub(crate) async fn resolve_project_namespace_uncached(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        if self.metadata.is_project_registered(namespace_id).await? {
            self.evict_repo_project_if_cached_differs(namespace_id, namespace_id);
            return Ok(namespace_id.to_string());
        }
        self.get_repo_project_id_uncached(namespace_id)
            .await?
            .ok_or_else(|| StoreError::RepoNotFound {
                repo_id: namespace_id.to_string(),
                action: action.to_string(),
            })
    }

    /// Resolves `namespace_id` for `BackendService` object operations: checks `Projects`
    /// first (`project_id`), then falls back to `Repositories(namespace_id).project_id` so
    /// repository-scoped callers (`jj-vfs`) can resolve shared project objects.
    pub async fn resolve_project_namespace(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        let (project_id, _) = self
            .resolve_project_namespace_with_cache_status(namespace_id, action)
            .await?;
        Ok(project_id)
    }

    pub(crate) async fn resolve_project_namespace_with_cache_status(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<(String, bool)> {
        if let Some(cache) = &self.registered_projects
            && cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains(namespace_id)
        {
            return Ok((namespace_id.to_string(), false));
        }
        if let Some(cache) = &self.repo_projects
            && let Some(cached) = cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(namespace_id)
                .cloned()
        {
            return Ok((cached, true));
        }
        if self.metadata.is_project_registered(namespace_id).await? {
            if let Some(cache) = &self.registered_projects {
                cache
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(namespace_id.to_string(), ());
            }
            return Ok((namespace_id.to_string(), false));
        }
        self.resolve_repo_project_with_cache_status(namespace_id, action)
            .await
    }

    pub async fn ensure_repo_registered(&self, repo_id: &str, action: &str) -> StoreResult<()> {
        let _ = self.resolve_repo_project(repo_id, action).await?;
        Ok(())
    }

    /// Evicts any cached `repo_id -> project_id` binding from the opt-in `repo_projects` cache.
    pub fn evict_repo_project(&self, repo_id: &str) {
        if let Some(cache) = &self.repo_projects {
            cache
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(repo_id);
        }
    }

    pub(crate) fn evict_repo_project_if_cached_matches(&self, repo_id: &str, expected: &str) {
        if let Some(cache) = &self.repo_projects {
            let mut guard = cache.write().unwrap_or_else(|e| e.into_inner());
            if guard.get(repo_id).map(String::as_str) == Some(expected) {
                guard.remove(repo_id);
            }
        }
    }

    pub(super) fn evict_repo_project_if_cached_differs(&self, repo_id: &str, actual: &str) {
        if let Some(cache) = &self.repo_projects {
            let mut guard = cache.write().unwrap_or_else(|e| e.into_inner());
            if guard
                .get(repo_id)
                .is_some_and(|cached| cached.as_str() != actual)
            {
                guard.remove(repo_id);
            }
        }
    }

    pub(super) fn evict_repo_project_on_error<T>(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
        res: &StoreResult<T>,
    ) {
        match res {
            Err(StoreError::RepoNotFound { .. }) => self.evict_repo_project(repo_id),
            Err(StoreError::FailedPrecondition(_)) => match expected_project_id {
                Some(expected) => self.evict_repo_project_if_cached_matches(repo_id, expected),
                None => self.evict_repo_project(repo_id),
            },
            _ => {}
        }
    }

    pub async fn verify_repo_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        action: &str,
    ) -> StoreResult<()> {
        let actual = self.metadata.get_repo_project_id(repo_id).await?;
        let res = verify_optional_repo_project(
            repo_id,
            actual.as_deref(),
            Some(expected_project_id),
            action,
        );
        match &actual {
            None => self.evict_repo_project(repo_id),
            Some(actual_proj) => self.evict_repo_project_if_cached_differs(repo_id, actual_proj),
        }
        res
    }

    pub async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        self.metadata.is_project_registered(project_id).await
    }

    pub async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
        self.metadata.register_project(project_id, name).await?;
        if let Some(cache) = &self.registered_projects {
            cache
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(project_id.to_string(), ());
        }
        Ok(())
    }

    pub async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: Option<&str>,
        name: Option<&str>,
    ) -> StoreResult<String> {
        let target_project = project_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(repo_id);
        let res = self
            .metadata
            .register_repo_in_project(repo_id, target_project, name)
            .await;
        let bound_project = match res {
            Ok(bound) => bound,
            Err(err) => {
                match &err {
                    StoreError::FailedPrecondition(_) => self.evict_repo_project(repo_id),
                    StoreError::RepoAlreadyExists(_) => {
                        self.evict_repo_project_if_cached_matches(repo_id, target_project);
                    }
                    _ => {}
                }
                return Err(err);
            }
        };
        if let Some(cache) = &self.registered_projects {
            cache
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(bound_project.clone(), ());
        }
        if let Some(cache) = &self.repo_projects {
            cache
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(repo_id.to_string(), bound_project.clone());
        }
        Ok(bound_project)
    }

    pub async fn register_repo(&self, repo_id: &str, name: Option<&str>) -> StoreResult<()> {
        self.register_repo_in_project(repo_id, None, name)
            .await
            .map(|_| ())
    }

    pub async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> StoreResult<bool> {
        let res = self
            .metadata
            .delete_repository(repo_id, expected_project_id)
            .await;
        match &res {
            Err(StoreError::InvalidArgument(_)) => {}
            Err(StoreError::FailedPrecondition(_)) => {
                if let Some(expected) = expected_project_id {
                    self.evict_repo_project_if_cached_matches(repo_id, expected);
                }
            }
            _ => self.evict_repo_project(repo_id),
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jj_server_common::op_store::{Operation, View};
    use jj_server_common::workspace::WorkspaceState;

    fn cached_store(meta: Arc<dyn MetadataStore>) -> CompositeStore {
        CompositeStore::with_config(
            meta,
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                registered_projects_cache_capacity: 16,
                ..Default::default()
            },
        )
    }

    fn sample_workspace(repo_id: &str, name: &str) -> WorkspaceState {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.to_string(),
            user: "alice@example.com".to_string(),
            workspace_name: name.to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    }

    #[tokio::test]
    async fn error_driven_eviction_removes_stale_cached_repo_project_on_not_found_and_mismatch() {
        let meta = Arc::new(MemoryMetadataStore::new());
        let store = cached_store(meta.clone());
        store.register_project("proj-a", None).await.unwrap();
        store.register_project("proj-b", None).await.unwrap();

        let view_id = vec![0x11; jj_server_common::VIEW_ID_LENGTH];
        let op_id = vec![0x22; jj_server_common::OPERATION_ID_LENGTH];
        let view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            ..Default::default()
        };
        let op = Operation {
            view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            ..Default::default()
        };
        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();

        // Direct `evict_repo_project` removes a cached entry.
        store
            .register_repo_in_project("repo-evict", Some("proj-a"), None)
            .await
            .unwrap();
        assert_eq!(
            store
                .resolve_repo_project("repo-evict", "check")
                .await
                .unwrap(),
            "proj-a"
        );
        meta.delete_repository("repo-evict", Some("proj-a"))
            .await
            .unwrap();
        // Before eviction, stale cache still serves "proj-a".
        assert_eq!(
            store
                .resolve_repo_project("repo-evict", "check")
                .await
                .unwrap(),
            "proj-a"
        );
        store.evict_repo_project("repo-evict");
        assert!(matches!(
            store.resolve_repo_project("repo-evict", "check").await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // 1. Cross-replica deletion (RepoNotFound): every metadata call that encounters
        // RepoNotFound evicts the stale cached `repo_projects` binding so subsequent lookups
        // immediately observe RepoNotFound.
        let repo_deleted = "repo-del";
        let seed_and_delete = |store: &CompositeStore, meta: &Arc<MemoryMetadataStore>| {
            let store = store.clone();
            let meta = Arc::clone(meta);
            async move {
                store
                    .register_repo_in_project(repo_deleted, Some("proj-a"), None)
                    .await
                    .unwrap();
                assert_eq!(
                    store
                        .resolve_repo_project(repo_deleted, "warm")
                        .await
                        .unwrap(),
                    "proj-a"
                );
                meta.delete_repository(repo_deleted, Some("proj-a"))
                    .await
                    .unwrap();
            }
        };

        // put_view -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store.put_view(repo_deleted, &view_id, &view).await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after put_view")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // put_operation -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store.put_operation(repo_deleted, &op_id, &op).await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after put_op")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // publish_operation -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store
                .publish_operation(
                    repo_deleted,
                    &view_id,
                    &view,
                    &op_id,
                    &op,
                    std::slice::from_ref(&root_op),
                )
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after publish")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // update_op_heads -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store
                .update_op_heads(repo_deleted, std::slice::from_ref(&root_op), &op_id)
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after update_heads")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // compare_and_swap_op_heads -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store
                .compare_and_swap_op_heads(repo_deleted, std::slice::from_ref(&root_op), &op_id)
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after cas_heads")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // get_op_heads -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store.get_op_heads(repo_deleted).await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after get_heads")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // get_repo_project_and_op_heads -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store.get_repo_project_and_op_heads(repo_deleted).await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after get_proj_and_heads")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // put_workspace -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store
                .put_workspace(&sample_workspace(repo_deleted, "ws-1"))
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after put_ws")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // get_workspace_with_project -> RepoNotFound -> evicts cache
        seed_and_delete(&store, &meta).await;
        assert!(matches!(
            store.get_workspace_with_project(repo_deleted, "ws-1").await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store
                .resolve_repo_project(repo_deleted, "after get_ws_with_proj")
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // 2. Cross-replica delete + re-register into proj-b (FailedPrecondition): each metadata
        // call that observes the project mismatch evicts the stale cached `proj-a` binding so the
        // next resolve refreshes to `proj-b`.
        let repo_rebound = "repo-rebound";
        let seed_and_rebind = |store: &CompositeStore, meta: &Arc<MemoryMetadataStore>| {
            let store = store.clone();
            let meta = Arc::clone(meta);
            async move {
                let _ = meta.delete_repository(repo_rebound, None).await;
                store.evict_repo_project(repo_rebound);
                store
                    .register_repo_in_project(repo_rebound, Some("proj-a"), None)
                    .await
                    .unwrap();
                assert_eq!(
                    store
                        .resolve_repo_project(repo_rebound, "warm")
                        .await
                        .unwrap(),
                    "proj-a"
                );
                meta.delete_repository(repo_rebound, Some("proj-a"))
                    .await
                    .unwrap();
                meta.register_repo_in_project(repo_rebound, "proj-b", None)
                    .await
                    .unwrap();
            }
        };

        // put_view -> FailedPrecondition -> evicts stale proj-a -> next resolve sees proj-b
        seed_and_rebind(&store, &meta).await;
        assert!(matches!(
            store.put_view(repo_rebound, &view_id, &view).await,
            Err(StoreError::FailedPrecondition(_))
        ));
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after put_view mismatch")
                .await
                .unwrap(),
            "proj-b"
        );

        // put_operation -> FailedPrecondition -> evicts stale proj-a
        seed_and_rebind(&store, &meta).await;
        assert!(matches!(
            store.put_operation(repo_rebound, &op_id, &op).await,
            Err(StoreError::FailedPrecondition(_))
        ));
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after put_op mismatch")
                .await
                .unwrap(),
            "proj-b"
        );

        // publish_operation -> FailedPrecondition -> evicts stale proj-a
        seed_and_rebind(&store, &meta).await;
        assert!(matches!(
            store
                .publish_operation(
                    repo_rebound,
                    &view_id,
                    &view,
                    &op_id,
                    &op,
                    std::slice::from_ref(&root_op),
                )
                .await,
            Err(StoreError::FailedPrecondition(_))
        ));
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after publish mismatch")
                .await
                .unwrap(),
            "proj-b"
        );

        // put_workspace -> FailedPrecondition -> evicts stale proj-a
        seed_and_rebind(&store, &meta).await;
        assert!(matches!(
            store
                .put_workspace(&sample_workspace(repo_rebound, "ws-1"))
                .await,
            Err(StoreError::FailedPrecondition(_))
        ));
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after put_ws mismatch")
                .await
                .unwrap(),
            "proj-b"
        );

        // get_workspace_with_project reads live proj-b atomically and evicts stale cached proj-a
        seed_and_rebind(&store, &meta).await;
        let (ws_live_proj, ws_opt) = store
            .get_workspace_with_project(repo_rebound, "ws-1")
            .await
            .unwrap();
        assert_eq!(ws_live_proj, "proj-b");
        assert!(ws_opt.is_none());
        assert_eq!(
            store
                .repo_projects
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .get(repo_rebound),
            None,
            "get_workspace_with_project must evict stale cached binding differing from live project"
        );
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after get_ws_with_proj rebind")
                .await
                .unwrap(),
            "proj-b"
        );

        // delete_repository with stale expected_project_id matching cached proj-a -> FailedPrecondition
        // -> evicts stale proj-a -> next resolve sees proj-b.
        seed_and_rebind(&store, &meta).await;
        assert!(matches!(
            store.delete_repository(repo_rebound, Some("proj-a")).await,
            Err(StoreError::FailedPrecondition(_))
        ));
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after delete mismatch")
                .await
                .unwrap(),
            "proj-b"
        );

        // register_repo_in_project with stale target_project matching cached proj-a ->
        // RepoAlreadyExists -> evicts stale proj-a so next resolve sees proj-b.
        seed_and_rebind(&store, &meta).await;
        assert!(matches!(
            store
                .register_repo_in_project(repo_rebound, Some("proj-a"), None)
                .await,
            Err(StoreError::RepoAlreadyExists(_))
        ));
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after register RepoAlreadyExists")
                .await
                .unwrap(),
            "proj-b"
        );

        // Bogus register_repo_in_project with a non-matching project must NOT evict a valid
        // cached entry (`repo_rebound -> proj-b`).
        assert!(matches!(
            store
                .register_repo_in_project(repo_rebound, Some("proj-bogus"), None)
                .await,
            Err(StoreError::RepoAlreadyExists(_))
        ));
        assert_eq!(
            store
                .repo_projects
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .get(repo_rebound)
                .map(String::as_str),
            Some("proj-b"),
            "non-matching RepoAlreadyExists must not evict valid cached project binding"
        );

        // verify_repo_project returning Ok(()) against actual proj-b must still evict a stale
        // cached proj-a binding.
        seed_and_rebind(&store, &meta).await;
        store
            .verify_repo_project(repo_rebound, "proj-b", "verify after rebind")
            .await
            .unwrap();
        assert_eq!(
            store
                .repo_projects
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .get(repo_rebound),
            None,
            "verify_repo_project must evict stale cached binding even on Ok(())"
        );
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after verify ok")
                .await
                .unwrap(),
            "proj-b"
        );

        // get_repo_project_and_op_heads returning live proj-b must also evict a stale cached
        // proj-a binding.
        seed_and_rebind(&store, &meta).await;
        let (live_proj, _) = store
            .get_repo_project_and_op_heads(repo_rebound)
            .await
            .unwrap();
        assert_eq!(live_proj, "proj-b");
        assert_eq!(
            store
                .repo_projects
                .as_ref()
                .unwrap()
                .read()
                .unwrap()
                .get(repo_rebound),
            None,
            "get_repo_project_and_op_heads must evict stale cached binding differing from live project"
        );
        assert_eq!(
            store
                .resolve_repo_project(repo_rebound, "after get_repo_project_and_op_heads")
                .await
                .unwrap(),
            "proj-b"
        );
    }

    #[tokio::test]
    async fn get_file_range_stream_with_size_preserves_none_at_or_past_eof() {
        use std::sync::Mutex;

        use bytes::Bytes;
        use tokio::sync::mpsc;

        use crate::store::BlobRecord;

        struct RecordingBlobStore {
            inner: Arc<MemoryBlobStore>,
            recorded_lengths: Mutex<Vec<(u64, Option<u64>)>>,
        }

        #[async_trait::async_trait]
        impl BlobStore for RecordingBlobStore {
            fn location_id(&self) -> &str {
                self.inner.location_id()
            }
            async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
                self.inner.put_blob(blob_id, data).await
            }
            async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
                self.inner.get_blob(blob_id).await
            }
            async fn get_blob_range_stream(
                self: Arc<Self>,
                record: BlobRecord,
                offset: u64,
                length: Option<u64>,
            ) -> StoreResult<Option<mpsc::Receiver<StoreResult<Bytes>>>> {
                self.recorded_lengths.lock().unwrap().push((offset, length));
                Arc::clone(&self.inner)
                    .get_blob_range_stream(record, offset, length)
                    .await
            }
        }

        let meta = Arc::new(MemoryMetadataStore::new());
        let blobs = Arc::new(RecordingBlobStore {
            inner: Arc::new(MemoryBlobStore::new()),
            recorded_lengths: Mutex::new(Vec::new()),
        });
        let store = CompositeStore::with_config(
            meta.clone(),
            blobs.clone(),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                ..Default::default()
            },
        );
        store.register_project("proj-eof", None).await.unwrap();
        let file_id = vec![0x42; jj_server_common::FILE_ID_LENGTH];
        let payload = b"0123456789abcdefghij";
        store
            .put_file("proj-eof", &file_id, Bytes::from_static(payload))
            .await
            .unwrap();

        // Strictly before EOF passes Some(len).
        let (total, rx) = store
            .get_file_range_stream_with_size("proj-eof", &file_id, 0, Some(10))
            .await
            .unwrap();
        assert_eq!(total, 20);
        assert!(rx.is_some());

        // Reaching exact EOF, exceeding EOF, or overflowing u64::MAX must pass `None` so backing
        // stores keep full-object CRC32C and oversized-blob corruption checks.
        for (offset, max_bytes) in [
            (0, Some(20)),
            (5, Some(15)),
            (5, Some(100)),
            (5, Some(u64::MAX)),
        ] {
            let (total, rx) = store
                .get_file_range_stream_with_size("proj-eof", &file_id, offset, max_bytes)
                .await
                .unwrap();
            assert_eq!(total, 20);
            let mut rx = rx.expect("non-empty tail must return a stream");
            let mut got = Vec::new();
            while let Some(chunk) = rx.recv().await {
                got.extend_from_slice(&chunk.unwrap());
            }
            assert_eq!(got, &payload[offset as usize..]);
        }

        // Empty range or offset >= total_size returns None without hitting BlobStore.
        let (total, rx) = store
            .get_file_range_stream_with_size("proj-eof", &file_id, 20, Some(10))
            .await
            .unwrap();
        assert_eq!(total, 20);
        assert!(rx.is_none());
        let (total, rx) = store
            .get_file_range_stream_with_size("proj-eof", &file_id, 5, Some(0))
            .await
            .unwrap();
        assert_eq!(total, 20);
        assert!(rx.is_none());

        assert_eq!(
            *blobs.recorded_lengths.lock().unwrap(),
            vec![(0, Some(10)), (0, None), (5, None), (5, None), (5, None),]
        );

        // Oversized backing blob is still detected as Corruption when explicit length hits or
        // exceeds EOF.
        let corrupt_id = vec![0x99; jj_server_common::FILE_ID_LENGTH];
        let mem_meta = Arc::new(MemoryMetadataStore::new());
        let mem_blobs = Arc::new(MemoryBlobStore::new());
        let corrupt_store = CompositeStore::with_config(
            mem_meta.clone(),
            mem_blobs.clone(),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                ..Default::default()
            },
        );
        corrupt_store
            .register_project("proj-over", None)
            .await
            .unwrap();
        mem_blobs
            .put_blob(&corrupt_id, Bytes::from(vec![b'x'; 30]))
            .await
            .unwrap();
        mem_meta
            .put_blob_record(
                "proj-over",
                &BlobRecord {
                    blob_id: corrupt_id.clone(),
                    content_size: 20,
                    inline_content: None,
                    primary_location: Some("memory://default".to_string()),
                    replicated_locations: vec!["memory://default".to_string()],
                },
            )
            .await
            .unwrap();

        for (offset, max_bytes) in [(0, Some(20)), (0, Some(25)), (5, Some(15)), (5, Some(100))] {
            let err = corrupt_store
                .get_file_range_stream_with_size("proj-over", &corrupt_id, offset, max_bytes)
                .await
                .unwrap_err();
            assert!(
                matches!(err, StoreError::Corruption(_)),
                "offset={offset} max_bytes={max_bytes:?} expected Corruption, got {err:?}"
            );
            assert_eq!(tonic::Status::from(err).code(), tonic::Code::DataLoss);
        }
    }
}
