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
//! default (`registered_projects_cache_capacity = 0`) and opt-in via bounded FIFO maps
//! (`delete_repository` evicts `repo_projects` when enabled); one `UploadBudget`, shared with
//! a blob store that buffers uploads, bounds `WriteFileStream` staging buffers, inline reads of
//! spilled files and that store's file uploads.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};

use tokio::sync::OwnedSemaphorePermit;

use super::{
    BlobStore, MemoryBlobStore, MemoryMetadataStore, MetadataLimits, MetadataStore, StoreError,
    StoreResult, UploadBudget,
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
    /// `0` (default) disables cross-request namespace caching so multi-replica servers
    /// never serve stale delete+re-register bindings.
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
    upload_budget: UploadBudget,
    metadata_limits: MetadataLimits,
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
        let upload_budget = blobs.upload_budget();
        Self {
            metadata,
            blobs,
            config,
            registered_projects,
            repo_projects,
            upload_budget,
            metadata_limits: MetadataLimits::default(),
        }
    }

    /// Sets the metadata limits, after checking them.
    pub fn with_metadata_limits(mut self, limits: MetadataLimits) -> StoreResult<Self> {
        limits.validate()?;
        self.metadata_limits = limits;
        Ok(self)
    }

    /// Sets the budget for upload data held in memory. The default is the blob store's
    /// [`BlobStore::upload_budget`].
    ///
    /// Fails with `InvalidArgument` if the blob store buffers file uploads in memory (it has no
    /// native `put_blob_from_file`) and `budget` is not the one it uses, because the server
    /// would then hold upload data against two budgets.
    pub fn with_upload_budget(mut self, budget: UploadBudget) -> StoreResult<Self> {
        if !self.blobs.has_native_file_upload()
            && !self.blobs.upload_budget().is_shared_with(&budget)
        {
            return Err(StoreError::InvalidArgument(
                "the upload budget must be the blob store's own, since that store buffers \
                 file uploads in memory"
                    .to_string(),
            ));
        }
        self.upload_budget = budget;
        Ok(self)
    }

    /// The budget for upload data held in memory: `WriteFileStream` staging buffers, inline
    /// reads of spilled files and, on a blob store without a native `put_blob_from_file`, the
    /// upload itself.
    #[must_use]
    pub fn upload_budget(&self) -> &UploadBudget {
        &self.upload_budget
    }

    /// Largest file `WriteFileStream` accepts: the upload cap, lowered to the upload budget
    /// when the blob store has no native `put_blob_from_file`. An upload above the budget
    /// never fits in memory, so it spills to disk, and such a store could not take it.
    #[must_use]
    pub fn max_upload_bytes(&self) -> u64 {
        let cap = self.metadata_limits.max_upload_bytes;
        if self.blobs.has_native_file_upload() {
            cap
        } else {
            cap.min(self.upload_budget.bytes())
        }
    }

    pub fn try_acquire_stream_memory_permit(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        self.upload_budget.try_acquire(bytes)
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
        if let Some(cache) = &self.repo_projects
            && let Some(cached) = cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(repo_id)
                .cloned()
        {
            return Ok(cached);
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
        Ok(project_id)
    }

    /// Resolves `namespace_id` for `BackendService` object operations: checks `Projects`
    /// first (`project_id`), then falls back to `Repositories(namespace_id).project_id` so
    /// repository-scoped callers (`jj-vfs`) can resolve shared project objects.
    pub async fn resolve_project_namespace(
        &self,
        namespace_id: &str,
        action: &str,
    ) -> StoreResult<String> {
        if let Some(cache) = &self.registered_projects
            && cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains(namespace_id)
        {
            return Ok(namespace_id.to_string());
        }
        if let Some(cache) = &self.repo_projects
            && let Some(cached) = cache
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(namespace_id)
                .cloned()
        {
            return Ok(cached);
        }
        if self.metadata.is_project_registered(namespace_id).await? {
            if let Some(cache) = &self.registered_projects {
                cache
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(namespace_id.to_string(), ());
            }
            return Ok(namespace_id.to_string());
        }
        self.resolve_repo_project(namespace_id, action).await
    }

    pub async fn ensure_repo_registered(&self, repo_id: &str, action: &str) -> StoreResult<()> {
        let _ = self.resolve_repo_project(repo_id, action).await?;
        Ok(())
    }

    pub async fn verify_repo_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        action: &str,
    ) -> StoreResult<()> {
        let actual = self.metadata.get_repo_project_id(repo_id).await?;
        verify_optional_repo_project(
            repo_id,
            actual.as_deref(),
            Some(expected_project_id),
            action,
        )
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
        let bound_project = self
            .metadata
            .register_repo_in_project(repo_id, target_project, name)
            .await?;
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
        if !matches!(
            res,
            Err(StoreError::FailedPrecondition(_) | StoreError::InvalidArgument(_))
        ) && let Some(cache) = &self.repo_projects
        {
            cache
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(repo_id);
        }
        res
    }
}
