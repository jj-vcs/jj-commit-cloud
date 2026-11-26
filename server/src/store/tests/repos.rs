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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;

use super::super::*;

/// Parameterized contract suite covering project/repository registration, namespace shadowing,
/// and atomic `get_repo_project_and_op_heads`.
pub(crate) async fn run_repo_metadata_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_a = format!("ct-proj-a-{}", &tag[..8]);
    let proj_b = format!("ct-proj-b-{}", &tag[..8]);
    let repo_a = format!("ct-repo-a-{}", &tag[..8]);
    let repo_b = format!("ct-repo-b-{}", &tag[..8]);
    let alias_a = format!("Contract Project A {}", &tag[..8]);
    let missing_repo = format!("ct-missing-{}", &tag[..8]);

    assert!(!meta.is_project_registered(&proj_a).await.unwrap());
    assert!(meta.get_repo_project_id(&repo_a).await.unwrap().is_none());
    assert!(matches!(
        meta.get_repo_project_and_op_heads(&missing_repo).await,
        Err(StoreError::RepoNotFound { .. })
    ));

    meta.register_project(&proj_a, Some(&format!("  {alias_a}  ")))
        .await
        .unwrap();
    assert!(meta.is_project_registered(&proj_a).await.unwrap());

    // Duplicate alias on a different project must fail with ProjectAlreadyExists.
    assert!(matches!(
        meta.register_project(&proj_b, Some(&alias_a)).await,
        Err(StoreError::ProjectAlreadyExists(_))
    ));

    // Register repo_a into proj_a and verify atomic project + initial root op head lookup.
    let bound = meta
        .register_repo_in_project(&repo_a, &proj_a, Some("  Repo A  "))
        .await
        .unwrap();
    assert_eq!(bound, proj_a);
    assert_eq!(
        meta.get_repo_project_id(&repo_a).await.unwrap().as_deref(),
        Some(proj_a.as_str())
    );
    let (atomic_proj, atomic_heads) = meta.get_repo_project_and_op_heads(&repo_a).await.unwrap();
    assert_eq!(atomic_proj, proj_a);
    assert_eq!(
        atomic_heads,
        vec![cc_common::ROOT_OPERATION_ID_BYTES.to_vec()]
    );

    // Rebinding repo_a to a different project must fail; shadowing project/repo IDs must fail.
    assert!(matches!(
        meta.register_repo_in_project(&repo_a, &proj_b, None).await,
        Err(StoreError::RepoAlreadyExists(_))
    ));
    assert!(matches!(
        meta.register_project(&repo_a, None).await,
        Err(StoreError::ProjectAlreadyExists(_))
    ));
    assert!(matches!(
        meta.register_repo_in_project(&repo_b, &repo_a, None).await,
        Err(StoreError::RepoAlreadyExists(_))
    ));
    assert!(matches!(
        meta.register_repo_in_project(&proj_a, &proj_b, None).await,
        Err(StoreError::RepoAlreadyExists(_))
    ));

    // Idempotent re-registration preserves existing op_heads.
    let op_id = vec![0x91; cc_common::OPERATION_ID_LENGTH];
    let op = Operation {
        view_id: cc_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![cc_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    meta.put_operation(&repo_a, &op_id, &op).await.unwrap();
    meta.update_op_heads(
        &repo_a,
        &[cc_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        &op_id,
    )
    .await
    .unwrap();
    meta.register_repo_in_project(&repo_a, &proj_a, Some("   "))
        .await
        .unwrap();
    let (after_proj, after_heads) = meta.get_repo_project_and_op_heads(&repo_a).await.unwrap();
    assert_eq!(after_proj, proj_a);
    assert_eq!(after_heads, vec![op_id]);
}

#[test]
fn test_bounded_namespace_cache_evicts_oldest_entries() {
    let mut cache = BoundedNamespaceCache::with_capacity(2);
    cache.insert("a".to_string(), 1);
    cache.insert("b".to_string(), 2);
    cache.insert("c".to_string(), 3);
    assert!(!cache.contains("a"));
    assert_eq!(cache.get("b"), Some(&2));
    assert_eq!(cache.get("c"), Some(&3));
}

struct NamespaceLookupCountingMeta {
    inner: MemoryMetadataStore,
    project_checks: AtomicUsize,
    repo_checks: AtomicUsize,
}

impl NamespaceLookupCountingMeta {
    fn new() -> Self {
        Self {
            inner: MemoryMetadataStore::new(),
            project_checks: AtomicUsize::new(0),
            repo_checks: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl MetadataStore for NamespaceLookupCountingMeta {
    fn backend_name(&self) -> &'static str {
        "counting-namespace-memory"
    }
    async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
        self.inner.register_project(project_id, name).await
    }
    async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
        self.project_checks.fetch_add(1, Ordering::SeqCst);
        self.inner.is_project_registered(project_id).await
    }
    async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
        self.repo_checks.fetch_add(1, Ordering::SeqCst);
        self.inner.get_repo_project_id(repo_id).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> StoreResult<(String, Vec<OpId>)> {
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }
    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> StoreResult<String> {
        self.inner
            .register_repo_in_project(repo_id, project_id, name)
            .await
    }
    async fn get_commit(&self, project_id: &str, commit_id: &[u8]) -> StoreResult<Option<Commit>> {
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> StoreResult<Option<u64>> {
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &Commit,
        generation: u64,
    ) -> StoreResult<()> {
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }
    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> StoreResult<Vec<CommitId>> {
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }
    async fn current_commit_watermark(&self, project_id: &str) -> StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(project_id).await
    }
    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> StoreResult<(Vec<CommitId>, Vec<u8>, bool)> {
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }
    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<CommitId>> {
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> StoreResult<Option<Vec<TreeEntry>>> {
        self.inner.get_tree(project_id, tree_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[TreeEntry],
    ) -> StoreResult<()> {
        self.inner.put_tree(project_id, tree_id, entries).await
    }
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(project_id, tree_ids).await
    }
    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> StoreResult<Option<String>> {
        self.inner.get_symlink(project_id, symlink_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> StoreResult<()> {
        self.inner.put_symlink(project_id, symlink_id, target).await
    }
    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> StoreResult<HashSet<Vec<u8>>> {
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }
    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> StoreResult<Option<BlobRecord>> {
        self.inner.get_blob_record(project_id, blob_id).await
    }
    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> StoreResult<HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }
    async fn get_global_blob_record(&self, blob_id: &[u8]) -> StoreResult<Option<BlobRecord>> {
        self.inner.get_global_blob_record(blob_id).await
    }
    async fn put_blob_record(&self, project_id: &str, record: &BlobRecord) -> StoreResult<()> {
        self.inner.put_blob_record(project_id, record).await
    }
    async fn add_blob_replica_location(&self, blob_id: &[u8], location: &str) -> StoreResult<()> {
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }
    async fn get_operation(&self, repo_id: &str, op_id: &[u8]) -> StoreResult<Option<Operation>> {
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        self.inner
            .resolve_operation_id_prefix(repo_id, min_id, max_id)
            .await
    }
    async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn get_op_heads(&self, repo_id: &str) -> StoreResult<Option<Vec<OpId>>> {
        self.inner.get_op_heads(repo_id).await
    }
    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<Vec<OpId>> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn publish_operation_atomic(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_ids: &[Vec<u8>],
    ) -> StoreResult<Vec<OpId>> {
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> StoreResult<()> {
        self.inner
            .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
            .await
    }
    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> StoreResult<Option<WorkspaceState>> {
        self.inner.get_workspace(repo_id, workspace_name).await
    }
    async fn put_workspace_cas(
        &self,
        workspace: &WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> StoreResult<()> {
        self.inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await
    }
    async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
        self.inner.list_workspaces(repo_id).await
    }
    async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
        self.inner.delete_workspace(repo_id, workspace_name).await
    }
}

#[tokio::test]
async fn test_registered_projects_cache_disabled_by_default_and_opt_in() {
    // Default config (`registered_projects_cache_capacity == 0`) hits MetadataStore on every lookup.
    assert_eq!(
        CompositeStoreConfig::default().registered_projects_cache_capacity,
        0
    );
    let meta_uncached = Arc::new(NamespaceLookupCountingMeta::new());
    let uncached = CompositeStore::new(meta_uncached.clone(), Arc::new(MemoryBlobStore::new()));
    uncached
        .register_repo_in_project("r1", Some("p1"), None)
        .await
        .unwrap();
    uncached
        .resolve_project_namespace("p1", "test")
        .await
        .unwrap();
    uncached
        .resolve_project_namespace("p1", "test")
        .await
        .unwrap();
    uncached.resolve_repo_project("r1", "test").await.unwrap();
    uncached.resolve_repo_project("r1", "test").await.unwrap();
    assert_eq!(meta_uncached.project_checks.load(Ordering::SeqCst), 2);
    assert_eq!(meta_uncached.repo_checks.load(Ordering::SeqCst), 2);

    // Opt-in cache (`registered_projects_cache_capacity > 0`) serves repeat lookups from cache.
    let meta_cached = Arc::new(NamespaceLookupCountingMeta::new());
    let cached = CompositeStore::with_config(
        meta_cached.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            registered_projects_cache_capacity: 16,
            ..Default::default()
        },
    );
    cached
        .register_repo_in_project("r1", Some("p1"), None)
        .await
        .unwrap();
    cached
        .resolve_project_namespace("p1", "test")
        .await
        .unwrap();
    cached.resolve_repo_project("r1", "test").await.unwrap();
    assert_eq!(meta_cached.project_checks.load(Ordering::SeqCst), 0);
    assert_eq!(meta_cached.repo_checks.load(Ordering::SeqCst), 0);
}
