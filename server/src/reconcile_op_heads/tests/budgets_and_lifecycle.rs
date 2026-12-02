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

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use jj_lib::op_store::{OpStore, OperationId};
use jj_lib::operation::Operation as JjOperation;
use jj_server_common::backend::Commit as ProtoCommit;
use jj_server_common::op_store::{
    Operation as ProtoOperation, RefTarget, RefTargetTerm, View as ProtoView,
};

use super::super::errors::{
    ReconcileError, is_transient_reconcile_error, is_transient_store_error,
    is_walk_budget_exceeded_in_repo_loader,
};
use super::super::{
    MARK_BOTH, MARK_LEFT, MARK_RIGHT, MAX_COMMIT_WALK_VISITED, MAX_DIVERGENT_OP_HEADS,
    all_active_both_inert, collect_exclusive_ops_and_common_ancestors, filter_maximal_op_heads,
    reconcile_repo_op_heads_proto, reconcile_repo_op_heads_with_budgets,
    reconcile_repo_op_heads_with_limits, reconcile_repo_op_heads_with_slots, repo_reconcile_mutex,
    requires_client_rewrite_resolution,
};
use super::{make_test_proto_commit, make_test_proto_op, new_commit_predecessors, put_view_and_op};
use crate::jj_lib_adapters::{
    IndexWalkLimits, MAX_OP_WALK_VISITED, OpWalkBudget, OpWalkCapExceeded, ServerIndex,
    ServerOpStore,
};
use crate::store::{
    CompositeStore, CompositeStoreConfig, MemoryBlobStore, MemoryMetadataStore, MetadataStore,
    StoreError,
};

struct FirstOpReadGate {
    entered_tx: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release_rx: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

struct CountingMetadataStore {
    inner: Arc<MemoryMetadataStore>,
    commit_reads: std::sync::atomic::AtomicUsize,
    first_op_read_gate: Option<Arc<FirstOpReadGate>>,
}

impl CountingMetadataStore {
    fn new(inner: Arc<MemoryMetadataStore>) -> Self {
        Self {
            inner,
            commit_reads: std::sync::atomic::AtomicUsize::new(0),
            first_op_read_gate: None,
        }
    }

    fn with_first_op_read_gate(
        inner: Arc<MemoryMetadataStore>,
        entered_tx: tokio::sync::oneshot::Sender<()>,
        release_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> Self {
        Self {
            inner,
            commit_reads: std::sync::atomic::AtomicUsize::new(0),
            first_op_read_gate: Some(Arc::new(FirstOpReadGate {
                entered_tx: std::sync::Mutex::new(Some(entered_tx)),
                release_rx: std::sync::Mutex::new(Some(release_rx)),
            })),
        }
    }

    fn commit_reads(&self) -> usize {
        self.commit_reads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl MetadataStore for CountingMetadataStore {
    fn backend_name(&self) -> &'static str {
        "counting-memory"
    }
    async fn register_project(
        &self,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<()> {
        self.inner.register_project(project_id, name).await
    }
    async fn is_project_registered(&self, project_id: &str) -> crate::store::StoreResult<bool> {
        self.inner.is_project_registered(project_id).await
    }
    async fn get_repo_project_id(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_repo_project_id(repo_id).await
    }
    async fn get_repo_project_and_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<(String, Vec<crate::store::OpId>)> {
        self.inner.get_repo_project_and_op_heads(repo_id).await
    }
    async fn register_repo_in_project(
        &self,
        repo_id: &str,
        project_id: &str,
        name: Option<&str>,
    ) -> crate::store::StoreResult<String> {
        self.inner
            .register_repo_in_project(repo_id, project_id, name)
            .await
    }
    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .delete_repository(repo_id, expected_project_id)
            .await
    }
    async fn get_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoCommit>> {
        self.commit_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_commit(project_id, commit_id).await
    }
    async fn get_commit_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<u64>> {
        self.inner
            .get_commit_generation(project_id, commit_id)
            .await
    }
    async fn get_commit_with_generation(
        &self,
        project_id: &str,
        commit_id: &[u8],
    ) -> crate::store::StoreResult<Option<(ProtoCommit, u64)>> {
        self.commit_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner
            .get_commit_with_generation(project_id, commit_id)
            .await
    }
    async fn put_commit(
        &self,
        project_id: &str,
        commit_id: &[u8],
        commit: &ProtoCommit,
        generation: u64,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_commit(project_id, commit_id, commit, generation)
            .await
    }
    async fn list_commit_ids(
        &self,
        project_id: &str,
        after_commit_id: Option<&[u8]>,
        limit: usize,
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .list_commit_ids(project_id, after_commit_id, limit)
            .await
    }
    async fn current_commit_watermark(
        &self,
        project_id: &str,
    ) -> crate::store::StoreResult<Vec<u8>> {
        self.inner.current_commit_watermark(project_id).await
    }
    async fn list_commit_ids_since(
        &self,
        project_id: &str,
        since_token: &[u8],
        limit: usize,
    ) -> crate::store::StoreResult<(Vec<crate::store::CommitId>, Vec<u8>, bool)> {
        self.inner
            .list_commit_ids_since(project_id, since_token, limit)
            .await
    }
    async fn resolve_commit_id_prefix(
        &self,
        project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::CommitId>> {
        self.inner
            .resolve_commit_id_prefix(project_id, min_id, max_id)
            .await
    }
    async fn get_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
    ) -> crate::store::StoreResult<Option<Vec<jj_server_common::backend::TreeEntry>>> {
        self.inner.get_tree(project_id, tree_id).await
    }
    async fn put_tree(
        &self,
        project_id: &str,
        tree_id: &[u8],
        entries: &[jj_server_common::backend::TreeEntry],
    ) -> crate::store::StoreResult<()> {
        self.inner.put_tree(project_id, tree_id, entries).await
    }
    async fn find_existing_trees(
        &self,
        project_id: &str,
        tree_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
        self.inner.find_existing_trees(project_id, tree_ids).await
    }
    async fn get_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
    ) -> crate::store::StoreResult<Option<String>> {
        self.inner.get_symlink(project_id, symlink_id).await
    }
    async fn put_symlink(
        &self,
        project_id: &str,
        symlink_id: &[u8],
        target: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_symlink(project_id, symlink_id, target).await
    }
    async fn find_existing_symlinks(
        &self,
        project_id: &str,
        symlink_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<HashSet<Vec<u8>>> {
        self.inner
            .find_existing_symlinks(project_id, symlink_ids)
            .await
    }
    async fn get_blob_record(
        &self,
        project_id: &str,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_blob_record(project_id, blob_id).await
    }
    async fn get_blob_sizes_batch(
        &self,
        project_id: &str,
        blob_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<HashMap<Vec<u8>, u64>> {
        self.inner.get_blob_sizes_batch(project_id, blob_ids).await
    }
    async fn get_global_blob_record(
        &self,
        blob_id: &[u8],
    ) -> crate::store::StoreResult<Option<crate::store::BlobRecord>> {
        self.inner.get_global_blob_record(blob_id).await
    }
    async fn put_blob_record(
        &self,
        project_id: &str,
        record: &crate::store::BlobRecord,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_blob_record(project_id, record).await
    }
    async fn add_blob_replica_location(
        &self,
        blob_id: &[u8],
        location: &str,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .add_blob_replica_location(blob_id, location)
            .await
    }
    async fn get_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoOperation>> {
        if let Some(gate) = &self.first_op_read_gate {
            let maybe_gate = {
                let mut tx = gate.entered_tx.lock().unwrap();
                let mut rx = gate.release_rx.lock().unwrap();
                tx.take().zip(rx.take())
            };
            if let Some((entered_tx, release_rx)) = maybe_gate {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
            }
        }
        self.inner.get_operation(repo_id, op_id).await
    }
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoOperation>> {
        if let Some(gate) = &self.first_op_read_gate {
            let maybe_gate = {
                let mut tx = gate.entered_tx.lock().unwrap();
                let mut rx = gate.release_rx.lock().unwrap();
                tx.take().zip(rx.take())
            };
            if let Some((entered_tx, release_rx)) = maybe_gate {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
            }
        }
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(
        &self,
        repo_id: &str,
        op_id: &[u8],
        op: &ProtoOperation,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &ProtoOperation,
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_operation_for_project(
                repo_id,
                expected_project_id,
                op_id,
                op,
                require_dependencies_exist,
            )
            .await
    }
    async fn resolve_operation_id_prefix(
        &self,
        repo_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix(repo_id, min_id, max_id)
            .await
    }
    async fn resolve_operation_id_prefix_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        min_id: &[u8],
        max_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }
    async fn get_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoView>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<Option<ProtoView>> {
        self.inner
            .get_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn has_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .has_view_for_project(repo_id, expected_project_id, view_id)
            .await
    }
    async fn put_view(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &ProtoView,
    ) -> crate::store::StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &ProtoView,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_view_for_project(repo_id, expected_project_id, view_id, view)
            .await
    }
    async fn get_op_heads(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Option<Vec<crate::store::OpId>>> {
        self.inner.get_op_heads(repo_id).await
    }
    async fn update_op_heads(
        &self,
        repo_id: &str,
        old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner.update_op_heads(repo_id, old_ids, new_id).await
    }
    async fn update_op_heads_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        old_head_ids: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .update_op_heads_for_project(
                repo_id,
                expected_project_id,
                old_head_ids,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn publish_operation_atomic(
        &self,
        repo_id: &str,
        view_id: &[u8],
        view: &ProtoView,
        op_id: &[u8],
        op: &ProtoOperation,
        old_ids: &[Vec<u8>],
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }
    #[allow(clippy::too_many_arguments)]
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &ProtoView,
        op_id: &[u8],
        op: &ProtoOperation,
        old_op_head_ids: &[Vec<u8>],
        require_dependencies_exist: bool,
    ) -> crate::store::StoreResult<Vec<crate::store::OpId>> {
        self.inner
            .publish_operation_for_project(
                repo_id,
                expected_project_id,
                view_id,
                view,
                op_id,
                op,
                old_op_head_ids,
                require_dependencies_exist,
            )
            .await
    }
    async fn compare_and_swap_op_heads(
        &self,
        repo_id: &str,
        expected_old_ids: &[Vec<u8>],
        new_id: &[u8],
    ) -> crate::store::StoreResult<()> {
        self.inner
            .compare_and_swap_op_heads(repo_id, expected_old_ids, new_id)
            .await
    }
    async fn update_op_heads_cas_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        expected_exact_heads: &[Vec<u8>],
        new_head_id: &[u8],
        require_op_exists: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .update_op_heads_cas_for_project(
                repo_id,
                expected_project_id,
                expected_exact_heads,
                new_head_id,
                require_op_exists,
            )
            .await
    }
    async fn get_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<Option<jj_server_common::workspace::WorkspaceState>> {
        self.inner.get_workspace(repo_id, workspace_name).await
    }
    async fn get_repo_project_and_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<
        Option<(String, Option<jj_server_common::workspace::WorkspaceState>)>,
    > {
        self.inner
            .get_repo_project_and_workspace(repo_id, workspace_name)
            .await
    }
    async fn put_workspace_cas(
        &self,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas(workspace, expected_operation_id)
            .await
    }
    async fn put_workspace_cas_for_project(
        &self,
        expected_project_id: &str,
        workspace: &jj_server_common::workspace::WorkspaceState,
        expected_operation_id: Option<&[u8]>,
        require_operation_exists: bool,
    ) -> crate::store::StoreResult<()> {
        self.inner
            .put_workspace_cas_for_project(
                expected_project_id,
                workspace,
                expected_operation_id,
                require_operation_exists,
            )
            .await
    }
    async fn list_workspaces(
        &self,
        repo_id: &str,
    ) -> crate::store::StoreResult<Vec<jj_server_common::workspace::WorkspaceState>> {
        self.inner.list_workspaces(repo_id).await
    }
    async fn list_workspaces_page_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        after_workspace_name: Option<&str>,
        limit: usize,
        max_bytes: Option<usize>,
    ) -> crate::store::StoreResult<(Vec<jj_server_common::workspace::WorkspaceState>, bool)> {
        self.inner
            .list_workspaces_page_for_project(
                repo_id,
                expected_project_id,
                after_workspace_name,
                limit,
                max_bytes,
            )
            .await
    }
    async fn delete_workspace(
        &self,
        repo_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner.delete_workspace(repo_id, workspace_name).await
    }
    async fn delete_workspace_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        workspace_name: &str,
    ) -> crate::store::StoreResult<bool> {
        self.inner
            .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
            .await
    }
}

#[tokio::test]
async fn test_reconcile_prioritizes_newly_added_heads_over_many_unchanged_heads() {
    let inner = Arc::new(MemoryMetadataStore::new());
    let repo_id = "repo-many-unchanged-heads";
    let project_id = "proj-muh";
    let setup_store = CompositeStore::new(inner.clone(), Arc::new(MemoryBlobStore::new()));
    setup_store
        .register_repo_in_project(repo_id, Some(project_id), None)
        .await
        .unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let c_a0 = vec![0xa0; 20];
    let c_a1 = vec![0xa1; 20];
    let c_b0 = vec![0xb0; 20];
    let c_b1 = vec![0xb1; 20];
    for (cid, parent) in [
        (&c_a0, jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()),
        (&c_a1, c_a0.clone()),
        (&c_b0, jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()),
        (&c_b1, c_b0.clone()),
    ] {
        setup_store
            .put_commit(
                project_id,
                cid,
                &make_test_proto_commit(cid, cid[0], parent),
            )
            .await
            .unwrap();
    }

    // Populate more unrelated unchanged heads than MAX_COMMIT_WALK_VISITED so seeding
    // unchanged heads into `collect_exclusive_commits` would exhaust the walk cap.
    let num_unrelated = MAX_COMMIT_WALK_VISITED + 64;
    let mut unrelated_heads = Vec::with_capacity(num_unrelated);
    for i in 0..num_unrelated {
        let mut cid = vec![0u8; 20];
        cid[0] = 0x55;
        cid[16..20].copy_from_slice(&(i as u32).to_be_bytes());
        inner
            .put_commit(
                project_id,
                &cid,
                &make_test_proto_commit(
                    &cid,
                    0x55,
                    jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                ),
                1,
            )
            .await
            .unwrap();
        unrelated_heads.push(cid);
    }

    let mut base_heads = unrelated_heads.clone();
    base_heads.push(c_a0.clone());
    base_heads.push(c_b0.clone());
    let base_op_id = put_view_and_op(
        &setup_store,
        repo_id,
        base_heads,
        vec![root_op.clone()],
        "base",
        vec![],
    )
    .await;

    let mut heads_a = unrelated_heads.clone();
    heads_a.push(c_a1.clone());
    heads_a.push(c_b0.clone());
    let op_a_id = put_view_and_op(
        &setup_store,
        repo_id,
        heads_a,
        vec![base_op_id.clone()],
        "advance a",
        new_commit_predecessors(c_a1.clone()),
    )
    .await;

    let mut heads_b = unrelated_heads;
    heads_b.push(c_a0.clone());
    heads_b.push(c_b1.clone());
    let op_b_id = put_view_and_op(
        &setup_store,
        repo_id,
        heads_b,
        vec![base_op_id],
        "advance b",
        new_commit_predecessors(c_b1.clone()),
    )
    .await;

    setup_store
        .update_op_heads(repo_id, &[root_op], &op_a_id)
        .await
        .unwrap();
    setup_store
        .update_op_heads(repo_id, &[], &op_b_id)
        .await
        .unwrap();

    let counting_meta = Arc::new(CountingMetadataStore::new(inner));
    let counting_store = Arc::new(CompositeStore::new(
        counting_meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::new(
        counting_store.clone(),
        repo_id.to_string(),
    ));
    let index = ServerIndex::new(counting_store.clone(), repo_id.to_string());
    let needs_client = requires_client_rewrite_resolution(
        &counting_store,
        repo_id,
        project_id,
        &op_store,
        &index,
        &[op_a_id, op_b_id],
        MAX_OP_WALK_VISITED,
    )
    .await
    .unwrap();
    assert!(
        !needs_client,
        "normal advancement with >MAX_COMMIT_WALK_VISITED unchanged heads must not trigger client resolution"
    );
    // `collect_exclusive_commits` seeds only `wanted_heads \ unwanted_heads` and probes
    // `unwanted_heads \ wanted_heads` before unchanged heads, so precheck reads strictly
    // the 4 changed commits (c_a0, c_a1, c_b0, c_b1) and never touches the 4,160 unchanged
    // heads.
    assert_eq!(
        counting_meta.commit_reads(),
        4,
        "requires_client_rewrite_resolution should only fetch newly added heads and their parents, never the {num_unrelated} unchanged heads",
    );

    let resp = reconcile_repo_op_heads_proto(counting_store.clone(), repo_id)
        .await
        .unwrap();
    assert!(
        !resp.client_resolution_required && !resp.op_head.is_empty(),
        "normal advancement with >MAX_COMMIT_WALK_VISITED unchanged heads must reconcile cleanly, got {resp:?}"
    );
    let merged_op = counting_store
        .get_operation(repo_id, &resp.op_head)
        .await
        .unwrap()
        .unwrap();
    let merged_view = counting_store
        .get_view(repo_id, &merged_op.view_id)
        .await
        .unwrap()
        .unwrap();
    let merged_heads: HashSet<Vec<u8>> = merged_view.head_ids.into_iter().collect();
    assert_eq!(merged_heads.len(), num_unrelated + 2);
    assert!(merged_heads.contains(&c_a1));
    assert!(merged_heads.contains(&c_b1));
    assert!(!merged_heads.contains(&c_a0));
    assert!(!merged_heads.contains(&c_b0));
}

#[tokio::test]
async fn test_reconcile_prunes_interior_ancestor_ref_when_descendant_head_is_unchanged() {
    for (use_wc, swap_order) in [(false, false), (false, true), (true, false), (true, true)] {
        let store = Arc::new(CompositeStore::in_memory());
        let repo_id = format!("repo-unchanged-interior-wc-{use_wc}-swap-{swap_order}");
        let project_id = "proj-ui";
        store
            .register_repo_in_project(&repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let c0 = vec![0x90; 20];
        let c1 = vec![0x91; 20];
        let c_side = vec![0x92; 20];
        for (cid, parent) in [
            (&c0, jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()),
            (&c1, c0.clone()),
            (&c_side, jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()),
        ] {
            store
                .put_commit(
                    project_id,
                    cid,
                    &make_test_proto_commit(cid, cid[0], parent),
                )
                .await
                .unwrap();
        }

        let base_op_id = put_view_and_op(
            &store,
            &repo_id,
            vec![c1.clone()],
            vec![root_op.clone()],
            "base c1",
            vec![
                jj_server_common::op_store::CommitPredecessors {
                    commit_id: c0.clone(),
                    predecessor_ids: vec![],
                },
                jj_server_common::op_store::CommitPredecessors {
                    commit_id: c1.clone(),
                    predecessor_ids: vec![],
                },
            ],
        )
        .await;

        let op_a_id = put_view_and_op(
            &store,
            &repo_id,
            vec![c1.clone(), c_side.clone()],
            vec![base_op_id.clone()],
            "add c_side",
            new_commit_predecessors(c_side.clone()),
        )
        .await;

        let mut wc_commit_ids = HashMap::new();
        let mut local_bookmarks = HashMap::new();
        if use_wc {
            wc_commit_ids.insert("ws1".to_string(), c0.clone());
        } else {
            local_bookmarks.insert(
                "release".to_string(),
                RefTarget {
                    removes: vec![],
                    adds: vec![RefTargetTerm {
                        commit_id: c0.clone(),
                    }],
                },
            );
        }
        let view_b = ProtoView {
            head_ids: vec![c1.clone()],
            wc_commit_ids,
            local_bookmarks,
            remote_bookmarks: HashMap::new(),
        };
        let view_b_id = crate::hash_utils::hash_view(&view_b).unwrap();
        store.put_view(&repo_id, &view_b_id, &view_b).await.unwrap();
        let op_b = make_test_proto_op(view_b_id, vec![base_op_id], "ref interior c0");
        let op_b_id = crate::hash_utils::hash_operation(&op_b).unwrap();
        store
            .put_operation(&repo_id, &op_b_id, &op_b)
            .await
            .unwrap();

        let (first, second) = if swap_order {
            (op_b_id, op_a_id)
        } else {
            (op_a_id, op_b_id)
        };
        store
            .update_op_heads(&repo_id, &[root_op], &first)
            .await
            .unwrap();
        store.update_op_heads(&repo_id, &[], &second).await.unwrap();

        let resp = reconcile_repo_op_heads_proto(store.clone(), &repo_id)
            .await
            .unwrap();
        assert!(
            !resp.client_resolution_required && !resp.op_head.is_empty(),
            "expected server reconciliation (use_wc={use_wc}, swap={swap_order}), got {resp:?}"
        );
        let merged_op = store
            .get_operation(&repo_id, &resp.op_head)
            .await
            .unwrap()
            .unwrap();
        let merged_view = store
            .get_view(&repo_id, &merged_op.view_id)
            .await
            .unwrap()
            .unwrap();
        let head_set: HashSet<Vec<u8>> = merged_view.head_ids.iter().cloned().collect();
        assert_eq!(
            head_set,
            HashSet::from([c1, c_side]),
            "merged View.head_ids must exclude interior ancestor c0 (use_wc={use_wc}, swap={swap_order})"
        );
        if use_wc {
            assert_eq!(merged_view.wc_commit_ids.get("ws1"), Some(&c0));
        } else {
            let release_target = merged_view.local_bookmarks.get("release").unwrap();
            assert_eq!(release_target.adds.len(), 1);
            assert_eq!(release_target.adds[0].commit_id, c0);
        }
    }
}

#[tokio::test]
async fn test_reconcile_fails_closed_above_divergent_op_head_cap() {
    let store = Arc::new(CompositeStore::in_memory());
    let repo_id = "repo-op-head-cap";
    store.register_repo(repo_id, None).await.unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let mut head_ids = Vec::with_capacity(MAX_DIVERGENT_OP_HEADS + 1);
    for i in 0..=MAX_DIVERGENT_OP_HEADS {
        let mut cid = vec![0u8; 20];
        cid[0] = 0xc0;
        cid[16..20].copy_from_slice(&(i as u32).to_be_bytes());
        store
            .put_commit(
                repo_id,
                &cid,
                &make_test_proto_commit(
                    &cid,
                    0xc0,
                    jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                ),
            )
            .await
            .unwrap();
        let op_id = put_view_and_op(
            &store,
            repo_id,
            vec![cid.clone()],
            vec![root_op.clone()],
            &format!("divergent-{i}"),
            new_commit_predecessors(cid),
        )
        .await;
        if i == 0 {
            store
                .update_op_heads(repo_id, std::slice::from_ref(&root_op), &op_id)
                .await
                .unwrap();
        } else {
            store.update_op_heads(repo_id, &[], &op_id).await.unwrap();
        }
        head_ids.push(op_id);
    }

    let resp = reconcile_repo_op_heads_proto(store.clone(), repo_id)
        .await
        .unwrap();
    assert!(
        resp.client_resolution_required,
        "exceeding MAX_DIVERGENT_OP_HEADS must fail closed to client resolution"
    );
    assert!(resp.op_head.is_empty());
    assert_eq!(
        HashSet::<Vec<u8>>::from_iter(resp.current_op_head_ids),
        HashSet::from_iter(head_ids.iter().cloned())
    );
    assert_eq!(
        store.get_op_heads(repo_id).await.unwrap().len(),
        MAX_DIVERGENT_OP_HEADS + 1
    );
}

#[tokio::test]
async fn test_reconcile_commit_walk_budget_exceeded_defers_and_missing_commit_errors() {
    // Abandoning a chain deeper than MAX_COMMIT_WALK_VISITED exceeds
    // `collect_exclusive_commits` budget and fails closed to client resolution.
    {
        let inner = Arc::new(MemoryMetadataStore::new());
        let store = Arc::new(CompositeStore::with_config(
            inner.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        ));
        let repo_id = "repo-walk-budget-exceeded";
        let project_id = "proj-wbe";
        store
            .register_repo_in_project(repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let mut prev = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        for i in 0..(MAX_COMMIT_WALK_VISITED + 8) {
            let mut cid = vec![0u8; 20];
            cid[0] = 0x77;
            cid[16..20].copy_from_slice(&(i as u32).to_be_bytes());
            inner
                .put_commit(
                    project_id,
                    &cid,
                    &make_test_proto_commit(&cid, 0x77, prev),
                    (i as u64) + 1,
                )
                .await
                .unwrap();
            prev = cid;
        }
        let c_deep = prev;
        let c_side = vec![0x78; 20];
        store
            .put_commit(
                project_id,
                &c_side,
                &make_test_proto_commit(
                    &c_side,
                    0x78,
                    jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                ),
            )
            .await
            .unwrap();

        let base_op = put_view_and_op(
            &store,
            repo_id,
            vec![c_deep.clone()],
            vec![root_op.clone()],
            "base deep chain",
            vec![],
        )
        .await;
        // Branch A abandons the deep chain; Branch B adds sibling `c_side`.
        let op_a = put_view_and_op(
            &store,
            repo_id,
            vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            vec![base_op.clone()],
            "abandon deep chain",
            vec![],
        )
        .await;
        let op_b = put_view_and_op(
            &store,
            repo_id,
            vec![c_deep, c_side.clone()],
            vec![base_op],
            "add side",
            new_commit_predecessors(c_side),
        )
        .await;

        store
            .update_op_heads(repo_id, &[root_op], &op_a)
            .await
            .unwrap();
        store.update_op_heads(repo_id, &[], &op_b).await.unwrap();

        let resp = reconcile_repo_op_heads_proto(store.clone(), repo_id)
            .await
            .unwrap();
        assert!(
            resp.client_resolution_required,
            "exceeding MAX_COMMIT_WALK_VISITED must defer to client"
        );
        assert!(resp.op_head.is_empty());
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(store.get_op_heads(repo_id).await.unwrap()),
            HashSet::from([op_a, op_b])
        );
    }

    // Missing parent commit referenced by a divergent head surfaces typed DATA_LOSS
    // without mutating op heads.
    {
        let inner = Arc::new(MemoryMetadataStore::new());
        let store = Arc::new(CompositeStore::with_config(
            inner.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        ));
        let repo_id = "repo-missing-commit-index";
        let project_id = "proj-mci";
        store
            .register_repo_in_project(repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let c_missing = vec![0xd0; 20];
        let c_a = vec![0xd1; 20];
        let c_b = vec![0xd2; 20];
        inner
            .put_commit(
                project_id,
                &c_a,
                &make_test_proto_commit(&c_a, 0xd1, c_missing),
                2,
            )
            .await
            .unwrap();
        inner
            .put_commit(
                project_id,
                &c_b,
                &make_test_proto_commit(
                    &c_b,
                    0xd2,
                    jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                ),
                1,
            )
            .await
            .unwrap();

        let op_a = put_view_and_op(
            &store,
            repo_id,
            vec![c_a.clone()],
            vec![root_op.clone()],
            "add c_a",
            new_commit_predecessors(c_a),
        )
        .await;
        let op_b = put_view_and_op(
            &store,
            repo_id,
            vec![c_b.clone()],
            vec![root_op.clone()],
            "add c_b",
            new_commit_predecessors(c_b),
        )
        .await;

        store
            .update_op_heads(repo_id, &[root_op], &op_a)
            .await
            .unwrap();
        store.update_op_heads(repo_id, &[], &op_b).await.unwrap();

        let err = reconcile_repo_op_heads_proto(store.clone(), repo_id)
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            tonic::Code::DataLoss,
            "missing commit in commit graph must preserve Code::DataLoss, got {err:?}"
        );
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(store.get_op_heads(repo_id).await.unwrap()),
            HashSet::from([op_a, op_b])
        );
    }
}
#[tokio::test]
async fn test_reconcile_enforces_per_walk_and_aggregate_index_visit_budgets() {
    // Precheck passes with zero index walks, while `RepoLoader::load_at_head`
    // invokes `ServerIndex::heads` over a deep independent branch and hits `max_walk_commits`.
    {
        let inner = Arc::new(MemoryMetadataStore::new());
        let store = Arc::new(CompositeStore::with_config(
            inner.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        ));
        let repo_id = "repo-load-at-head-budget";
        let project_id = "proj-lahb";
        store
            .register_repo_in_project(repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

        let c_a = vec![0xe1; 20];
        inner
            .put_commit(
                project_id,
                &c_a,
                &make_test_proto_commit(&c_a, 0xe1, root_commit.clone()),
                1,
            )
            .await
            .unwrap();

        let mut prev = root_commit.clone();
        let mut branch_b_commits = Vec::new();
        for step in 0..6u8 {
            let mut cid = vec![0xe2; 20];
            cid[19] = step;
            inner
                .put_commit(
                    project_id,
                    &cid,
                    &make_test_proto_commit(&cid, 0xe2, prev),
                    u64::from(step) + 1,
                )
                .await
                .unwrap();
            prev = cid.clone();
            branch_b_commits.push(cid);
        }
        let c_b_tip = prev;

        let op_a = put_view_and_op(
            &store,
            repo_id,
            vec![c_a.clone()],
            vec![root_op.clone()],
            "branch A adds c_a",
            new_commit_predecessors(c_a.clone()),
        )
        .await;
        let op_b = put_view_and_op(
            &store,
            repo_id,
            vec![c_b_tip.clone()],
            vec![root_op.clone()],
            "branch B adds deep chain",
            branch_b_commits
                .into_iter()
                .map(|cid| jj_server_common::op_store::CommitPredecessors {
                    commit_id: cid,
                    predecessor_ids: Vec::new(),
                })
                .collect(),
        )
        .await;

        store
            .update_op_heads(repo_id, &[root_op], &op_a)
            .await
            .unwrap();
        store.update_op_heads(repo_id, &[], &op_b).await.unwrap();

        // Tight per-walk limit trips inside `RepoLoader::load_at_head(None)` and fails closed
        // without mutating stored op heads.
        let deferred = reconcile_repo_op_heads_with_limits(
            store.clone(),
            repo_id,
            IndexWalkLimits {
                max_walk_commits: 3,
                max_total_walk_visits: 100,
            },
        )
        .await
        .unwrap();
        assert!(
            deferred.client_resolution_required,
            "exceeding per-walk ServerIndex budget in load_at_head must defer to client"
        );
        assert!(deferred.op_head.is_empty());
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(deferred.current_op_head_ids),
            HashSet::from([op_a.clone(), op_b.clone()])
        );
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(store.get_op_heads(repo_id).await.unwrap()),
            HashSet::from([op_a, op_b])
        );

        // Raising per-walk limit allows the same heads to reconcile.
        let ok = reconcile_repo_op_heads_with_limits(
            store.clone(),
            repo_id,
            IndexWalkLimits {
                max_walk_commits: 16,
                max_total_walk_visits: 100,
            },
        )
        .await
        .unwrap();
        assert!(
            !ok.client_resolution_required && !ok.op_head.is_empty(),
            "expected reconciliation to succeed within ample per-walk budget, got {ok:?}"
        );
        let merged_op = store
            .get_operation(repo_id, &ok.op_head)
            .await
            .unwrap()
            .unwrap();
        let merged_view = store
            .get_view(repo_id, &merged_op.view_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
            HashSet::from([c_a, c_b_tip])
        );
    }

    // Tight aggregate visit cap fails closed even when every single walk is under
    // `max_walk_commits`, and raising `max_total_walk_visits` allows clean reconciliation.
    {
        let inner = Arc::new(MemoryMetadataStore::new());
        let store = Arc::new(CompositeStore::with_config(
            inner.clone(),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        ));
        let repo_id = "repo-aggregate-visit-budget";
        let project_id = "proj-avb";
        store
            .register_repo_in_project(repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        let c_a0 = vec![0xf1; 20];
        let c_b0 = vec![0xf2; 20];
        for (cid, tag) in [(&c_a0, 0xf1u8), (&c_b0, 0xf2u8)] {
            inner
                .put_commit(
                    project_id,
                    cid,
                    &make_test_proto_commit(cid, tag, root_commit.clone()),
                    1,
                )
                .await
                .unwrap();
        }
        let base_op = put_view_and_op(
            &store,
            repo_id,
            vec![c_a0.clone(), c_b0.clone()],
            vec![root_op.clone()],
            "base",
            vec![],
        )
        .await;

        let mut prev_a = c_a0.clone();
        let mut prev_a_op = base_op.clone();
        for step in 1..=3u8 {
            let mut mid = vec![0xf3; 20];
            mid[18] = step;
            mid[19] = 1;
            let mut tip = vec![0xf3; 20];
            tip[18] = step;
            tip[19] = 2;
            inner
                .put_commit(
                    project_id,
                    &mid,
                    &make_test_proto_commit(&mid, 0xf3, prev_a),
                    u64::from(step) * 2,
                )
                .await
                .unwrap();
            inner
                .put_commit(
                    project_id,
                    &tip,
                    &make_test_proto_commit(&tip, 0xf3, mid.clone()),
                    u64::from(step) * 2 + 1,
                )
                .await
                .unwrap();
            prev_a_op = put_view_and_op(
                &store,
                repo_id,
                vec![tip.clone(), c_b0.clone()],
                vec![prev_a_op],
                &format!("branch A step {step}"),
                vec![
                    jj_server_common::op_store::CommitPredecessors {
                        commit_id: mid,
                        predecessor_ids: Vec::new(),
                    },
                    jj_server_common::op_store::CommitPredecessors {
                        commit_id: tip.clone(),
                        predecessor_ids: Vec::new(),
                    },
                ],
            )
            .await;
            prev_a = tip;
        }
        let op_a_tip = prev_a_op;

        let c_b1 = vec![0xf4; 20];
        inner
            .put_commit(
                project_id,
                &c_b1,
                &make_test_proto_commit(&c_b1, 0xf4, c_b0),
                2,
            )
            .await
            .unwrap();
        let op_b = put_view_and_op(
            &store,
            repo_id,
            vec![c_a0, c_b1.clone()],
            vec![base_op],
            "branch B advance",
            new_commit_predecessors(c_b1),
        )
        .await;

        store
            .update_op_heads(repo_id, &[root_op], &op_a_tip)
            .await
            .unwrap();
        store.update_op_heads(repo_id, &[], &op_b).await.unwrap();

        let deferred = reconcile_repo_op_heads_with_limits(
            store.clone(),
            repo_id,
            IndexWalkLimits {
                max_walk_commits: 32,
                max_total_walk_visits: 6,
            },
        )
        .await
        .unwrap();
        assert!(
            deferred.client_resolution_required,
            "exceeding aggregate visit cap must defer to client"
        );
        assert!(deferred.op_head.is_empty());
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(store.get_op_heads(repo_id).await.unwrap()),
            HashSet::from([op_a_tip, op_b])
        );

        let ok = reconcile_repo_op_heads_with_limits(
            store,
            repo_id,
            IndexWalkLimits {
                max_walk_commits: 32,
                max_total_walk_visits: 200,
            },
        )
        .await
        .unwrap();
        assert!(
            !ok.client_resolution_required && !ok.op_head.is_empty(),
            "expected reconciliation to succeed within ample aggregate budget, got {ok:?}"
        );
    }
}
#[test]
fn test_reconcile_retry_classification_only_retries_explicit_cas_conflicts() {
    // Only `StoreError::CasConflict` is retryable in `is_transient_store_error`.
    assert!(is_transient_store_error(&StoreError::CasConflict(
        "op heads changed concurrently".to_string()
    )));
    assert!(
        ReconcileError::from_store(StoreError::CasConflict("cas conflict".to_string())).transient
    );

    let non_retryable_store_errors = [
        StoreError::Unavailable("spanner unavailable".to_string()),
        StoreError::Unavailable("deadline exceeded".to_string()),
        StoreError::ResourceExhausted("quota exceeded".to_string()),
        StoreError::FailedPrecondition("repo belongs to another project".to_string()),
        StoreError::MissingDependency {
            parent_kind: "operation",
            missing_kind: "view",
            id_hex: "aa".to_string(),
        },
        StoreError::Backend("deadline exceeded".to_string()),
        StoreError::Backend("transient network reset".to_string()),
        StoreError::Backend("compare-and-swap conflict".to_string()),
        StoreError::InvalidArgument("bad".to_string()),
        StoreError::Corruption("corrupt".to_string()),
        StoreError::PermissionDenied("denied".to_string()),
        StoreError::Unauthenticated("unauth".to_string()),
    ];
    for err in non_retryable_store_errors {
        assert!(
            !is_transient_store_error(&err),
            "expected non-transient store error for {err:?}"
        );
        assert!(
            !ReconcileError::from_store(err).transient,
            "ReconcileError::from_store must not retry non-CAS errors"
        );
    }

    // `is_transient_reconcile_error` uses an explicit CAS conflict allowlist.
    assert!(is_transient_reconcile_error(
        "compare-and-swap conflict on repo-1"
    ));
    assert!(is_transient_reconcile_error("CAS conflict detected"));
    for msg in [
        "unavailable",
        "resource exhausted",
        "failed precondition",
        "deadline exceeded",
        "connection reset by peer",
        "internal backend error",
        "conflict in tree merge",
    ] {
        assert!(
            !is_transient_reconcile_error(msg),
            "expected non-transient reconcile error for {msg:?}"
        );
    }

    // Wrapped `OpWalkCapExceeded` is recognized as a walk budget exceedance (non-transient).
    let op_cap_err = jj_lib::repo::RepoLoaderError::OpStore(jj_lib::op_store::OpStoreError::Other(
        Box::new(OpWalkCapExceeded { limit: 10 }),
    ));
    assert!(is_walk_budget_exceeded_in_repo_loader(&op_cap_err));
    let mapped = ReconcileError::from_repo_loader(op_cap_err);
    assert!(!mapped.transient);
    assert_eq!(mapped.status.code(), tonic::Code::ResourceExhausted);

    // Wrapped `StoreError::Unavailable` inside `OpStoreError` is never retried.
    let unavail_op_err = jj_lib::op_store::OpStoreError::Other(Box::new(StoreError::Unavailable(
        "backend down".to_string(),
    )));
    let mapped_unavail = ReconcileError::from_op_store(unavail_op_err);
    assert!(!mapped_unavail.transient);
    assert_eq!(mapped_unavail.status.code(), tonic::Code::Unavailable);
}

#[tokio::test]
async fn test_reconcile_skewed_timestamp_op_diamonds_stay_linear_and_guard_load_at_head() {
    let build_skewed_diamonds =
        |repo_id: &'static str, project_id: &'static str, num_diamonds: i64| async move {
            let store = Arc::new(CompositeStore::in_memory());
            store
                .register_repo_in_project(repo_id, Some(project_id), None)
                .await
                .unwrap();

            let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
            let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
            let c_base = vec![0x10; 20];
            let c_a = vec![0x11; 20];
            let c_b = vec![0x12; 20];
            for (cid, parent) in [
                (&c_base, root_commit.clone()),
                (&c_a, c_base.clone()),
                (&c_b, c_base.clone()),
            ] {
                store
                    .put_commit(
                        project_id,
                        cid,
                        &make_test_proto_commit(cid, cid[0], parent),
                    )
                    .await
                    .unwrap();
            }

            let put_timed_op =
                |view_heads: Vec<Vec<u8>>,
                 parents: Vec<Vec<u8>>,
                 desc: String,
                 ts_millis: i64,
                 preds: Vec<jj_server_common::op_store::CommitPredecessors>| {
                    let store = store.clone();
                    async move {
                        let view = ProtoView {
                            head_ids: view_heads,
                            wc_commit_ids: HashMap::new(),
                            local_bookmarks: HashMap::new(),
                            remote_bookmarks: HashMap::new(),
                        };
                        let vid = crate::hash_utils::hash_view(&view).unwrap();
                        store.put_view(repo_id, &vid, &view).await.unwrap();
                        let mut op = make_test_proto_op(vid, parents, &desc);
                        if let Some(meta) = &mut op.metadata {
                            meta.start_time_millis = ts_millis;
                            meta.end_time_millis = ts_millis;
                        }
                        op.commit_predecessors = preds;
                        let oid = crate::hash_utils::hash_operation(&op).unwrap();
                        store.put_operation(repo_id, &oid, &op).await.unwrap();
                        oid
                    }
                };

            // Base op with a high future timestamp, followed by `num_diamonds` consecutive op
            // diamonds on branch A whose timestamps run backwards (adversarial clock skew).
            let base_op = put_timed_op(
                vec![c_base.clone()],
                vec![root_op.clone()],
                "base".to_string(),
                10_000_000,
                new_commit_predecessors(c_base.clone()),
            )
            .await;

            let mut curr = base_op.clone();
            for step in 0..num_diamonds {
                let ts = 9_000_000 - step * 1_000;
                let left = put_timed_op(
                    vec![c_base.clone()],
                    vec![curr.clone()],
                    format!("diamond-{step}-left"),
                    ts - 10,
                    vec![],
                )
                .await;
                let right = put_timed_op(
                    vec![c_base.clone()],
                    vec![curr.clone()],
                    format!("diamond-{step}-right"),
                    ts - 20,
                    vec![],
                )
                .await;
                curr = put_timed_op(
                    vec![c_base.clone()],
                    vec![left, right],
                    format!("diamond-{step}-join"),
                    ts - 500,
                    vec![],
                )
                .await;
            }

            let op_a = put_timed_op(
                vec![c_a.clone()],
                vec![curr],
                "branch A commit".to_string(),
                100,
                new_commit_predecessors(c_a.clone()),
            )
            .await;
            let op_b = put_timed_op(
                vec![c_b.clone()],
                vec![base_op],
                "branch B commit".to_string(),
                20_000_000,
                new_commit_predecessors(c_b.clone()),
            )
            .await;

            store
                .update_op_heads(repo_id, &[root_op], &op_a)
                .await
                .unwrap();
            store.update_op_heads(repo_id, &[], &op_b).await.unwrap();
            (store, op_a, op_b, c_a, c_b)
        };

    // 1. Small skewed-timestamp diamond graph (4 diamonds): single-visit BFS stays linear and
    // full reconciliation merges cleanly.
    {
        let (store, op_a, op_b, c_a, c_b) =
            build_skewed_diamonds("repo-skewed-small", "proj-skewed-small", 4).await;
        let budget = OpWalkBudget::new(100);
        let op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            "repo-skewed-small".to_string(),
            budget.clone(),
        ));
        let index = ServerIndex::new(store.clone(), "repo-skewed-small".to_string());
        assert!(
            !requires_client_rewrite_resolution(
                &store,
                "repo-skewed-small",
                "proj-skewed-small",
                &op_store,
                &index,
                &[op_a, op_b],
                MAX_OP_WALK_VISITED,
            )
            .await
            .unwrap()
        );
        assert!(
            budget.reads() < 50,
            "4 diamonds must require O(V) reads, got {}",
            budget.reads()
        );

        let resp = reconcile_repo_op_heads_proto(store.clone(), "repo-skewed-small")
            .await
            .unwrap();
        assert!(
            !resp.client_resolution_required && !resp.op_head.is_empty(),
            "small skewed-timestamp diamond graph must reconcile cleanly, got {resp:?}"
        );
        let merged_op = store
            .get_operation("repo-skewed-small", &resp.op_head)
            .await
            .unwrap()
            .unwrap();
        let merged_view = store
            .get_view("repo-skewed-small", &merged_op.view_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
            HashSet::from([c_a, c_b])
        );
    }

    // 2. Deep skewed-timestamp diamond chain (32 diamonds): `requires_client_rewrite_resolution`
    // visits strictly O(V) ops (< 300 reads) without exponential revisits, and when `jj_lib`'s
    // internal `RepoLoader::load_at_head` revisits cached ops past `MAX_OP_WALK_VISITED`,
    // `ServerOpStore`'s `OpWalkBudget` fails closed cleanly with `client_resolution_required`.
    {
        let (store, op_a, op_b, _, _) =
            build_skewed_diamonds("repo-skewed-deep", "proj-skewed-deep", 32).await;
        let budget = OpWalkBudget::new(500);
        let op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            "repo-skewed-deep".to_string(),
            budget.clone(),
        ));
        let index = ServerIndex::new(store.clone(), "repo-skewed-deep".to_string());
        let needs_client = requires_client_rewrite_resolution(
            &store,
            "repo-skewed-deep",
            "proj-skewed-deep",
            &op_store,
            &index,
            &[op_a.clone(), op_b.clone()],
            MAX_OP_WALK_VISITED,
        )
        .await
        .unwrap();
        assert!(
            !needs_client,
            "single-visit BFS must evaluate 32 skewed-timestamp diamonds without hitting cap"
        );
        assert!(
            budget.reads() < 300,
            "single-visit BFS must visit O(V) ops on 32 diamonds, got {} reads",
            budget.reads()
        );

        let resp = reconcile_repo_op_heads_proto(store.clone(), "repo-skewed-deep")
            .await
            .unwrap();
        assert!(
            resp.client_resolution_required && resp.op_head.is_empty(),
            "OpWalkBudget must fail closed cleanly when jj_lib's load_at_head revisits 32 skewed diamonds, got {resp:?}"
        );
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(resp.current_op_head_ids),
            HashSet::from([op_a, op_b])
        );
    }
}

#[tokio::test]
async fn test_reconcile_op_walk_budget_exceeded_defers_to_client_resolution() {
    let store = Arc::new(CompositeStore::in_memory());
    let repo_id = "repo-op-walk-budget";
    let project_id = "proj-op-walk-budget";
    store
        .register_repo_in_project(repo_id, Some(project_id), None)
        .await
        .unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c_a = vec![0x31; 20];
    let c_b = vec![0x32; 20];
    for cid in [&c_a, &c_b] {
        store
            .put_commit(
                project_id,
                cid,
                &make_test_proto_commit(cid, cid[0], root_commit.clone()),
            )
            .await
            .unwrap();
    }

    let mut prev_a = root_op.clone();
    for step in 0..20usize {
        prev_a = put_view_and_op(
            &store,
            repo_id,
            vec![c_a.clone()],
            vec![prev_a],
            &format!("chain-a-{step}"),
            if step == 0 {
                new_commit_predecessors(c_a.clone())
            } else {
                vec![]
            },
        )
        .await;
    }
    let op_a = prev_a;
    let op_b = put_view_and_op(
        &store,
        repo_id,
        vec![c_b.clone()],
        vec![root_op.clone()],
        "branch-b",
        new_commit_predecessors(c_b),
    )
    .await;

    store
        .update_op_heads(repo_id, &[root_op], &op_a)
        .await
        .unwrap();
    store.update_op_heads(repo_id, &[], &op_b).await.unwrap();

    // Tight op-walk budget trips cleanly during precheck and returns client_resolution_required.
    let deferred_precheck =
        reconcile_repo_op_heads_with_budgets(store.clone(), repo_id, IndexWalkLimits::default(), 5)
            .await
            .unwrap();
    assert!(
        deferred_precheck.client_resolution_required,
        "exceeding op walk budget must defer to client instead of returning an error"
    );
    assert!(deferred_precheck.op_head.is_empty());
    assert_eq!(
        HashSet::<Vec<u8>>::from_iter(deferred_precheck.current_op_head_ids),
        HashSet::from([op_a.clone(), op_b.clone()])
    );

    // Budget large enough for `filter_maximal_op_heads` + precheck (~45 reads) but tight enough
    // to trip inside `RepoLoader::load_at_head` still defers cleanly to client resolution.
    let deferred_load = reconcile_repo_op_heads_with_budgets(
        store.clone(),
        repo_id,
        IndexWalkLimits::default(),
        45,
    )
    .await
    .unwrap();
    assert!(
        deferred_load.client_resolution_required,
        "OpWalkCapExceeded during load_at_head must defer to client resolution"
    );
    assert!(deferred_load.op_head.is_empty());
    assert_eq!(
        HashSet::<Vec<u8>>::from_iter(store.get_op_heads(repo_id).await.unwrap()),
        HashSet::from([op_a, op_b])
    );

    // Ample op-walk budget reconciles cleanly.
    let reconciled = reconcile_repo_op_heads_with_budgets(
        store,
        repo_id,
        IndexWalkLimits::default(),
        MAX_OP_WALK_VISITED,
    )
    .await
    .unwrap();
    assert!(!reconciled.client_resolution_required && !reconciled.op_head.is_empty());
}

#[tokio::test]
async fn test_reconcile_merge_op_divergence_over_deep_tail_stays_constant_reads() {
    for (swap_heads, swap_parents) in [(false, false), (false, true), (true, false), (true, true)] {
        let store = Arc::new(CompositeStore::in_memory());
        let repo_id = format!("repo-merge-deep-tail-sh{swap_heads}-sp{swap_parents}");
        let project_id = "proj-merge-deep-tail";
        store
            .register_repo_in_project(&repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        let c_z = vec![0x40; 20];
        let c_a = vec![0x41; 20];
        let c_x = vec![0x42; 20];
        let c_r = vec![0x43; 20];
        for (cid, parent) in [
            (&c_z, root_commit),
            (&c_a, c_z.clone()),
            (&c_x, c_z.clone()),
            (&c_r, c_x.clone()),
        ] {
            store
                .put_commit(
                    project_id,
                    cid,
                    &make_test_proto_commit(cid, cid[0], parent),
                )
                .await
                .unwrap();
        }

        let put_timed_op =
            |view_heads: Vec<Vec<u8>>,
             parents: Vec<Vec<u8>>,
             desc: String,
             ts_millis: i64,
             preds: Vec<jj_server_common::op_store::CommitPredecessors>| {
                let store = store.clone();
                let repo_id = repo_id.clone();
                async move {
                    let view = ProtoView {
                        head_ids: view_heads,
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    };
                    let vid = crate::hash_utils::hash_view(&view).unwrap();
                    store.put_view(&repo_id, &vid, &view).await.unwrap();
                    let mut op = make_test_proto_op(vid, parents, &desc);
                    if let Some(meta) = &mut op.metadata {
                        meta.start_time_millis = ts_millis;
                        meta.end_time_millis = ts_millis;
                    }
                    op.commit_predecessors = preds;
                    let oid = crate::hash_utils::hash_operation(&op).unwrap();
                    store.put_operation(&repo_id, &oid, &op).await.unwrap();
                    oid
                }
            };

        // Deep shared tail: root <- Z_200 <- ... <- Z_1 <- Z.
        let mut prev = root_op.clone();
        for step in 0..=200i64 {
            prev = put_timed_op(
                vec![c_z.clone()],
                vec![prev],
                format!("tail-{step}"),
                1_000 + step,
                if step == 0 {
                    new_commit_predecessors(c_z.clone())
                } else {
                    vec![]
                },
            )
            .await;
        }
        let op_z = prev;
        let op_a = put_timed_op(
            vec![c_a.clone()],
            vec![op_z.clone()],
            "op A".to_string(),
            2_000,
            new_commit_predecessors(c_a.clone()),
        )
        .await;
        let op_x = put_timed_op(
            vec![c_x.clone()],
            vec![op_z],
            "op X".to_string(),
            2_001,
            new_commit_predecessors(c_x.clone()),
        )
        .await;
        let m1_parents = if swap_parents {
            vec![op_x.clone(), op_a.clone()]
        } else {
            vec![op_a.clone(), op_x.clone()]
        };
        let op_m1 = put_timed_op(
            vec![c_a.clone(), c_x],
            m1_parents,
            "M1(A, X)".to_string(),
            2_002,
            vec![],
        )
        .await;
        let op_right = put_timed_op(
            vec![c_r.clone()],
            vec![op_x.clone()],
            "right(X)".to_string(),
            2_003,
            new_commit_predecessors(c_r.clone()),
        )
        .await;

        let setup_op_store: Arc<dyn OpStore> =
            Arc::new(ServerOpStore::new(store.clone(), repo_id.clone()));
        let m1_id = OperationId::from_bytes(&op_m1);
        let right_id = OperationId::from_bytes(&op_right);
        let a_id = OperationId::from_bytes(&op_a);
        let x_id = OperationId::from_bytes(&op_x);
        let m1_op = JjOperation::new(
            setup_op_store.clone(),
            m1_id.clone(),
            setup_op_store.read_operation(&m1_id).await.unwrap(),
        );
        let right_op = JjOperation::new(
            setup_op_store.clone(),
            right_id.clone(),
            setup_op_store.read_operation(&right_id).await.unwrap(),
        );

        let (head_ops, left_op, other_op) = if swap_heads {
            (vec![right_op.clone(), m1_op.clone()], &right_op, &m1_op)
        } else {
            (vec![m1_op.clone(), right_op.clone()], &m1_op, &right_op)
        };

        // 1. `filter_maximal_op_heads` terminates in O(1) reads instead of walking Z_200..root.
        let filter_budget = OpWalkBudget::new(50);
        let filter_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            filter_budget.clone(),
        ));
        let maximal = filter_maximal_op_heads(&filter_op_store, head_ops, MAX_OP_WALK_VISITED)
            .await
            .unwrap()
            .expect("filter_maximal_op_heads must stay well under budget");
        let maximal_ids: HashSet<OperationId> = maximal.iter().map(|o| o.id().clone()).collect();
        assert_eq!(
            maximal_ids,
            HashSet::from([m1_id.clone(), right_id.clone()])
        );
        assert!(
            filter_budget.reads() < 25,
            "filter_maximal_op_heads walked deep tail (swap_heads={swap_heads}, swap_parents={swap_parents}): {} reads",
            filter_budget.reads()
        );

        // 2. `collect_exclusive_ops_and_common_ancestors` terminates in O(1) reads with exact
        // exclusive sets and closest common ancestor `{X}` (not `Z`).
        let collect_budget = OpWalkBudget::new(50);
        let collect_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            collect_budget.clone(),
        ));
        let (excl_left, excl_right, cca) = collect_exclusive_ops_and_common_ancestors(
            &collect_op_store,
            left_op,
            other_op,
            MAX_OP_WALK_VISITED,
        )
        .await
        .unwrap()
        .expect("collect_exclusive_ops_and_common_ancestors must stay well under budget");
        assert!(
            collect_budget.reads() < 25,
            "collect_exclusive_ops_and_common_ancestors walked deep tail (swap_heads={swap_heads}, swap_parents={swap_parents}): {} reads",
            collect_budget.reads()
        );
        let excl_left_ids: HashSet<OperationId> =
            excl_left.iter().map(|o| o.id().clone()).collect();
        let excl_right_ids: HashSet<OperationId> =
            excl_right.iter().map(|o| o.id().clone()).collect();
        let cca_ids: HashSet<OperationId> = cca.iter().map(|o| o.id().clone()).collect();
        assert_eq!(cca_ids, HashSet::from([x_id]));
        if swap_heads {
            assert_eq!(excl_left_ids, HashSet::from([right_id.clone()]));
            assert_eq!(excl_right_ids, HashSet::from([m1_id.clone(), a_id]));
        } else {
            assert_eq!(excl_left_ids, HashSet::from([m1_id.clone(), a_id]));
            assert_eq!(excl_right_ids, HashSet::from([right_id.clone()]));
        }

        // 3. Full reconciliation succeeds under a tight 50-op walk budget (far below the 200-op tail).
        let (first, second) = if swap_heads {
            (&op_right, &op_m1)
        } else {
            (&op_m1, &op_right)
        };
        store
            .update_op_heads(&repo_id, &[root_op], first)
            .await
            .unwrap();
        store.update_op_heads(&repo_id, &[], second).await.unwrap();
        let resp = reconcile_repo_op_heads_with_budgets(
            store.clone(),
            &repo_id,
            IndexWalkLimits::default(),
            50,
        )
        .await
        .unwrap();
        assert!(
            !resp.client_resolution_required && !resp.op_head.is_empty(),
            "M1(A, X) vs right(X) over deep tail must reconcile cleanly (swap_heads={swap_heads}, swap_parents={swap_parents}), got {resp:?}"
        );
        let merged_op = store
            .get_operation(&repo_id, &resp.op_head)
            .await
            .unwrap()
            .unwrap();
        let merged_view = store
            .get_view(&repo_id, &merged_op.view_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
            HashSet::from([c_a, c_r])
        );
    }
}

#[tokio::test]
async fn test_reconcile_crisscross_merge_over_deep_tail_stays_constant_reads() {
    for swap_heads in [false, true] {
        let store = Arc::new(CompositeStore::in_memory());
        let repo_id = format!("repo-crisscross-deep-tail-sh{swap_heads}");
        let project_id = "proj-crisscross-deep-tail";
        store
            .register_repo_in_project(&repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        let c_z = vec![0x50; 20];
        let c_a = vec![0x51; 20];
        let c_b = vec![0x52; 20];
        let c_m1 = vec![0x53; 20];
        let c_m2 = vec![0x54; 20];
        for (cid, parent) in [
            (&c_z, root_commit),
            (&c_a, c_z.clone()),
            (&c_b, c_z.clone()),
            (&c_m1, c_a.clone()),
            (&c_m2, c_b.clone()),
        ] {
            store
                .put_commit(
                    project_id,
                    cid,
                    &make_test_proto_commit(cid, cid[0], parent),
                )
                .await
                .unwrap();
        }

        let put_timed_op =
            |view_heads: Vec<Vec<u8>>,
             parents: Vec<Vec<u8>>,
             desc: String,
             ts_millis: i64,
             preds: Vec<jj_server_common::op_store::CommitPredecessors>| {
                let store = store.clone();
                let repo_id = repo_id.clone();
                async move {
                    let view = ProtoView {
                        head_ids: view_heads,
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    };
                    let vid = crate::hash_utils::hash_view(&view).unwrap();
                    store.put_view(&repo_id, &vid, &view).await.unwrap();
                    let mut op = make_test_proto_op(vid, parents, &desc);
                    if let Some(meta) = &mut op.metadata {
                        meta.start_time_millis = ts_millis;
                        meta.end_time_millis = ts_millis;
                    }
                    op.commit_predecessors = preds;
                    let oid = crate::hash_utils::hash_operation(&op).unwrap();
                    store.put_operation(&repo_id, &oid, &op).await.unwrap();
                    oid
                }
            };

        let mut prev = root_op.clone();
        for step in 0..=200i64 {
            prev = put_timed_op(
                vec![c_z.clone()],
                vec![prev],
                format!("tail-{step}"),
                1_000 + step,
                if step == 0 {
                    new_commit_predecessors(c_z.clone())
                } else {
                    vec![]
                },
            )
            .await;
        }
        let op_z = prev;
        let op_a = put_timed_op(
            vec![c_a.clone()],
            vec![op_z.clone()],
            "op A".to_string(),
            2_000,
            new_commit_predecessors(c_a.clone()),
        )
        .await;
        let op_b = put_timed_op(
            vec![c_b.clone()],
            vec![op_z],
            "op B".to_string(),
            2_001,
            new_commit_predecessors(c_b.clone()),
        )
        .await;
        let op_m1 = put_timed_op(
            vec![c_m1.clone(), c_b],
            vec![op_a.clone(), op_b.clone()],
            "M1(A, B)".to_string(),
            2_002,
            new_commit_predecessors(c_m1.clone()),
        )
        .await;
        let op_m2 = put_timed_op(
            vec![c_a, c_m2.clone()],
            vec![op_b.clone(), op_a.clone()],
            "M2(B, A)".to_string(),
            2_003,
            new_commit_predecessors(c_m2.clone()),
        )
        .await;

        let setup_op_store: Arc<dyn OpStore> =
            Arc::new(ServerOpStore::new(store.clone(), repo_id.clone()));
        let m1_id = OperationId::from_bytes(&op_m1);
        let m2_id = OperationId::from_bytes(&op_m2);
        let a_id = OperationId::from_bytes(&op_a);
        let b_id = OperationId::from_bytes(&op_b);
        let m1_op = JjOperation::new(
            setup_op_store.clone(),
            m1_id.clone(),
            setup_op_store.read_operation(&m1_id).await.unwrap(),
        );
        let m2_op = JjOperation::new(
            setup_op_store.clone(),
            m2_id.clone(),
            setup_op_store.read_operation(&m2_id).await.unwrap(),
        );

        let (head_ops, left_op, other_op) = if swap_heads {
            (vec![m2_op.clone(), m1_op.clone()], &m2_op, &m1_op)
        } else {
            (vec![m1_op.clone(), m2_op.clone()], &m1_op, &m2_op)
        };

        let filter_budget = OpWalkBudget::new(50);
        let filter_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            filter_budget.clone(),
        ));
        let maximal = filter_maximal_op_heads(&filter_op_store, head_ops, MAX_OP_WALK_VISITED)
            .await
            .unwrap()
            .expect("filter_maximal_op_heads must stay well under budget");
        let maximal_ids: HashSet<OperationId> = maximal.iter().map(|o| o.id().clone()).collect();
        assert_eq!(maximal_ids, HashSet::from([m1_id.clone(), m2_id.clone()]));
        assert!(
            filter_budget.reads() < 25,
            "criss-cross filter_maximal_op_heads walked deep tail: {} reads",
            filter_budget.reads()
        );

        let collect_budget = OpWalkBudget::new(50);
        let collect_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            collect_budget.clone(),
        ));
        let (excl_left, excl_right, cca) = collect_exclusive_ops_and_common_ancestors(
            &collect_op_store,
            left_op,
            other_op,
            MAX_OP_WALK_VISITED,
        )
        .await
        .unwrap()
        .expect("criss-cross collect_exclusive_ops_and_common_ancestors must stay under budget");
        assert!(
            collect_budget.reads() < 25,
            "criss-cross collect_exclusive_ops_and_common_ancestors walked deep tail: {} reads",
            collect_budget.reads()
        );
        let excl_left_ids: HashSet<OperationId> =
            excl_left.iter().map(|o| o.id().clone()).collect();
        let excl_right_ids: HashSet<OperationId> =
            excl_right.iter().map(|o| o.id().clone()).collect();
        let cca_ids: HashSet<OperationId> = cca.iter().map(|o| o.id().clone()).collect();
        assert_eq!(cca_ids, HashSet::from([a_id, b_id]));
        if swap_heads {
            assert_eq!(excl_left_ids, HashSet::from([m2_id.clone()]));
            assert_eq!(excl_right_ids, HashSet::from([m1_id.clone()]));
        } else {
            assert_eq!(excl_left_ids, HashSet::from([m1_id.clone()]));
            assert_eq!(excl_right_ids, HashSet::from([m2_id.clone()]));
        }

        let (first, second) = if swap_heads {
            (&op_m2, &op_m1)
        } else {
            (&op_m1, &op_m2)
        };
        store
            .update_op_heads(&repo_id, &[root_op], first)
            .await
            .unwrap();
        store.update_op_heads(&repo_id, &[], second).await.unwrap();
        let resp = reconcile_repo_op_heads_with_budgets(
            store.clone(),
            &repo_id,
            IndexWalkLimits::default(),
            50,
        )
        .await
        .unwrap();
        assert!(
            !resp.client_resolution_required && !resp.op_head.is_empty(),
            "criss-cross merge over deep tail must reconcile cleanly (swap_heads={swap_heads}), got {resp:?}"
        );
        let merged_op = store
            .get_operation(&repo_id, &resp.op_head)
            .await
            .unwrap()
            .unwrap();
        let merged_view = store
            .get_view(&repo_id, &merged_op.view_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
            HashSet::from([c_m1, c_m2])
        );
    }
}

#[tokio::test]
async fn test_reconcile_two_merge_frontier_lockstep_over_deep_tail_stays_constant_reads() {
    // Regression for Phase B lockstep frontier:
    //   root <- Z_200 <- ... <- Z, X -> Z, Y -> Z, U = merge(X, Y),
    //   A -> X, left = M1(U, A), right -> U.
    // Freezing inert X while Y stays active prevented `children_map[Z]` from linking to X,
    // forcing Y to walk all 200+ ops to root.
    for (swap_heads, swap_parents) in [(false, false), (false, true), (true, false), (true, true)] {
        let store = Arc::new(CompositeStore::in_memory());
        let repo_id = format!("repo-two-merge-lockstep-sh{swap_heads}-sp{swap_parents}");
        let project_id = "proj-two-merge-lockstep";
        store
            .register_repo_in_project(&repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        let c_z = vec![0x60; 20];
        let c_x = vec![0x61; 20];
        let c_y = vec![0x62; 20];
        let c_a = vec![0x63; 20];
        let c_r = vec![0x64; 20];
        for (cid, parent) in [
            (&c_z, root_commit),
            (&c_x, c_z.clone()),
            (&c_y, c_z.clone()),
            (&c_a, c_x.clone()),
            (&c_r, c_y.clone()),
        ] {
            store
                .put_commit(
                    project_id,
                    cid,
                    &make_test_proto_commit(cid, cid[0], parent),
                )
                .await
                .unwrap();
        }

        let put_timed_op =
            |view_heads: Vec<Vec<u8>>,
             parents: Vec<Vec<u8>>,
             desc: String,
             ts_millis: i64,
             preds: Vec<jj_server_common::op_store::CommitPredecessors>| {
                let store = store.clone();
                let repo_id = repo_id.clone();
                async move {
                    let view = ProtoView {
                        head_ids: view_heads,
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    };
                    let vid = crate::hash_utils::hash_view(&view).unwrap();
                    store.put_view(&repo_id, &vid, &view).await.unwrap();
                    let mut op = make_test_proto_op(vid, parents, &desc);
                    if let Some(meta) = &mut op.metadata {
                        meta.start_time_millis = ts_millis;
                        meta.end_time_millis = ts_millis;
                    }
                    op.commit_predecessors = preds;
                    let oid = crate::hash_utils::hash_operation(&op).unwrap();
                    store.put_operation(&repo_id, &oid, &op).await.unwrap();
                    oid
                }
            };

        let mut prev = root_op.clone();
        for step in 0..=200i64 {
            prev = put_timed_op(
                vec![c_z.clone()],
                vec![prev],
                format!("tail-{step}"),
                1_000 + step,
                if step == 0 {
                    new_commit_predecessors(c_z.clone())
                } else {
                    vec![]
                },
            )
            .await;
        }
        let op_z = prev;
        let op_x = put_timed_op(
            vec![c_x.clone()],
            vec![op_z.clone()],
            "op X".to_string(),
            2_000,
            new_commit_predecessors(c_x.clone()),
        )
        .await;
        let op_y = put_timed_op(
            vec![c_y.clone()],
            vec![op_z],
            "op Y".to_string(),
            2_001,
            new_commit_predecessors(c_y.clone()),
        )
        .await;
        let u_parents = if swap_parents {
            vec![op_y.clone(), op_x.clone()]
        } else {
            vec![op_x.clone(), op_y.clone()]
        };
        let op_u = put_timed_op(
            vec![c_x.clone(), c_y.clone()],
            u_parents,
            "U = merge(X, Y)".to_string(),
            2_002,
            vec![],
        )
        .await;
        let op_a = put_timed_op(
            vec![c_a.clone()],
            vec![op_x],
            "op A".to_string(),
            2_003,
            new_commit_predecessors(c_a.clone()),
        )
        .await;
        let m1_parents = if swap_parents {
            vec![op_a.clone(), op_u.clone()]
        } else {
            vec![op_u.clone(), op_a.clone()]
        };
        let op_m1 = put_timed_op(
            vec![c_a.clone(), c_y],
            m1_parents,
            "M1(U, A)".to_string(),
            2_004,
            vec![],
        )
        .await;
        let op_right = put_timed_op(
            vec![c_x, c_r.clone()],
            vec![op_u.clone()],
            "right(U)".to_string(),
            2_005,
            new_commit_predecessors(c_r.clone()),
        )
        .await;

        let setup_op_store: Arc<dyn OpStore> =
            Arc::new(ServerOpStore::new(store.clone(), repo_id.clone()));
        let m1_id = OperationId::from_bytes(&op_m1);
        let right_id = OperationId::from_bytes(&op_right);
        let a_id = OperationId::from_bytes(&op_a);
        let u_id = OperationId::from_bytes(&op_u);
        let m1_op = JjOperation::new(
            setup_op_store.clone(),
            m1_id.clone(),
            setup_op_store.read_operation(&m1_id).await.unwrap(),
        );
        let right_op = JjOperation::new(
            setup_op_store.clone(),
            right_id.clone(),
            setup_op_store.read_operation(&right_id).await.unwrap(),
        );

        let (head_ops, left_op, other_op) = if swap_heads {
            (vec![right_op.clone(), m1_op.clone()], &right_op, &m1_op)
        } else {
            (vec![m1_op.clone(), right_op.clone()], &m1_op, &right_op)
        };

        let filter_budget = OpWalkBudget::new(50);
        let filter_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            filter_budget.clone(),
        ));
        let maximal = filter_maximal_op_heads(&filter_op_store, head_ops, MAX_OP_WALK_VISITED)
            .await
            .unwrap()
            .expect("filter_maximal_op_heads must stay well under budget");
        let maximal_ids: HashSet<OperationId> = maximal.iter().map(|o| o.id().clone()).collect();
        assert_eq!(
            maximal_ids,
            HashSet::from([m1_id.clone(), right_id.clone()])
        );
        assert!(
            filter_budget.reads() < 25,
            "two-merge filter_maximal_op_heads walked deep tail (swap_heads={swap_heads}, swap_parents={swap_parents}): {} reads",
            filter_budget.reads()
        );

        let collect_budget = OpWalkBudget::new(50);
        let collect_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            collect_budget.clone(),
        ));
        let (excl_left, excl_right, cca) = collect_exclusive_ops_and_common_ancestors(
            &collect_op_store,
            left_op,
            other_op,
            MAX_OP_WALK_VISITED,
        )
        .await
        .unwrap()
        .expect("two-merge collect_exclusive_ops_and_common_ancestors must stay under budget");
        assert!(
            collect_budget.reads() < 25,
            "two-merge collect_exclusive_ops_and_common_ancestors walked deep tail (swap_heads={swap_heads}, swap_parents={swap_parents}): {} reads",
            collect_budget.reads()
        );
        let excl_left_ids: HashSet<OperationId> =
            excl_left.iter().map(|o| o.id().clone()).collect();
        let excl_right_ids: HashSet<OperationId> =
            excl_right.iter().map(|o| o.id().clone()).collect();
        let cca_ids: HashSet<OperationId> = cca.iter().map(|o| o.id().clone()).collect();
        assert_eq!(cca_ids, HashSet::from([u_id]));
        if swap_heads {
            assert_eq!(excl_left_ids, HashSet::from([right_id.clone()]));
            assert_eq!(excl_right_ids, HashSet::from([m1_id.clone(), a_id]));
        } else {
            assert_eq!(excl_left_ids, HashSet::from([m1_id.clone(), a_id]));
            assert_eq!(excl_right_ids, HashSet::from([right_id.clone()]));
        }

        let (first, second) = if swap_heads {
            (&op_right, &op_m1)
        } else {
            (&op_m1, &op_right)
        };
        store
            .update_op_heads(&repo_id, &[root_op], first)
            .await
            .unwrap();
        store.update_op_heads(&repo_id, &[], second).await.unwrap();
        let resp = reconcile_repo_op_heads_with_budgets(
            store.clone(),
            &repo_id,
            IndexWalkLimits::default(),
            50,
        )
        .await
        .unwrap();
        assert!(
            !resp.client_resolution_required && !resp.op_head.is_empty(),
            "M1(U, A) vs right(U) over deep tail must reconcile cleanly under 50-op budget (swap_heads={swap_heads}, swap_parents={swap_parents}), got {resp:?}"
        );
        let merged_op = store
            .get_operation(&repo_id, &resp.op_head)
            .await
            .unwrap()
            .unwrap();
        let merged_view = store
            .get_view(&repo_id, &merged_op.view_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
            HashSet::from([c_a, c_r])
        );
    }
}

#[tokio::test]
async fn test_reconcile_wide_fanout_both_frontier_does_not_drop_inert_check() {
    // Regression for hoisted `merged_since_check` in Phase B:
    //   left = M1(W, B), right = M2(W, Y), W -> W1 -> B -> Y, with 10 deep 100-op branches
    //   under Y (`active_both.len() > 8`). A per-iteration `merged_into_existing` flag skipped
    //   pruning when `W1 -> B` merged with `active_both.len() == 10` and then walked all 1,000+
    //   branch ops to root.
    for (swap_heads, swap_parents) in [(false, false), (false, true), (true, false), (true, true)] {
        let store = Arc::new(CompositeStore::in_memory());
        let repo_id = format!("repo-wide-fanout-sh{swap_heads}-sp{swap_parents}");
        let project_id = "proj-wide-fanout";
        store
            .register_repo_in_project(&repo_id, Some(project_id), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
        let c_y = vec![0x70; 20];
        let c_b = vec![0x71; 20];
        let c_w1 = vec![0x72; 20];
        let c_w = vec![0x73; 20];
        let c_m1 = vec![0x74; 20];
        let c_m2 = vec![0x75; 20];
        for (cid, parent) in [
            (&c_y, root_commit),
            (&c_b, c_y.clone()),
            (&c_w1, c_b.clone()),
            (&c_w, c_w1.clone()),
            (&c_m1, c_w.clone()),
            (&c_m2, c_w.clone()),
        ] {
            store
                .put_commit(
                    project_id,
                    cid,
                    &make_test_proto_commit(cid, cid[0], parent),
                )
                .await
                .unwrap();
        }

        let put_timed_op =
            |view_heads: Vec<Vec<u8>>,
             parents: Vec<Vec<u8>>,
             desc: String,
             ts_millis: i64,
             preds: Vec<jj_server_common::op_store::CommitPredecessors>| {
                let store = store.clone();
                let repo_id = repo_id.clone();
                async move {
                    let view = ProtoView {
                        head_ids: view_heads,
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    };
                    let vid = crate::hash_utils::hash_view(&view).unwrap();
                    store.put_view(&repo_id, &vid, &view).await.unwrap();
                    let mut op = make_test_proto_op(vid, parents, &desc);
                    if let Some(meta) = &mut op.metadata {
                        meta.start_time_millis = ts_millis;
                        meta.end_time_millis = ts_millis;
                    }
                    op.commit_predecessors = preds;
                    let oid = crate::hash_utils::hash_operation(&op).unwrap();
                    store.put_operation(&repo_id, &oid, &op).await.unwrap();
                    oid
                }
            };

        // 10 independent 100-op branches (1,000 ops total) fanning into Y.
        let mut y_parents = Vec::with_capacity(10);
        for branch in 0..10usize {
            let mut prev = root_op.clone();
            for step in 0..100i64 {
                prev = put_timed_op(
                    vec![c_y.clone()],
                    vec![prev],
                    format!("branch-{branch}-step-{step}"),
                    1_000 + step,
                    if branch == 0 && step == 0 {
                        new_commit_predecessors(c_y.clone())
                    } else {
                        vec![]
                    },
                )
                .await;
            }
            y_parents.push(prev);
        }

        let op_y = put_timed_op(vec![c_y], y_parents, "op Y".to_string(), 2_000, vec![]).await;
        let op_b = put_timed_op(
            vec![c_b.clone()],
            vec![op_y.clone()],
            "op B".to_string(),
            2_001,
            new_commit_predecessors(c_b),
        )
        .await;
        let op_w1 = put_timed_op(
            vec![c_w1.clone()],
            vec![op_b.clone()],
            "op W1".to_string(),
            2_002,
            new_commit_predecessors(c_w1),
        )
        .await;
        let op_w = put_timed_op(
            vec![c_w.clone()],
            vec![op_w1],
            "op W".to_string(),
            2_003,
            new_commit_predecessors(c_w),
        )
        .await;
        let m1_parents = if swap_parents {
            vec![op_b, op_w.clone()]
        } else {
            vec![op_w.clone(), op_b]
        };
        let op_m1 = put_timed_op(
            vec![c_m1.clone()],
            m1_parents,
            "M1(W, B)".to_string(),
            2_004,
            new_commit_predecessors(c_m1.clone()),
        )
        .await;
        let m2_parents = if swap_parents {
            vec![op_y, op_w.clone()]
        } else {
            vec![op_w.clone(), op_y]
        };
        let op_m2 = put_timed_op(
            vec![c_m2.clone()],
            m2_parents,
            "M2(W, Y)".to_string(),
            2_005,
            new_commit_predecessors(c_m2.clone()),
        )
        .await;

        let setup_op_store: Arc<dyn OpStore> =
            Arc::new(ServerOpStore::new(store.clone(), repo_id.clone()));
        let m1_id = OperationId::from_bytes(&op_m1);
        let m2_id = OperationId::from_bytes(&op_m2);
        let w_id = OperationId::from_bytes(&op_w);
        let m1_op = JjOperation::new(
            setup_op_store.clone(),
            m1_id.clone(),
            setup_op_store.read_operation(&m1_id).await.unwrap(),
        );
        let m2_op = JjOperation::new(
            setup_op_store.clone(),
            m2_id.clone(),
            setup_op_store.read_operation(&m2_id).await.unwrap(),
        );

        let (head_ops, left_op, other_op) = if swap_heads {
            (vec![m2_op.clone(), m1_op.clone()], &m2_op, &m1_op)
        } else {
            (vec![m1_op.clone(), m2_op.clone()], &m1_op, &m2_op)
        };

        let filter_budget = OpWalkBudget::new(50);
        let filter_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            filter_budget.clone(),
        ));
        let maximal = filter_maximal_op_heads(&filter_op_store, head_ops, MAX_OP_WALK_VISITED)
            .await
            .unwrap()
            .expect("wide-fanout filter_maximal_op_heads must stay under budget");
        let maximal_ids: HashSet<OperationId> = maximal.iter().map(|o| o.id().clone()).collect();
        assert_eq!(maximal_ids, HashSet::from([m1_id.clone(), m2_id.clone()]));
        assert!(
            filter_budget.reads() < 50,
            "wide-fanout filter_maximal_op_heads walked deep branches (swap_heads={swap_heads}, swap_parents={swap_parents}): {} reads",
            filter_budget.reads()
        );

        let collect_budget = OpWalkBudget::new(50);
        let collect_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            collect_budget.clone(),
        ));
        let (excl_left, excl_right, cca) = collect_exclusive_ops_and_common_ancestors(
            &collect_op_store,
            left_op,
            other_op,
            MAX_OP_WALK_VISITED,
        )
        .await
        .unwrap()
        .expect("wide-fanout collect_exclusive_ops_and_common_ancestors must stay under budget");
        assert!(
            collect_budget.reads() < 50,
            "wide-fanout collect_exclusive_ops_and_common_ancestors walked deep branches (swap_heads={swap_heads}, swap_parents={swap_parents}): {} reads",
            collect_budget.reads()
        );
        let excl_left_ids: HashSet<OperationId> =
            excl_left.iter().map(|o| o.id().clone()).collect();
        let excl_right_ids: HashSet<OperationId> =
            excl_right.iter().map(|o| o.id().clone()).collect();
        let cca_ids: HashSet<OperationId> = cca.iter().map(|o| o.id().clone()).collect();
        assert_eq!(cca_ids, HashSet::from([w_id]));
        if swap_heads {
            assert_eq!(excl_left_ids, HashSet::from([m2_id.clone()]));
            assert_eq!(excl_right_ids, HashSet::from([m1_id.clone()]));
        } else {
            assert_eq!(excl_left_ids, HashSet::from([m1_id.clone()]));
            assert_eq!(excl_right_ids, HashSet::from([m2_id.clone()]));
        }

        let precheck_budget = OpWalkBudget::new(50);
        let precheck_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.clone(),
            precheck_budget.clone(),
        ));
        let precheck_index = ServerIndex::with_budget_and_project(
            store.clone(),
            repo_id.clone(),
            project_id.to_string(),
            crate::jj_lib_adapters::IndexWalkBudget::new(IndexWalkLimits::default()),
        );
        let (first, second) = if swap_heads {
            (&op_m2, &op_m1)
        } else {
            (&op_m1, &op_m2)
        };
        assert!(
            !requires_client_rewrite_resolution(
                &store,
                &repo_id,
                project_id,
                &precheck_op_store,
                &precheck_index,
                &[first.clone(), second.clone()],
                50,
            )
            .await
            .unwrap(),
            "wide-fanout precheck must not require client resolution (swap_heads={swap_heads}, swap_parents={swap_parents})"
        );
        assert!(
            precheck_budget.reads() < 50,
            "wide-fanout requires_client_rewrite_resolution walked deep branches (swap_heads={swap_heads}, swap_parents={swap_parents}): {} reads",
            precheck_budget.reads()
        );

        store
            .update_op_heads(&repo_id, &[root_op], first)
            .await
            .unwrap();
        store.update_op_heads(&repo_id, &[], second).await.unwrap();
        let resp = reconcile_repo_op_heads_proto(store.clone(), &repo_id)
            .await
            .unwrap();
        assert!(
            !resp.client_resolution_required && !resp.op_head.is_empty(),
            "wide-fanout M1(W, B) vs M2(W, Y) must reconcile cleanly (swap_heads={swap_heads}, swap_parents={swap_parents}), got {resp:?}"
        );
        let merged_op = store
            .get_operation(&repo_id, &resp.op_head)
            .await
            .unwrap()
            .unwrap();
        let merged_view = store
            .get_view(&repo_id, &merged_op.view_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
            HashSet::from([c_m1, c_m2])
        );
    }

    // Also exercise the large-graph (`marks.len() > 128`) throttled branch of the hoisted
    // `merged_since_check` gate: 140 branches of 20 ops each (2,800 ops under Y) must still
    // trigger the inert check after one frontier wave (~150 reads) instead of walking all 2,800.
    let store = Arc::new(CompositeStore::in_memory());
    let repo_id = "repo-wide-fanout-over-128";
    let project_id = "proj-wide-fanout-over-128";
    store
        .register_repo_in_project(repo_id, Some(project_id), None)
        .await
        .unwrap();
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c_y = vec![0x80; 20];
    store
        .put_commit(
            project_id,
            &c_y,
            &make_test_proto_commit(&c_y, c_y[0], root_commit),
        )
        .await
        .unwrap();
    let mut y_parents = Vec::with_capacity(140);
    for branch in 0..140usize {
        let mut prev = root_op.clone();
        for step in 0..20usize {
            prev = put_view_and_op(
                &store,
                repo_id,
                vec![c_y.clone()],
                vec![prev],
                &format!("large-b{branch}-s{step}"),
                vec![],
            )
            .await;
        }
        y_parents.push(prev);
    }
    let op_y = put_view_and_op(&store, repo_id, vec![c_y.clone()], y_parents, "Y", vec![]).await;
    let op_b = put_view_and_op(
        &store,
        repo_id,
        vec![c_y.clone()],
        vec![op_y.clone()],
        "B",
        vec![],
    )
    .await;
    let op_w1 = put_view_and_op(
        &store,
        repo_id,
        vec![c_y.clone()],
        vec![op_b.clone()],
        "W1",
        vec![],
    )
    .await;
    let op_w = put_view_and_op(&store, repo_id, vec![c_y.clone()], vec![op_w1], "W", vec![]).await;
    let op_m1 = put_view_and_op(
        &store,
        repo_id,
        vec![c_y.clone()],
        vec![op_w.clone(), op_b],
        "M1(W, B)",
        vec![],
    )
    .await;
    let op_m2 = put_view_and_op(
        &store,
        repo_id,
        vec![c_y],
        vec![op_w.clone(), op_y],
        "M2(W, Y)",
        vec![],
    )
    .await;

    let setup_op_store: Arc<dyn OpStore> =
        Arc::new(ServerOpStore::new(store.clone(), repo_id.to_string()));
    let m1_id = OperationId::from_bytes(&op_m1);
    let m2_id = OperationId::from_bytes(&op_m2);
    let w_id = OperationId::from_bytes(&op_w);
    let m1_op = JjOperation::new(
        setup_op_store.clone(),
        m1_id.clone(),
        setup_op_store.read_operation(&m1_id).await.unwrap(),
    );
    let m2_op = JjOperation::new(
        setup_op_store.clone(),
        m2_id.clone(),
        setup_op_store.read_operation(&m2_id).await.unwrap(),
    );

    let collect_budget = OpWalkBudget::new(300);
    let collect_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
        store,
        repo_id.to_string(),
        collect_budget.clone(),
    ));
    let (excl_left, excl_right, cca) = collect_exclusive_ops_and_common_ancestors(
        &collect_op_store,
        &m2_op,
        &m1_op,
        MAX_OP_WALK_VISITED,
    )
    .await
    .unwrap()
    .expect("large wide-fanout must stop after one frontier wave instead of walking 2,800 ops");
    assert!(
        collect_budget.reads() < 200,
        "large wide-fanout (> 128 marks) walked past first frontier wave: {} reads",
        collect_budget.reads()
    );
    assert_eq!(
        excl_left
            .iter()
            .map(|o| o.id().clone())
            .collect::<HashSet<_>>(),
        HashSet::from([m2_id])
    );
    assert_eq!(
        excl_right
            .iter()
            .map(|o| o.id().clone())
            .collect::<HashSet<_>>(),
        HashSet::from([m1_id])
    );
    assert_eq!(
        cca.iter().map(|o| o.id().clone()).collect::<HashSet<_>>(),
        HashSet::from([w_id])
    );
}

#[tokio::test]
async fn test_collect_exclusive_ops_binary_merge_tree_over_128_marks_stops_under_budget() {
    // Regression for Phase B fixed-cooldown inert check on strictly-binary merge trees:
    //   left = M1(W, B), right = M2(W, Y), W -> W_1 -> ... -> W_8 -> B -> Y,
    //   with a depth-10 binary merge tree (1,023 ops, <= 2 parents per op) under Y.
    // A moving-target throttle (`expansions_since_check >= active_both.len()`) could never
    // catch up once `active_both.len()` grew ahead of `expansions_since_check`, walking
    // the entire binary tree past 128 marks instead of stopping right after `W_8 -> B` merges.
    let store = Arc::new(CompositeStore::in_memory());
    let repo_id = "repo-binary-merge-tree-over-128";
    let project_id = "proj-binary-merge-tree-over-128";
    store
        .register_repo_in_project(repo_id, Some(project_id), None)
        .await
        .unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c_y = vec![0x81; 20];
    store
        .put_commit(
            project_id,
            &c_y,
            &make_test_proto_commit(&c_y, c_y[0], root_commit),
        )
        .await
        .unwrap();

    // Depth-10 full binary tree rooted at Y (levels 0..=9 -> 1,023 ops, every op has <= 2 parents).
    let mut level: Vec<Vec<u8>> = Vec::with_capacity(512);
    for idx in 0..512usize {
        let op_id = put_view_and_op(
            &store,
            repo_id,
            vec![c_y.clone()],
            vec![root_op.clone()],
            &format!("bin-d9-n{idx}"),
            vec![],
        )
        .await;
        level.push(op_id);
    }
    for depth in (0..9usize).rev() {
        let mut next_level = Vec::with_capacity(level.len() / 2);
        for (idx, [left_parent, right_parent]) in level.as_chunks::<2>().0.iter().enumerate() {
            let op_id = put_view_and_op(
                &store,
                repo_id,
                vec![c_y.clone()],
                vec![left_parent.clone(), right_parent.clone()],
                &format!("bin-d{depth}-n{idx}"),
                vec![],
            )
            .await;
            next_level.push(op_id);
        }
        level = next_level;
    }
    assert_eq!(level.len(), 1);
    let op_y = level.pop().unwrap();

    let op_b = put_view_and_op(
        &store,
        repo_id,
        vec![c_y.clone()],
        vec![op_y.clone()],
        "B",
        vec![],
    )
    .await;
    let mut chain_prev = op_b.clone();
    for idx in (1..=8usize).rev() {
        chain_prev = put_view_and_op(
            &store,
            repo_id,
            vec![c_y.clone()],
            vec![chain_prev],
            &format!("W_{idx}"),
            vec![],
        )
        .await;
    }
    let op_w = put_view_and_op(
        &store,
        repo_id,
        vec![c_y.clone()],
        vec![chain_prev],
        "W",
        vec![],
    )
    .await;
    let op_m1 = put_view_and_op(
        &store,
        repo_id,
        vec![c_y.clone()],
        vec![op_w.clone(), op_b],
        "M1(W, B)",
        vec![],
    )
    .await;
    let op_m2 = put_view_and_op(
        &store,
        repo_id,
        vec![c_y],
        vec![op_w.clone(), op_y],
        "M2(W, Y)",
        vec![],
    )
    .await;

    let setup_op_store: Arc<dyn OpStore> =
        Arc::new(ServerOpStore::new(store.clone(), repo_id.to_string()));
    let m1_id = OperationId::from_bytes(&op_m1);
    let m2_id = OperationId::from_bytes(&op_m2);
    let w_id = OperationId::from_bytes(&op_w);
    let m1_op = JjOperation::new(
        setup_op_store.clone(),
        m1_id.clone(),
        setup_op_store.read_operation(&m1_id).await.unwrap(),
    );
    let m2_op = JjOperation::new(
        setup_op_store.clone(),
        m2_id.clone(),
        setup_op_store.read_operation(&m2_id).await.unwrap(),
    );

    for swap_heads in [false, true] {
        let (left_op, right_op, expected_left, expected_right) = if swap_heads {
            (&m2_op, &m1_op, m2_id.clone(), m1_id.clone())
        } else {
            (&m1_op, &m2_op, m1_id.clone(), m2_id.clone())
        };
        let collect_budget = OpWalkBudget::new(MAX_OP_WALK_VISITED);
        let collect_op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_budget(
            store.clone(),
            repo_id.to_string(),
            collect_budget.clone(),
        ));
        let (excl_left, excl_right, cca) = collect_exclusive_ops_and_common_ancestors(
            &collect_op_store,
            left_op,
            right_op,
            MAX_OP_WALK_VISITED,
        )
        .await
        .unwrap()
        .expect("binary merge tree (> 128 marks) must terminate under MAX_OP_WALK_VISITED");
        assert!(
            collect_budget.reads() < 350,
            "binary merge tree walked too far (swap_heads={swap_heads}): {} op reads",
            collect_budget.reads()
        );
        assert_eq!(
            excl_left
                .iter()
                .map(|o| o.id().clone())
                .collect::<HashSet<_>>(),
            HashSet::from([expected_left])
        );
        assert_eq!(
            excl_right
                .iter()
                .map(|o| o.id().clone())
                .collect::<HashSet<_>>(),
            HashSet::from([expected_right])
        );
        assert_eq!(
            cca.iter().map(|o| o.id().clone()).collect::<HashSet<_>>(),
            HashSet::from([w_id.clone()])
        );
    }
}

#[test]
fn test_all_active_both_inert_handles_both_directions_and_cycles() {
    let op_id = |b: u8| OperationId::from_bytes(&[b; 64]);
    let add_edge = |parents: &mut HashMap<OperationId, Vec<OperationId>>,
                    children: &mut HashMap<OperationId, Vec<OperationId>>,
                    child: &OperationId,
                    parent: &OperationId| {
        parents
            .entry(child.clone())
            .or_default()
            .push(parent.clone());
        children
            .entry(parent.clone())
            .or_default()
            .push(child.clone());
    };

    // 1) `min_required.len() <= unexpanded_active.len()` (downward BFS branch):
    //    M1(L) -> W(BOTH), M2(R) -> W(BOTH), W -> {A1, A2, A3} (unexpanded BOTH).
    //    `min_required = {W}` (1) <= `unexpanded_active` (3).
    {
        let (m1, m2, w, a1, a2, a3, stray) = (
            op_id(1),
            op_id(2),
            op_id(3),
            op_id(4),
            op_id(5),
            op_id(6),
            op_id(7),
        );
        let mut parents = HashMap::new();
        let mut children = HashMap::new();
        add_edge(&mut parents, &mut children, &m1, &w);
        add_edge(&mut parents, &mut children, &m2, &w);
        add_edge(&mut parents, &mut children, &w, &a1);
        add_edge(&mut parents, &mut children, &w, &a2);
        add_edge(&mut parents, &mut children, &w, &a3);

        let marks = HashMap::from([
            (m1, MARK_LEFT),
            (m2, MARK_RIGHT),
            (w, MARK_BOTH),
            (a1.clone(), MARK_BOTH),
            (a2.clone(), MARK_BOTH),
            (a3.clone(), MARK_BOTH),
            (stray.clone(), MARK_BOTH),
        ]);
        let strictly_under_both =
            HashSet::from([a1.clone(), a2.clone(), a3.clone(), stray.clone()]);
        let active_all_reached = VecDeque::from([a1.clone(), a2.clone(), a3.clone()]);
        assert!(all_active_both_inert(
            &active_all_reached,
            &marks,
            &strictly_under_both,
            &parents,
            &children,
        ));
        let active_with_unreached = VecDeque::from([a1, a2, a3, stray]);
        assert!(!all_active_both_inert(
            &active_with_unreached,
            &marks,
            &strictly_under_both,
            &parents,
            &children,
        ));
    }

    // 2) `min_required.len() > unexpanded_active.len()` (upward BFS branch):
    //    3 minimal required nodes {R1, R2, R3} vs 1 unexpanded active node {A}.
    {
        let (r1, r2, r3, a) = (op_id(11), op_id(12), op_id(13), op_id(14));
        let mut parents = HashMap::new();
        let mut children = HashMap::new();
        add_edge(&mut parents, &mut children, &r1, &a);
        add_edge(&mut parents, &mut children, &r2, &a);
        add_edge(&mut parents, &mut children, &r3, &a);

        let marks = HashMap::from([
            (r1.clone(), MARK_BOTH),
            (r2.clone(), MARK_BOTH),
            (r3.clone(), MARK_BOTH),
            (a.clone(), MARK_BOTH),
        ]);
        let strictly_under_both = HashSet::from([a.clone()]);
        let active = VecDeque::from([a.clone()]);
        assert!(all_active_both_inert(
            &active,
            &marks,
            &strictly_under_both,
            &parents,
            &children,
        ));

        // Disconnecting R3 makes A non-inert.
        parents.remove(&r3);
        children.get_mut(&a).unwrap().retain(|c| c != &r3);
        assert!(!all_active_both_inert(
            &active,
            &marks,
            &strictly_under_both,
            &parents,
            &children,
        ));
    }

    // 3) Cyclic `required` subgraph alongside an acyclic minimal node:
    //    C1 <-> C2 form a cycle inside `required` disconnected from A, while W -> A is acyclic.
    //    Upward coverage from `min_required = {W}` misses {C1, C2}, so the check must fall back
    //    to full `required` and return `false` rather than falsely treating A as inert.
    {
        let (w, a, c1, c2) = (op_id(21), op_id(22), op_id(23), op_id(24));
        let mut parents = HashMap::new();
        let mut children = HashMap::new();
        add_edge(&mut parents, &mut children, &w, &a);
        add_edge(&mut parents, &mut children, &c1, &c2);
        add_edge(&mut parents, &mut children, &c2, &c1);

        let marks = HashMap::from([
            (w, MARK_BOTH),
            (a.clone(), MARK_BOTH),
            (c1, MARK_LEFT),
            (c2, MARK_LEFT),
        ]);
        let strictly_under_both = HashSet::from([a.clone()]);
        let active = VecDeque::from([a]);
        assert!(!all_active_both_inert(
            &active,
            &marks,
            &strictly_under_both,
            &parents,
            &children,
        ));
    }
}
#[test]
fn test_concurrent_sqlite_reconciles_do_not_deadlock_small_blocking_pool() {
    // Regression for nested `spawn_blocking` starvation: when `N >= max_blocking_threads`
    // distinct SQLite repositories reconcile concurrently, running the `!Send` `jj_lib`
    // walk on Tokio's blocking pool deadlocked against `SqliteMetadataStore`'s own
    // `spawn_blocking` calls. Dedicated bounded reconcile OS threads keep Tokio's blocking
    // pool free for SQLite work.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let meta = Arc::new(
            crate::store::SqliteMetadataStore::open(&dir.path().join("reconcile.db")).unwrap(),
        );
        let blobs =
            Arc::new(crate::store::LocalFsBlobStore::open(dir.path().join("blobs")).unwrap());
        let store = Arc::new(CompositeStore::new(meta, blobs));

        let repo_count = 4usize;
        let mut expected_heads = Vec::with_capacity(repo_count);
        for idx in 0..repo_count {
            let repo_id = format!("sqlite-concurrent-repo-{idx}");
            let project_id = format!("sqlite-concurrent-proj-{idx}");
            store
                .register_repo_in_project(&repo_id, Some(&project_id), None)
                .await
                .unwrap();

            let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
            let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
            let c1 = vec![0x10 + (idx as u8) * 2; 20];
            let c2 = vec![0x11 + (idx as u8) * 2; 20];
            store
                .put_commit(
                    &project_id,
                    &c1,
                    &make_test_proto_commit(&c1, c1[0], root_commit.clone()),
                )
                .await
                .unwrap();
            store
                .put_commit(
                    &project_id,
                    &c2,
                    &make_test_proto_commit(&c2, c2[0], root_commit),
                )
                .await
                .unwrap();

            let op1 = put_view_and_op(
                &store,
                &repo_id,
                vec![c1.clone()],
                vec![root_op.clone()],
                "branch-1",
                new_commit_predecessors(c1.clone()),
            )
            .await;
            let op2 = put_view_and_op(
                &store,
                &repo_id,
                vec![c2.clone()],
                vec![root_op.clone()],
                "branch-2",
                new_commit_predecessors(c2.clone()),
            )
            .await;
            store
                .update_op_heads(&repo_id, &[root_op], &op1)
                .await
                .unwrap();
            store.update_op_heads(&repo_id, &[], &op2).await.unwrap();
            expected_heads.push((repo_id, HashSet::from([c1, c2])));
        }

        let responses = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            futures::future::try_join_all(
                expected_heads
                    .iter()
                    .map(|(repo_id, _)| reconcile_repo_op_heads_proto(store.clone(), repo_id)),
            ),
        )
        .await
        .expect("concurrent SQLite reconciles must not deadlock small blocking pool")
        .unwrap();

        for ((repo_id, expected_commits), resp) in expected_heads.into_iter().zip(responses) {
            assert!(
                !resp.client_resolution_required && !resp.op_head.is_empty(),
                "SQLite reconcile for {repo_id} should merge cleanly, got {resp:?}"
            );
            let merged_op = store
                .get_operation(&repo_id, &resp.op_head)
                .await
                .unwrap()
                .unwrap();
            let merged_view = store
                .get_view(&repo_id, &merged_op.view_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
                expected_commits
            );
        }
    });
}

#[tokio::test]
async fn test_cancelled_reconcile_holds_repo_lock_and_slot_until_worker_exits() {
    let inner = Arc::new(MemoryMetadataStore::new());
    let setup_store = Arc::new(CompositeStore::new(
        inner.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));

    let repo_id = "repo-cancelled-reconcile-keeps-lock";
    let project_id = "proj-cancelled-reconcile-keeps-lock";
    setup_store
        .register_repo_in_project(repo_id, Some(project_id), None)
        .await
        .unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let c1 = vec![0x91; 20];
    let c2 = vec![0x92; 20];
    setup_store
        .put_commit(
            project_id,
            &c1,
            &make_test_proto_commit(&c1, c1[0], root_commit.clone()),
        )
        .await
        .unwrap();
    setup_store
        .put_commit(
            project_id,
            &c2,
            &make_test_proto_commit(&c2, c2[0], root_commit),
        )
        .await
        .unwrap();

    let op1 = put_view_and_op(
        &setup_store,
        repo_id,
        vec![c1.clone()],
        vec![root_op.clone()],
        "left",
        new_commit_predecessors(c1.clone()),
    )
    .await;
    let op2 = put_view_and_op(
        &setup_store,
        repo_id,
        vec![c2.clone()],
        vec![root_op.clone()],
        "right",
        new_commit_predecessors(c2.clone()),
    )
    .await;
    setup_store
        .update_op_heads(repo_id, &[root_op], &op1)
        .await
        .unwrap();
    setup_store
        .update_op_heads(repo_id, &[], &op2)
        .await
        .unwrap();

    // Attach the gate after setup so it pauses the first `get_operation` inside the
    // dedicated reconciliation worker thread rather than setup's `update_op_heads`.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let gated = Arc::new(CountingMetadataStore::with_first_op_read_gate(
        inner, entered_tx, release_rx,
    ));
    let store = Arc::new(CompositeStore::new(gated, Arc::new(MemoryBlobStore::new())));

    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let store_a = store.clone();
    let slots_a = slots.clone();
    let task_a = tokio::spawn(async move {
        reconcile_repo_op_heads_with_slots(
            store_a,
            repo_id,
            IndexWalkLimits::default(),
            MAX_OP_WALK_VISITED,
            slots_a,
        )
        .await
    });

    // Wait until the dedicated reconcile worker thread is paused inside `get_operation`.
    tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx)
        .await
        .expect("reconcile worker should enter get_operation")
        .unwrap();
    assert!(repo_reconcile_mutex(repo_id).try_lock().is_err());
    assert_eq!(slots.available_permits(), 0);

    // Cancel and drop the outer RPC task while the worker thread is still paused.
    task_a.abort();
    let _ = task_a.await;
    tokio::task::yield_now().await;

    // Both the per-repo mutex and global reconcile slot must remain held until the
    // orphaned worker finishes.
    assert!(
        repo_reconcile_mutex(repo_id).try_lock().is_err(),
        "cancelling caller future must not unlock per-repo mutex while worker is running"
    );
    assert_eq!(
        slots.available_permits(),
        0,
        "cancelling caller future must not release global reconcile slot while worker is running"
    );

    // A second reconcile caller for the same repo blocks behind the per-repo mutex rather
    // than launching a duplicate concurrent worker.
    let store_b = store.clone();
    let slots_b = slots.clone();
    let mut task_b = tokio::spawn(async move {
        reconcile_repo_op_heads_with_slots(
            store_b,
            repo_id,
            IndexWalkLimits::default(),
            MAX_OP_WALK_VISITED,
            slots_b,
        )
        .await
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut task_b)
            .await
            .is_err(),
        "second reconcile for same repo must wait until paused worker releases lock"
    );

    // Unblock the paused worker; once it finishes and drops its guards, the second caller
    // sees the converged single head and succeeds cleanly.
    release_tx.send(()).unwrap();
    let resp_b = tokio::time::timeout(std::time::Duration::from_secs(5), task_b)
        .await
        .expect("second reconcile should complete after first worker exits")
        .unwrap()
        .unwrap();
    assert!(!resp_b.client_resolution_required);
    assert!(!resp_b.op_head.is_empty());

    assert!(
        repo_reconcile_mutex(repo_id).try_lock().is_ok(),
        "per-repo mutex must be released after worker exits"
    );
    assert_eq!(
        slots.available_permits(),
        1,
        "global reconcile slot must be released after worker exits"
    );

    let merged_op = store
        .get_operation(repo_id, &resp_b.op_head)
        .await
        .unwrap()
        .unwrap();
    let merged_view = store
        .get_view(repo_id, &merged_op.view_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        HashSet::<Vec<u8>>::from_iter(merged_view.head_ids),
        HashSet::from([c1, c2])
    );
}

#[tokio::test]
async fn test_reconcile_concurrent_delete_and_reregister_other_project_fails_safely() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use jj_server_common::backend::TreeEntry;
    use jj_server_common::workspace::WorkspaceState;

    use crate::store::{BlobRecord, CommitId as StoreCommitId, OpId, StoreResult};

    #[derive(Clone, Copy)]
    enum SwapStage {
        PutView,
        PutOperation,
        CasOpHeads,
    }

    /// Deterministic fault-injection store that deletes `repo_id` from `proj-a` and
    /// re-registers it under `proj-b` right at `stage` during an active `ReconcileOpHeads`
    /// attempt.
    struct SwapProjectMidReconcileMeta {
        inner: MemoryMetadataStore,
        repo_id: String,
        old_project: String,
        new_project: String,
        stage: SwapStage,
        armed: AtomicBool,
        last_put_view_id: Mutex<Option<Vec<u8>>>,
    }

    impl SwapProjectMidReconcileMeta {
        async fn maybe_swap(&self, stage: SwapStage) -> StoreResult<()> {
            if std::mem::discriminant(&self.stage) == std::mem::discriminant(&stage)
                && self.armed.swap(false, Ordering::SeqCst)
            {
                self.inner
                    .delete_repository(&self.repo_id, Some(&self.old_project))
                    .await?;
                self.inner
                    .register_repo_in_project(&self.repo_id, &self.new_project, None)
                    .await?;
            }
            Ok(())
        }
    }

    #[async_trait]
    impl MetadataStore for SwapProjectMidReconcileMeta {
        fn backend_name(&self) -> &'static str {
            "swap_mid_reconcile_memory"
        }
        async fn register_project(&self, project_id: &str, name: Option<&str>) -> StoreResult<()> {
            self.inner.register_project(project_id, name).await
        }
        async fn is_project_registered(&self, project_id: &str) -> StoreResult<bool> {
            self.inner.is_project_registered(project_id).await
        }
        async fn get_repo_project_id(&self, repo_id: &str) -> StoreResult<Option<String>> {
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
        async fn delete_repository(
            &self,
            repo_id: &str,
            expected_project_id: Option<&str>,
        ) -> StoreResult<bool> {
            self.inner
                .delete_repository(repo_id, expected_project_id)
                .await
        }
        async fn get_commit(
            &self,
            project_id: &str,
            commit_id: &[u8],
        ) -> StoreResult<Option<ProtoCommit>> {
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
            commit: &ProtoCommit,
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
        ) -> StoreResult<Vec<StoreCommitId>> {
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
        ) -> StoreResult<(Vec<StoreCommitId>, Vec<u8>, bool)> {
            self.inner
                .list_commit_ids_since(project_id, since_token, limit)
                .await
        }
        async fn resolve_commit_id_prefix(
            &self,
            project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<StoreCommitId>> {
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
        async fn add_blob_replica_location(
            &self,
            blob_id: &[u8],
            location: &str,
        ) -> StoreResult<()> {
            self.inner
                .add_blob_replica_location(blob_id, location)
                .await
        }
        async fn get_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<ProtoOperation>> {
            self.inner.get_operation(repo_id, op_id).await
        }
        async fn get_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
        ) -> StoreResult<Option<ProtoOperation>> {
            self.inner
                .get_operation_for_project(repo_id, expected_project_id, op_id)
                .await
        }
        async fn put_operation(
            &self,
            repo_id: &str,
            op_id: &[u8],
            op: &ProtoOperation,
        ) -> StoreResult<()> {
            self.inner.put_operation(repo_id, op_id, op).await
        }
        async fn put_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            op_id: &[u8],
            op: &ProtoOperation,
            require_dependencies_exist: bool,
        ) -> StoreResult<()> {
            self.maybe_swap(SwapStage::PutOperation).await?;
            self.inner
                .put_operation_for_project(
                    repo_id,
                    expected_project_id,
                    op_id,
                    op,
                    require_dependencies_exist,
                )
                .await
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
        async fn resolve_operation_id_prefix_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            min_id: &[u8],
            max_id: &[u8],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .resolve_operation_id_prefix_for_project(
                    repo_id,
                    expected_project_id,
                    min_id,
                    max_id,
                )
                .await
        }
        async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<ProtoView>> {
            self.inner.get_view(repo_id, view_id).await
        }
        async fn get_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<Option<ProtoView>> {
            self.inner
                .get_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn has_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
        ) -> StoreResult<bool> {
            self.inner
                .has_view_for_project(repo_id, expected_project_id, view_id)
                .await
        }
        async fn put_view(
            &self,
            repo_id: &str,
            view_id: &[u8],
            view: &ProtoView,
        ) -> StoreResult<()> {
            self.inner.put_view(repo_id, view_id, view).await
        }
        async fn put_view_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &ProtoView,
        ) -> StoreResult<()> {
            *self.last_put_view_id.lock().unwrap() = Some(view_id.to_vec());
            self.maybe_swap(SwapStage::PutView).await?;
            self.inner
                .put_view_for_project(repo_id, expected_project_id, view_id, view)
                .await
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
        async fn update_op_heads_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            old_head_ids: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .update_op_heads_for_project(
                    repo_id,
                    expected_project_id,
                    old_head_ids,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn publish_operation_atomic(
            &self,
            repo_id: &str,
            view_id: &[u8],
            view: &ProtoView,
            op_id: &[u8],
            op: &ProtoOperation,
            old_ids: &[Vec<u8>],
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
                .await
        }
        #[allow(clippy::too_many_arguments)]
        async fn publish_operation_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            view_id: &[u8],
            view: &ProtoView,
            op_id: &[u8],
            op: &ProtoOperation,
            old_op_head_ids: &[Vec<u8>],
            require_dependencies_exist: bool,
        ) -> StoreResult<Vec<OpId>> {
            self.inner
                .publish_operation_for_project(
                    repo_id,
                    expected_project_id,
                    view_id,
                    view,
                    op_id,
                    op,
                    old_op_head_ids,
                    require_dependencies_exist,
                )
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
        async fn update_op_heads_cas_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            expected_exact_heads: &[Vec<u8>],
            new_head_id: &[u8],
            require_op_exists: bool,
        ) -> StoreResult<()> {
            self.maybe_swap(SwapStage::CasOpHeads).await?;
            self.inner
                .update_op_heads_cas_for_project(
                    repo_id,
                    expected_project_id,
                    expected_exact_heads,
                    new_head_id,
                    require_op_exists,
                )
                .await
        }
        async fn get_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<WorkspaceState>> {
            self.inner.get_workspace(repo_id, workspace_name).await
        }
        async fn get_repo_project_and_workspace(
            &self,
            repo_id: &str,
            workspace_name: &str,
        ) -> StoreResult<Option<(String, Option<WorkspaceState>)>> {
            self.inner
                .get_repo_project_and_workspace(repo_id, workspace_name)
                .await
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
        async fn put_workspace_cas_for_project(
            &self,
            expected_project_id: &str,
            workspace: &WorkspaceState,
            expected_operation_id: Option<&[u8]>,
            require_operation_exists: bool,
        ) -> StoreResult<()> {
            self.inner
                .put_workspace_cas_for_project(
                    expected_project_id,
                    workspace,
                    expected_operation_id,
                    require_operation_exists,
                )
                .await
        }
        async fn list_workspaces(&self, repo_id: &str) -> StoreResult<Vec<WorkspaceState>> {
            self.inner.list_workspaces(repo_id).await
        }
        async fn list_workspaces_page_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            after_workspace_name: Option<&str>,
            limit: usize,
            max_bytes: Option<usize>,
        ) -> StoreResult<(Vec<WorkspaceState>, bool)> {
            self.inner
                .list_workspaces_page_for_project(
                    repo_id,
                    expected_project_id,
                    after_workspace_name,
                    limit,
                    max_bytes,
                )
                .await
        }
        async fn delete_workspace(&self, repo_id: &str, workspace_name: &str) -> StoreResult<bool> {
            self.inner.delete_workspace(repo_id, workspace_name).await
        }
        async fn delete_workspace_for_project(
            &self,
            repo_id: &str,
            expected_project_id: &str,
            workspace_name: &str,
        ) -> StoreResult<bool> {
            self.inner
                .delete_workspace_for_project(repo_id, expected_project_id, workspace_name)
                .await
        }
    }

    let cases = [
        ("before_put_view", SwapStage::PutView),
        ("before_put_operation", SwapStage::PutOperation),
        ("before_cas_op_heads", SwapStage::CasOpHeads),
    ];

    for (label, stage) in cases {
        let repo_id = format!("repo-reconcile-rebind-{label}");
        let meta = Arc::new(SwapProjectMidReconcileMeta {
            inner: MemoryMetadataStore::new(),
            repo_id: repo_id.clone(),
            old_project: "proj-a".to_string(),
            new_project: "proj-b".to_string(),
            stage,
            armed: AtomicBool::new(false),
            last_put_view_id: Mutex::new(None),
        });
        let store = Arc::new(CompositeStore::new(
            meta.clone(),
            Arc::new(MemoryBlobStore::new()),
        ));
        store.register_project("proj-a", None).await.unwrap();
        store.register_project("proj-b", None).await.unwrap();
        store
            .register_repo_in_project(&repo_id, Some("proj-a"), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let c1 = vec![0x11; 20];
        let c2 = vec![0x22; 20];
        for cid in [&c1, &c2] {
            store
                .put_commit(
                    "proj-a",
                    cid,
                    &make_test_proto_commit(
                        cid,
                        cid[0],
                        jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                    ),
                )
                .await
                .unwrap();
        }

        let op_a = put_view_and_op(
            &store,
            &repo_id,
            vec![c1.clone()],
            vec![root_op.clone()],
            "branch a",
            new_commit_predecessors(c1),
        )
        .await;
        let op_b = put_view_and_op(
            &store,
            &repo_id,
            vec![c2.clone()],
            vec![root_op.clone()],
            "branch b",
            new_commit_predecessors(c2),
        )
        .await;
        store
            .update_op_heads(&repo_id, std::slice::from_ref(&root_op), &op_a)
            .await
            .unwrap();
        store.update_op_heads(&repo_id, &[], &op_b).await.unwrap();

        // Arm the mid-reconcile swap (`proj-a` -> `proj-b`) and run ReconcileOpHeads.
        meta.armed.store(true, Ordering::SeqCst);
        let err = reconcile_repo_op_heads_proto(store.clone(), &repo_id)
            .await
            .expect_err(&format!(
                "{label}: reconcile must fail when repo is re-bound"
            ));
        assert_eq!(
            err.code(),
            tonic::Code::FailedPrecondition,
            "{label}: expected FailedPrecondition, got {err:?}"
        );

        // Confirm repo now belongs to proj-b with clean state and zero leaked views/ops/commits.
        let attempted_view_id = meta
            .last_put_view_id
            .lock()
            .unwrap()
            .clone()
            .expect("reconcile should have attempted to persist merged view");
        assert!(
            meta.inner
                .get_view(&repo_id, &attempted_view_id)
                .await
                .unwrap()
                .is_none(),
            "{label}: merged proj-a view must not leak into proj-b repo"
        );
        assert_eq!(
            store
                .resolve_repo_project(&repo_id, "verify")
                .await
                .unwrap(),
            "proj-b",
            "{label}"
        );
        assert_eq!(
            store.get_op_heads(&repo_id).await.unwrap(),
            vec![root_op.clone()],
            "{label}: proj-b repo must retain clean [root] op_heads"
        );
        assert!(
            meta.inner
                .resolve_operation_id_prefix(
                    &repo_id,
                    &[0x00; jj_server_common::OPERATION_ID_LENGTH],
                    &[0xff; jj_server_common::OPERATION_ID_LENGTH],
                )
                .await
                .unwrap()
                .is_empty(),
            "{label}: no proj-a operations may leak into proj-b repo"
        );
        let (proj_b_commits, _) = store.list_commits("proj-b", &[], 100).await.unwrap();
        assert!(
            proj_b_commits.is_empty(),
            "{label}: no proj-a commits may leak into proj-b"
        );
    }
}
