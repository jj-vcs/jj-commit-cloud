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

use super::super::*;

#[tokio::test]
async fn test_concurrent_op_heads_preserve_siblings_even_after_race() {
    let store = CompositeStore::in_memory();
    store.register_repo("repo-1", None).await.unwrap();

    let root_op = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view_id = vec![0xaa; 16];
    store
        .put_view(
            "repo-1",
            &view_id,
            &View {
                head_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: Default::default(),
                local_bookmarks: Default::default(),
                remote_bookmarks: Default::default(),
            },
        )
        .await
        .unwrap();

    let make_op = || Operation {
        view_id: view_id.clone(),
        parents: vec![root_op.clone()],
        metadata: None,
        commit_predecessors: vec![],
        commit_predecessors_set: false,
    };
    let op_a = vec![0x10; 16];
    let op_b = vec![0x20; 16];
    store
        .put_operation("repo-1", &op_a, &make_op())
        .await
        .unwrap();
    store
        .put_operation("repo-1", &op_b, &make_op())
        .await
        .unwrap();

    // Agent A advances from [root] -> [op_a].
    let heads_after_a = store
        .update_op_heads("repo-1", std::slice::from_ref(&root_op), &op_a)
        .await
        .unwrap();
    assert_eq!(heads_after_a, vec![op_a.clone()]);

    // Agent B concurrently started from [root] and submits [op_b]; both [op_a, op_b] survive.
    let heads_after_b = store
        .update_op_heads("repo-1", std::slice::from_ref(&root_op), &op_b)
        .await
        .unwrap();
    assert_eq!(heads_after_b, vec![op_a.clone(), op_b.clone()]);

    // Reconciling [op_a, op_b] -> [op_c] collapses heads back to [op_c].
    let op_c = vec![0x30; 16];
    store
        .put_operation("repo-1", &op_c, &make_op())
        .await
        .unwrap();
    let heads_after_c = store
        .update_op_heads("repo-1", &[op_a, op_b], &op_c)
        .await
        .unwrap();
    assert_eq!(heads_after_c, vec![op_c]);
}

#[tokio::test]
async fn test_update_op_heads_retry_does_not_resurrect_superseded_and_preserves_ancestor_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let stores: [Arc<dyn MetadataStore>; 2] = [
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(SqliteMetadataStore::open(&dir.path().join("op_heads_retry.db")).unwrap()),
    ];

    for meta in stores {
        meta.register_repo("repo-retry", None).await.unwrap();
        let root_op = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let view_id = vec![0xaa; 16];
        let view = View {
            head_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        };
        meta.put_view("repo-retry", &view_id, &view).await.unwrap();

        let make_op = |parents: Vec<Vec<u8>>| Operation {
            view_id: view_id.clone(),
            parents,
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };

        let op_a = vec![0x11; 16];
        let op_b = vec![0x22; 16];
        meta.put_operation("repo-retry", &op_a, &make_op(vec![root_op.clone()]))
            .await
            .unwrap();
        meta.put_operation("repo-retry", &op_b, &make_op(vec![op_a.clone()]))
            .await
            .unwrap();

        // [root] -> [op_a] -> [op_b]
        let heads_a = meta
            .update_op_heads("repo-retry", std::slice::from_ref(&root_op), &op_a)
            .await
            .unwrap();
        assert_eq!(heads_a, vec![op_a.clone()], "{}", meta.backend_name());

        let heads_b = meta
            .update_op_heads("repo-retry", std::slice::from_ref(&op_a), &op_b)
            .await
            .unwrap();
        assert_eq!(heads_b, vec![op_b.clone()], "{}", meta.backend_name());

        // Retrying update_op_heads([root], op_a) after op_a was superseded by op_b must NOT
        // resurrect op_a as a divergent head.
        let retry_a = meta
            .update_op_heads("repo-retry", std::slice::from_ref(&root_op), &op_a)
            .await
            .unwrap();
        assert_eq!(retry_a, vec![op_b.clone()], "{}", meta.backend_name());
        assert_eq!(
            meta.get_op_heads("repo-retry").await.unwrap(),
            Some(vec![op_b.clone()]),
            "{}",
            meta.backend_name()
        );

        // Ancestor pruning: when both an ancestor (op_anc) and descendant (op_desc) are
        // concurrently present in current_heads and already published, calling
        // update_op_heads([op_anc, op_desc], op_desc) must still prune op_anc to [op_desc].
        meta.register_repo("repo-prune", None).await.unwrap();
        meta.put_view("repo-prune", &view_id, &view).await.unwrap();

        let op_anc = vec![0x33; 16];
        let op_desc = vec![0x44; 16];
        meta.put_operation("repo-prune", &op_anc, &make_op(vec![root_op.clone()]))
            .await
            .unwrap();
        meta.put_operation("repo-prune", &op_desc, &make_op(vec![op_anc.clone()]))
            .await
            .unwrap();

        meta.update_op_heads("repo-prune", std::slice::from_ref(&root_op), &op_anc)
            .await
            .unwrap();
        let divergent = meta
            .update_op_heads("repo-prune", &[], &op_desc)
            .await
            .unwrap();
        assert_eq!(
            divergent,
            vec![op_anc.clone(), op_desc.clone()],
            "{}",
            meta.backend_name()
        );

        let pruned = meta
            .update_op_heads("repo-prune", &[op_anc.clone(), op_desc.clone()], &op_desc)
            .await
            .unwrap();
        assert_eq!(pruned, vec![op_desc.clone()], "{}", meta.backend_name());
        assert_eq!(
            meta.get_op_heads("repo-prune").await.unwrap(),
            Some(vec![op_desc]),
            "{}",
            meta.backend_name()
        );
    }
}

#[test]
fn test_check_workspace_cas_precondition_normalizes_legacy_empty_operation_id_on_retry() {
    #[allow(deprecated)]
    let legacy_existing = WorkspaceState {
        repo_id: "repo-ws".to_string(),
        user: "alice".to_string(),
        workspace_name: "default".to_string(),
        commit_id: cc_common::ROOT_COMMIT_ID_BYTES.to_vec(),
        operation_id: Vec::new(),
        tree_id: cc_common::EMPTY_TREE_ID_BYTES.to_vec(),
        sparse_patterns: vec![String::new()],
        tree_ids: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
        conflict_labels: Vec::new(),
        sparse_patterns_set: true,
    };
    let mut normalized_retry = legacy_existing.clone();
    normalized_retry.operation_id = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();

    // Retried create (`expected_operation_id = Some(&[])`) against a legacy empty-op row
    // must succeed idempotently (`Ok(true)`) instead of raising CasConflict.
    assert!(
        check_workspace_cas_precondition(Some(&legacy_existing), &normalized_retry, Some(&[]))
            .unwrap()
    );

    // Retried CAS update with a stale expected_operation_id against an identical normalized
    // target also returns `Ok(true)` idempotently.
    assert!(
        check_workspace_cas_precondition(
            Some(&legacy_existing),
            &normalized_retry,
            Some(&[0x99; 16])
        )
        .unwrap()
    );

    // A genuinely different target (commit_id or mutable non-key user) with create-only
    // precondition still conflicts.
    let mut different_target = normalized_retry.clone();
    different_target.commit_id = vec![0xab; 20];
    assert!(matches!(
        check_workspace_cas_precondition(Some(&legacy_existing), &different_target, Some(&[])),
        Err(StoreError::CasConflict(_))
    ));

    let mut different_user = normalized_retry.clone();
    different_user.user = "agent-42".to_string();
    assert!(matches!(
        check_workspace_cas_precondition(Some(&legacy_existing), &different_user, Some(&[])),
        Err(StoreError::CasConflict(_))
    ));
    assert!(matches!(
        check_workspace_cas_precondition(
            Some(&legacy_existing),
            &different_user,
            Some(&[0x99; 16])
        ),
        Err(StoreError::CasConflict(_))
    ));
    // Updating `user` with a matching expected_operation_id proceeds with the write (`Ok(false)`).
    assert!(
        !check_workspace_cas_precondition(
            Some(&legacy_existing),
            &different_user,
            Some(&cc_common::ROOT_OPERATION_ID_BYTES),
        )
        .unwrap()
    );
}

#[tokio::test]
async fn test_composite_store_rejects_root_operation_id_as_new_op_head() {
    let dir = tempfile::tempdir().unwrap();
    let stores = [
        CompositeStore::in_memory(),
        CompositeStore::with_config(
            Arc::new(SqliteMetadataStore::open(&dir.path().join("root_guard.db")).unwrap()),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 0,
                validate_dependencies: false,
                ..Default::default()
            },
        ),
    ];

    let root_op = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let op_a = vec![0x11; cc_common::OPERATION_ID_LENGTH];
    for store in stores {
        store.register_repo("repo-root-guard", None).await.unwrap();
        store
            .put_operation(
                "repo-root-guard",
                &op_a,
                &Operation {
                    view_id: cc_common::ROOT_VIEW_ID_BYTES.to_vec(),
                    parents: vec![root_op.clone()],
                    metadata: None,
                    commit_predecessors: Vec::new(),
                    commit_predecessors_set: true,
                },
            )
            .await
            .unwrap();
        let advanced = store
            .update_op_heads("repo-root-guard", std::slice::from_ref(&root_op), &op_a)
            .await
            .unwrap();
        assert_eq!(advanced, vec![op_a.clone()]);

        assert!(matches!(
            store
                .update_op_heads("repo-root-guard", std::slice::from_ref(&op_a), &root_op)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .update_op_heads("repo-root-guard", &[], &root_op)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .compare_and_swap_op_heads(
                    "repo-root-guard",
                    std::slice::from_ref(&op_a),
                    &root_op,
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        let root_view = View {
            head_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        };
        let root_op_msg = Operation {
            view_id: cc_common::ROOT_VIEW_ID_BYTES.to_vec(),
            parents: vec![op_a.clone()],
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        assert!(matches!(
            store
                .publish_operation(
                    "repo-root-guard",
                    &cc_common::ROOT_VIEW_ID_BYTES,
                    &root_view,
                    &root_op,
                    &root_op_msg,
                    std::slice::from_ref(&op_a),
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert_eq!(
            store.get_op_heads("repo-root-guard").await.unwrap(),
            vec![op_a.clone()]
        );
    }
}

/// Parameterized contract suite exercising views, operations, atomic op-head transitions,
/// CAS, and workspace CRUD/pagination against any [`MetadataStore`] implementation.
pub(crate) async fn run_op_and_workspace_metadata_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-ops-proj-{}", &tag[..8]);
    let repo_id = format!("ct-ops-repo-{}", &tag[..8]);
    let missing_repo = format!("ct-ops-missing-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();

    let root_op = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view_id = vec![0xaa; cc_common::VIEW_ID_LENGTH];
    let view = View {
        head_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    assert!(!meta.has_view(&repo_id, &view_id).await.unwrap());
    meta.put_view(&repo_id, &view_id, &view).await.unwrap();
    assert!(meta.has_view(&repo_id, &view_id).await.unwrap());
    assert_eq!(
        meta.get_view(&repo_id, &view_id).await.unwrap(),
        Some(view.clone())
    );

    let make_op = |parents: Vec<Vec<u8>>, desc: &str| Operation {
        view_id: view_id.clone(),
        parents,
        metadata: Some(OperationMetadata {
            description: desc.to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    // Unregistered repo returns RepoNotFound on all op-head mutations.
    let op_a = vec![0x11; cc_common::OPERATION_ID_LENGTH];
    let op_b = vec![0x11, 0x22, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let op_m = vec![0x33; cc_common::OPERATION_ID_LENGTH];
    let op_a_msg = make_op(vec![root_op.clone()], "op_a");
    let op_b_msg = make_op(vec![root_op.clone()], "op_b");
    let op_m_msg = make_op(vec![op_a.clone(), op_b.clone()], "op_m");

    assert!(matches!(
        meta.update_op_heads(&missing_repo, std::slice::from_ref(&root_op), &op_a)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.publish_operation_atomic(
            &missing_repo,
            &view_id,
            &view,
            &op_a,
            &op_a_msg,
            std::slice::from_ref(&root_op),
        )
        .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.compare_and_swap_op_heads(&missing_repo, std::slice::from_ref(&root_op), &op_a)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));

    // Atomic publish_operation_atomic persists op and advances heads; sibling update preserves both.
    let heads1 = meta
        .publish_operation_atomic(
            &repo_id,
            &view_id,
            &view,
            &op_a,
            &op_a_msg,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(heads1, vec![op_a.clone()]);
    assert_eq!(
        meta.get_operation(&repo_id, &op_a).await.unwrap(),
        Some(op_a_msg.clone())
    );

    meta.put_operation(&repo_id, &op_b, &op_b_msg)
        .await
        .unwrap();
    let heads2 = meta
        .update_op_heads(&repo_id, std::slice::from_ref(&root_op), &op_b)
        .await
        .unwrap();
    assert_eq!(
        HashSet::<Vec<u8>>::from_iter(heads2),
        HashSet::from([op_a.clone(), op_b.clone()])
    );

    // Operation prefix resolution: ambiguous (`11`) vs single (`1122`).
    let (min_11, max_11) = hex_prefix_byte_bounds("11", cc_common::OPERATION_ID_LENGTH)
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.resolve_operation_id_prefix(&repo_id, &min_11, &max_11)
            .await
            .unwrap()
            .len(),
        2
    );
    let (min_1122, max_1122) = hex_prefix_byte_bounds("1122", cc_common::OPERATION_ID_LENGTH)
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.resolve_operation_id_prefix(&repo_id, &min_1122, &max_1122)
            .await
            .unwrap(),
        vec![op_b.clone()]
    );

    // Compare-and-swap op heads succeeds regardless of expected_old_ids order and rejects stale CAS.
    meta.put_operation(&repo_id, &op_m, &op_m_msg)
        .await
        .unwrap();
    assert!(matches!(
        meta.compare_and_swap_op_heads(&repo_id, std::slice::from_ref(&op_a), &op_m)
            .await,
        Err(StoreError::CasConflict(_))
    ));
    meta.compare_and_swap_op_heads(&repo_id, &[op_b.clone(), op_a.clone()], &op_m)
        .await
        .unwrap();
    let (p_check, heads_check) = meta.get_repo_project_and_op_heads(&repo_id).await.unwrap();
    assert_eq!(p_check, proj_id);
    assert_eq!(heads_check, vec![op_m.clone()]);

    // Retrying publish_operation_atomic on superseded op_a must not resurrect op_a.
    let retry_heads = meta
        .publish_operation_atomic(
            &repo_id,
            &view_id,
            &view,
            &op_a,
            &op_a_msg,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(retry_heads, vec![op_m.clone()]);

    // Workspaces: create-only CAS, idempotent retry, CAS mismatch, update, pagination, delete.
    let make_ws = |name: &str, user: &str, op_id: &[u8]| {
        #[allow(deprecated)]
        WorkspaceState {
            repo_id: repo_id.clone(),
            user: user.to_string(),
            workspace_name: name.to_string(),
            commit_id: cc_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: op_id.to_vec(),
            tree_id: cc_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        }
    };
    let ws1 = make_ws("ws-1", "alice", &op_a);
    let ws2 = make_ws("ws-2", "bob", &op_b);
    meta.put_workspace_cas(&ws1, Some(&[])).await.unwrap();
    // Idempotent retry with create-only precondition succeeds.
    meta.put_workspace_cas(&ws1, Some(&[])).await.unwrap();
    // Conflicting create-only fails with CasConflict.
    let ws1_v2 = make_ws("ws-1", "alice", &op_m);
    assert!(matches!(
        meta.put_workspace_cas(&ws1_v2, Some(&[])).await,
        Err(StoreError::CasConflict(_))
    ));
    // Matching expected_operation_id advances workspace state.
    meta.put_workspace_cas(&ws1_v2, Some(&op_a)).await.unwrap();
    meta.put_workspace_cas(&ws2, Some(&[])).await.unwrap();

    assert_eq!(
        meta.get_workspace(&repo_id, "ws-1").await.unwrap(),
        Some(ws1_v2.clone())
    );
    let (p1, more1) = meta
        .list_workspaces_page(&repo_id, None, 1, None)
        .await
        .unwrap();
    assert!(more1);
    assert_eq!(p1, vec![ws1_v2]);
    let (p2, more2) = meta
        .list_workspaces_page(&repo_id, Some("ws-1"), 10, None)
        .await
        .unwrap();
    assert!(!more2);
    assert_eq!(p2, vec![ws2]);
    assert!(meta.delete_workspace(&repo_id, "ws-1").await.unwrap());
    assert!(!meta.delete_workspace(&repo_id, "ws-1").await.unwrap());
}
