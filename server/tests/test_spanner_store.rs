// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use cc_common::backend::backend_service_server::BackendService;
use cc_common::backend::*;
use cc_common::op_store::*;
use jj_commit_cloud_server::backend::CommitCloudBackendService;
use jj_commit_cloud_server::store::{
    CompositeStore, IdPrefixResolution, MemoryBlobStore, MetadataStore, SpannerConnectConfig,
    SpannerMetadataStore, StoreError,
};

fn unique_db_id(prefix: &str) -> String {
    let max_prefix = 30 - 9; // '_' + 8 random hex chars within Spanner's 30-char DB ID limit
    let trimmed = &prefix[..prefix.len().min(max_prefix)];
    let db_id = format!("{trimmed}_{:08x}", rand::random::<u32>());
    debug_assert!(db_id.len() <= 30);
    db_id
}

#[tokio::test]
async fn test_spanner_metadata_store_end_to_end_entities_and_isolation() {
    let Some(emulator) = testutils::SpannerEmulatorGuard::start_or_skip(
        "test_spanner_metadata_store_end_to_end_entities_and_isolation",
        false,
    )
    .await
    else {
        return;
    };

    let cfg = SpannerConnectConfig {
        database: emulator.database_uri(&unique_db_id("cc_meta_test")),
        endpoint: Some(emulator.grpc_endpoint()),
        admin_endpoint: Some(emulator.rest_endpoint().to_string()),
        auto_migrate: true,
        emulator: true,
        ..Default::default()
    };
    let meta = Arc::new(SpannerMetadataStore::connect(&cfg).await.unwrap());
    let blobs = Arc::new(MemoryBlobStore::with_location("gs://test-bucket-uc1"));
    let store = Arc::new(CompositeStore::new(meta.clone(), blobs));

    store
        .register_repo("repo-alpha", Some("alpha"))
        .await
        .unwrap();
    store
        .register_repo("repo-beta", Some("beta"))
        .await
        .unwrap();

    // Repository display names are not globally unique; distinct repos may share a name.
    store
        .register_repo("repo-gamma", Some("alpha"))
        .await
        .unwrap();

    // Blob write + per-repo authorization isolation + replica location tracking.
    let file_id = vec![0xab; 20];
    store
        .put_file(
            "repo-alpha",
            &file_id,
            Bytes::from_static(b"spanner blob test"),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .get_file_range("repo-alpha", &file_id, 0, Some(7))
            .await
            .unwrap()
            .as_ref(),
        b"spanner"
    );
    assert!(matches!(
        store.get_file_range("repo-beta", &file_id, 0, None).await,
        Err(StoreError::ObjectNotFound { .. })
    ));

    meta.add_blob_replica_location(&file_id, "gs://test-bucket-ew1")
        .await
        .unwrap();
    let global_rec = meta
        .get_global_blob_record(&file_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        global_rec.primary_location.as_deref(),
        Some("gs://test-bucket-uc1")
    );
    assert_eq!(
        global_rec.replicated_locations,
        vec![
            "gs://test-bucket-uc1".to_string(),
            "gs://test-bucket-ew1".to_string()
        ]
    );

    // Symlink, interleaved Tree + TreeEntries, and Commit generation tracking.
    let sym_id = vec![0xcd; 20];
    store
        .put_symlink("repo-alpha", &sym_id, "../shared/config.toml")
        .await
        .unwrap();
    assert_eq!(
        store.get_symlink("repo-alpha", &sym_id).await.unwrap(),
        "../shared/config.toml"
    );

    let tree_id = vec![0xef; 20];
    let entries = vec![
        TreeEntry {
            name: "a_link".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
            }),
        },
        TreeEntry {
            name: "z_file.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: true,
                    copy_id: vec![],
                    size_bytes: None,
                })),
            }),
        },
    ];
    store
        .put_tree("repo-alpha", &tree_id, &entries)
        .await
        .unwrap();
    let read_entries = store.get_tree("repo-alpha", &tree_id).await.unwrap();
    let expected_entries = vec![
        TreeEntry {
            name: "a_link".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sym_id)),
            }),
        },
        TreeEntry {
            name: "z_file.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id,
                    executable: true,
                    copy_id: vec![],
                    size_bytes: Some(b"spanner blob test".len() as u64),
                })),
            }),
        },
    ];
    assert_eq!(read_entries, expected_entries);
    let (page1, next_tok) = store
        .get_tree_page("repo-alpha", &tree_id, "", 1)
        .await
        .unwrap();
    assert_eq!(page1.len(), 1);
    assert_eq!(next_tok, "a_link");
    let (page2, next_tok2) = store
        .get_tree_page("repo-alpha", &tree_id, &next_tok, 1)
        .await
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert!(next_tok2.is_empty());

    let c1_id = vec![0x01; 20];
    let c1 = Commit {
        commit_id: c1_id.clone(),
        change_id: vec![0x91; 16],
        parent_commit_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![tree_id.clone()],
        description: "first commit\n".to_string(),
        author: None,
        committer: None,
        predecessors: vec![],
        conflict_labels: vec![],
        secure_sig: None,
        raw_git_commit: vec![],
        external_ids: [("git-sha1".to_string(), c1_id.clone())]
            .into_iter()
            .collect(),
    };
    store.put_commit("repo-alpha", &c1_id, &c1).await.unwrap();

    // Immutable insert-only semantics: re-inserting an existing CommitId cannot mutate it.
    let mut forged = c1.clone();
    forged.description = "forged overwrite attempt\n".to_string();
    store
        .put_commit("repo-alpha", &c1_id, &forged)
        .await
        .unwrap();
    let stored_c1 = store.get_commit("repo-alpha", &c1_id).await.unwrap();
    assert_eq!(stored_c1.description, "first commit\n");
    assert_eq!(
        stored_c1.external_ids.get("git-sha1"),
        Some(&c1_id),
        "external_ids map should round-trip through Spanner"
    );
    assert_eq!(
        meta.get_commit_generation("repo-alpha", &c1_id)
            .await
            .unwrap(),
        Some(1)
    );

    let c2_id = vec![0x02; 20];
    let mut c2 = c1.clone();
    c2.commit_id = c2_id.clone();
    c2.change_id = vec![0xa2; 16];
    c2.parent_commit_ids = vec![c1_id.clone()];
    c2.external_ids.clear();
    store.put_commit("repo-alpha", &c2_id, &c2).await.unwrap();
    assert_eq!(
        meta.get_commit_generation("repo-alpha", &c2_id)
            .await
            .unwrap(),
        Some(2)
    );

    // Commit and ChangeId (`z-k` reverse-hex: 0x91 -> "qy") prefix resolution on Spanner.
    assert_eq!(
        store
            .resolve_commit_prefix("repo-alpha", "0")
            .await
            .unwrap(),
        IdPrefixResolution::AmbiguousMatch
    );
    assert_eq!(
        store
            .resolve_commit_prefix("repo-alpha", "0101")
            .await
            .unwrap(),
        IdPrefixResolution::SingleMatch(c1_id.clone())
    );
    let backend = CommitCloudBackendService::new(store.clone());
    let change_resp = backend
        .resolve_change_prefix(tonic::Request::new(ResolveChangePrefixRequest {
            project_id: "repo-alpha".to_string(),
            prefix: "qyqy".to_string(),
            max_results: 10,
            repo_id: None,
            visible_head_ids: vec![c2_id.clone()],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        change_resp.status,
        ObjectPrefixStatus::ObjectPrefixSingleMatch as i32
    );
    assert_eq!(change_resp.matched_change_id, vec![0x91; 16]);
    assert_eq!(change_resp.commit_ids, vec![c1_id]);
    assert!(!change_resp.truncated);

    // Operation prefix range scans (even and odd hex nibble lengths).
    let view_id = vec![0x55; 16];
    store
        .put_view(
            "repo-alpha",
            &view_id,
            &View {
                head_ids: vec![c2_id],
                wc_commit_ids: Default::default(),
                local_bookmarks: Default::default(),
                remote_bookmarks: Default::default(),
            },
        )
        .await
        .unwrap();

    let op1_id = hex::decode("a7b10000000000000000000000000001").unwrap();
    let op2_id = hex::decode("a7b20000000000000000000000000002").unwrap();
    let op = Operation {
        view_id,
        parents: vec![cc_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: vec![],
        commit_predecessors_set: false,
    };
    store
        .put_operation("repo-alpha", &op1_id, &op)
        .await
        .unwrap();
    store
        .put_operation("repo-alpha", &op2_id, &op)
        .await
        .unwrap();

    assert_eq!(
        store
            .resolve_operation_prefix("repo-alpha", "a7b")
            .await
            .unwrap(),
        IdPrefixResolution::AmbiguousMatch
    );
    assert_eq!(
        store
            .resolve_operation_prefix("repo-alpha", "a7b1")
            .await
            .unwrap(),
        IdPrefixResolution::SingleMatch(op1_id)
    );
}

#[tokio::test]
async fn test_spanner_concurrent_op_heads_under_fault_injection_preserves_all_siblings() {
    let Some(emulator) = testutils::SpannerEmulatorGuard::start_or_skip(
        "test_spanner_concurrent_op_heads_under_fault_injection_preserves_all_siblings",
        true,
    )
    .await
    else {
        return;
    };

    let cfg = SpannerConnectConfig {
        database: emulator.database_uri(&unique_db_id("cc_fault_test")),
        endpoint: Some(emulator.grpc_endpoint()),
        admin_endpoint: Some(emulator.rest_endpoint().to_string()),
        auto_migrate: true,
        emulator: true,
        ..Default::default()
    };
    let meta = Arc::new(SpannerMetadataStore::connect(&cfg).await.unwrap());
    let store = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));

    store.register_repo("race-repo", None).await.unwrap();
    let root_op = cc_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view_id = vec![0x77; 16];
    store
        .put_view(
            "race-repo",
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

    let worker_count = 10usize;
    let mut expected_ops = Vec::with_capacity(worker_count);
    for i in 0..worker_count {
        let mut op_id = vec![0u8; 16];
        op_id[0] = 0x80;
        op_id[15] = (i + 1) as u8;
        let op = Operation {
            view_id: view_id.clone(),
            parents: vec![root_op.clone()],
            metadata: None,
            commit_predecessors: vec![],
            commit_predecessors_set: false,
        };
        store.put_operation("race-repo", &op_id, &op).await.unwrap();
        expected_ops.push(op_id);
    }

    // All 10 workers race concurrently from [root_op] under emulator transaction-abort injection.
    let barrier = Arc::new(tokio::sync::Barrier::new(worker_count));
    let mut handles = Vec::with_capacity(worker_count);
    for op_id in expected_ops.clone() {
        let store_cloned = store.clone();
        let barrier_cloned = barrier.clone();
        let root_cloned = root_op.clone();
        handles.push(tokio::spawn(async move {
            barrier_cloned.wait().await;
            store_cloned
                .update_op_heads("race-repo", &[root_cloned], &op_id)
                .await
                .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let final_heads = store.get_op_heads("race-repo").await.unwrap();
    let final_set: HashSet<Vec<u8>> = final_heads.iter().cloned().collect();
    let expected_set: HashSet<Vec<u8>> = expected_ops.iter().cloned().collect();
    assert_eq!(final_set, expected_set);

    // Reconcile all 10 divergent heads into a single merged operation head.
    let merged_op = vec![0xfe; 16];
    store
        .put_operation(
            "race-repo",
            &merged_op,
            &Operation {
                view_id,
                parents: expected_ops.clone(),
                metadata: None,
                commit_predecessors: vec![],
                commit_predecessors_set: false,
            },
        )
        .await
        .unwrap();
    let collapsed = store
        .update_op_heads("race-repo", &expected_ops, &merged_op)
        .await
        .unwrap();
    assert_eq!(collapsed, vec![merged_op]);
}

#[tokio::test]
async fn test_spanner_shared_project_deduplicates_objects_and_paginates_list_commits() {
    let Some(emulator) = testutils::SpannerEmulatorGuard::start_or_skip(
        "test_spanner_shared_project_deduplicates_objects_and_paginates_list_commits",
        false,
    )
    .await
    else {
        return;
    };

    let cfg = SpannerConnectConfig {
        database: emulator.database_uri(&unique_db_id("cc_project_split")),
        endpoint: Some(emulator.grpc_endpoint()),
        admin_endpoint: Some(emulator.rest_endpoint().to_string()),
        auto_migrate: true,
        emulator: true,
        ..Default::default()
    };
    let meta = Arc::new(SpannerMetadataStore::connect(&cfg).await.unwrap());
    let store = CompositeStore::new(meta, Arc::new(MemoryBlobStore::new()));

    store
        .register_project("shared-proj", Some("Monorepo Alpha"))
        .await
        .unwrap();
    store
        .register_repo_in_project("agent-1", Some("shared-proj"), None)
        .await
        .unwrap();
    store
        .register_repo_in_project("agent-2", Some("shared-proj"), None)
        .await
        .unwrap();
    store
        .register_repo_in_project("other-agent", Some("isolated-proj"), None)
        .await
        .unwrap();

    for idx in 1u8..=5u8 {
        let mut cid = vec![0u8; 20];
        cid[19] = idx;
        let commit = Commit {
            commit_id: cid.clone(),
            change_id: vec![idx; 16],
            parent_commit_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
            description: format!("commit {idx}\n"),
            author: None,
            committer: None,
            predecessors: vec![],
            conflict_labels: vec![],
            secure_sig: None,
            raw_git_commit: vec![],
            external_ids: Default::default(),
        };
        store.put_commit("agent-1", &cid, &commit).await.unwrap();
    }

    // Sibling repository `agent-2` in `shared-proj` reads and paginates all 5 commits,
    // while `other-agent` in `isolated-proj` sees zero commits.
    let (page1, tok1, sync1) = store
        .list_commits_with_sync("agent-2", &[], 2, &[])
        .await
        .unwrap();
    assert_eq!(page1.len(), 2);
    assert!(!tok1.is_empty());
    assert!(!sync1.is_empty());
    let (page2, tok2) = store.list_commits("agent-2", &tok1, 2).await.unwrap();
    assert_eq!(page2.len(), 2);
    assert!(!tok2.is_empty());
    let (page3, tok3) = store.list_commits("agent-2", &tok2, 2).await.unwrap();
    assert_eq!(page3.len(), 1);
    assert!(tok3.is_empty());

    // Incremental `since_token` sync returns 0 rows until a 6th commit is written.
    let (delta_empty, _, sync2) = store
        .list_commits_with_sync("agent-2", &[], 10, &sync1)
        .await
        .unwrap();
    assert!(delta_empty.is_empty());

    let mut c6_id = vec![0u8; 20];
    c6_id[19] = 6;
    store
        .put_commit(
            "agent-1",
            &c6_id,
            &Commit {
                commit_id: c6_id.clone(),
                change_id: vec![6; 16],
                parent_commit_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                root_tree_id: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
                description: "commit 6\n".to_string(),
                author: None,
                committer: None,
                predecessors: vec![],
                conflict_labels: vec![],
                secure_sig: None,
                raw_git_commit: vec![],
                external_ids: Default::default(),
            },
        )
        .await
        .unwrap();
    let (delta_new, delta_next, _) = store
        .list_commits_with_sync("agent-2", &[], 10, &sync2)
        .await
        .unwrap();
    assert_eq!(delta_new, vec![c6_id]);
    assert!(delta_next.is_empty());

    let (isolated_list, _) = store.list_commits("other-agent", &[], 10).await.unwrap();
    assert!(isolated_list.is_empty());

    // Verify interleaved `Workspaces` persistence on Spanner (including multi-tree conflict roots).
    let ws_op_id = vec![0x11; 16];
    let ws_op_id_2 = vec![0x22; 16];
    for op_id in [&ws_op_id, &ws_op_id_2] {
        store
            .put_operation(
                "agent-1",
                op_id,
                &Operation {
                    view_id: cc_common::ROOT_VIEW_ID_BYTES.to_vec(),
                    parents: vec![cc_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    #[allow(deprecated)]
    let ws = cc_common::workspace::WorkspaceState {
        repo_id: "agent-1".to_string(),
        user: "bot@example.com".to_string(),
        workspace_name: "sandbox-01".to_string(),
        commit_id: vec![0x05; 20],
        operation_id: ws_op_id.clone(),
        tree_id: vec![0xaa; 20],
        sparse_patterns: vec!["crates/core".to_string(), "crates/api".to_string()],
        tree_ids: vec![vec![0xaa; 20], vec![0xbb; 20], vec![0xcc; 20]],
        conflict_labels: Vec::new(),
        sparse_patterns_set: true,
    };
    // Create-only CAS succeeds on insert and is idempotent on exact retry.
    store.put_workspace_cas(&ws, Some(&[])).await.unwrap();
    store.put_workspace_cas(&ws, Some(&[])).await.unwrap();
    let fetched_ws = store
        .get_workspace("agent-1", "sandbox-01")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched_ws, ws);

    // Create-only CAS with a differing mutable `user` must return CasConflict rather than
    // succeeding as an idempotent retry, and stale-op CAS changing `user` also conflicts.
    let mut updated_user_ws = ws.clone();
    updated_user_ws.user = "agent-42".to_string();
    assert!(matches!(
        store.put_workspace_cas(&updated_user_ws, Some(&[])).await,
        Err(StoreError::CasConflict(_))
    ));
    assert!(matches!(
        store
            .put_workspace_cas(&updated_user_ws, Some(&ws_op_id_2))
            .await,
        Err(StoreError::CasConflict(_))
    ));
    assert_eq!(
        store.get_workspace("agent-1", "sandbox-01").await.unwrap(),
        Some(ws.clone())
    );

    // Valid-op CAS updates `user` in place without creating a second record (both on the same
    // operation_id and when advancing operation_id together with `user`).
    store
        .put_workspace_cas(&updated_user_ws, Some(&ws_op_id))
        .await
        .unwrap();
    let fetched_updated = store
        .get_workspace("agent-1", "sandbox-01")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched_updated, updated_user_ws);
    assert_eq!(store.list_workspaces("agent-1").await.unwrap().len(), 1);

    let mut advanced_ws = updated_user_ws;
    advanced_ws.user = "alice@example.com".to_string();
    advanced_ws.operation_id = ws_op_id_2.clone();
    assert!(matches!(
        store
            .put_workspace_cas(&advanced_ws, Some(&ws_op_id_2))
            .await,
        Err(StoreError::CasConflict(_))
    ));
    store
        .put_workspace_cas(&advanced_ws, Some(&ws_op_id))
        .await
        .unwrap();
    store
        .put_workspace_cas(&advanced_ws, Some(&ws_op_id))
        .await
        .unwrap();
    assert_eq!(
        store.get_workspace("agent-1", "sandbox-01").await.unwrap(),
        Some(advanced_ws)
    );
    assert_eq!(store.list_workspaces("agent-1").await.unwrap().len(), 1);

    assert!(
        store
            .delete_workspace("agent-1", "sandbox-01")
            .await
            .unwrap()
    );
    assert!(store.list_workspaces("agent-1").await.unwrap().is_empty());

    // Deleting an absent workspace and running non-empty expected-op CAS against a missing row
    // both roll back cleanly without recreating the record.
    assert!(
        !store
            .delete_workspace("agent-1", "sandbox-01")
            .await
            .unwrap()
    );
    assert!(matches!(
        store.put_workspace_cas(&ws, Some(&ws_op_id)).await,
        Err(StoreError::CasConflict(_))
    ));
    assert!(
        store
            .get_workspace("agent-1", "sandbox-01")
            .await
            .unwrap()
            .is_none()
    );

    // Verify `list_workspaces_page` keyset pagination orders strictly by `WorkspaceName ASC`
    // across varied `user` values, handles exact page boundaries, and returns empty pages past
    // the end.
    assert_eq!(
        store
            .list_workspaces_page("agent-1", None, 0, None)
            .await
            .unwrap(),
        (Vec::new(), false)
    );
    let page_entries = [
        ("Bob@example.com", "z"),
        ("alice@example.com", "ws.dot"),
        ("", "anon-b"),
        ("agent-42", "ws-dash"),
        ("", "anon-a"),
        ("Bob@example.com", "A"),
    ];
    for (user, ws_name) in page_entries {
        let mut entry_ws = ws.clone();
        entry_ws.user = user.to_string();
        entry_ws.workspace_name = ws_name.to_string();
        store.put_workspace(&entry_ws).await.unwrap();
    }
    let expected_ws_keys = vec![
        ("Bob@example.com".to_string(), "A".to_string()),
        ("".to_string(), "anon-a".to_string()),
        ("".to_string(), "anon-b".to_string()),
        ("agent-42".to_string(), "ws-dash".to_string()),
        ("alice@example.com".to_string(), "ws.dot".to_string()),
        ("Bob@example.com".to_string(), "z".to_string()),
    ];
    let all_ws = store.list_workspaces("agent-1").await.unwrap();
    let all_ws_keys: Vec<(String, String)> = all_ws
        .iter()
        .map(|w| (w.user.clone(), w.workspace_name.clone()))
        .collect();
    assert_eq!(all_ws_keys, expected_ws_keys);

    for page_size in [1usize, 2, 3, 4, 6] {
        let mut collected = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let (page, has_more) = store
                .list_workspaces_page("agent-1", cursor.as_deref(), page_size, None)
                .await
                .unwrap();
            assert!(page.len() <= page_size);
            if let Some(last) = page.last() {
                cursor = Some(last.workspace_name.clone());
            }
            collected.extend(page);
            if !has_more {
                break;
            }
        }
        assert_eq!(
            collected, all_ws,
            "keyset pagination mismatch for page_size={page_size}"
        );
    }

    let (after_anon_a, has_more_after_anon_a) = store
        .list_workspaces_page("agent-1", Some("anon-a"), 2, None)
        .await
        .unwrap();
    assert!(has_more_after_anon_a);
    let after_anon_a_keys: Vec<(&str, &str)> = after_anon_a
        .iter()
        .map(|w| (w.user.as_str(), w.workspace_name.as_str()))
        .collect();
    assert_eq!(
        after_anon_a_keys,
        vec![("", "anon-b"), ("agent-42", "ws-dash")]
    );

    let (last_page, has_more_last) = store
        .list_workspaces_page("agent-1", Some("ws.dot"), 1, None)
        .await
        .unwrap();
    assert!(!has_more_last);
    assert_eq!(
        last_page
            .iter()
            .map(|w| (w.user.as_str(), w.workspace_name.as_str()))
            .collect::<Vec<_>>(),
        vec![("Bob@example.com", "z")]
    );
    assert_eq!(
        store
            .list_workspaces_page("agent-1", Some("z"), 5, None)
            .await
            .unwrap(),
        (Vec::new(), false)
    );
    assert_eq!(
        store
            .list_workspaces_page("agent-1", Some("zz"), 5, None)
            .await
            .unwrap(),
        (Vec::new(), false)
    );
    let (byte_capped, has_more_capped) = store
        .list_workspaces_page("agent-1", None, 10, Some(1))
        .await
        .unwrap();
    assert_eq!(byte_capped.len(), 1);
    assert_eq!(byte_capped[0].workspace_name, "A");
    assert!(has_more_capped);
}

#[tokio::test]
async fn test_spanner_large_tree_over_4000_entries_stages_and_preserves_ready_state() {
    let Some(emulator) = testutils::SpannerEmulatorGuard::start_or_skip(
        "test_spanner_large_tree_over_4000_entries_stages_and_preserves_ready_state",
        false,
    )
    .await
    else {
        return;
    };

    let cfg = SpannerConnectConfig {
        database: emulator.database_uri(&unique_db_id("cc_large_tree")),
        endpoint: Some(emulator.grpc_endpoint()),
        admin_endpoint: Some(emulator.rest_endpoint().to_string()),
        auto_migrate: true,
        emulator: true,
        ..Default::default()
    };
    let meta = Arc::new(SpannerMetadataStore::connect(&cfg).await.unwrap());
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));

    store
        .register_repo_in_project("wide-repo", Some("wide-proj"), None)
        .await
        .unwrap();
    let file_id = vec![0x42; 20];
    let payload = Bytes::from_static(b"shared leaf content");
    store
        .put_file("wide-repo", &file_id, payload.clone())
        .await
        .unwrap();

    // 4,500 entries exceeds SpannerMetadataStore's 4,000-entry single-batch cap, exercising
    // multi-chunk staging and Ready=true finalization.
    let entry_count = 4_500usize;
    let entries: Vec<TreeEntry> = (0..entry_count)
        .map(|i| TreeEntry {
            name: format!("file_{i:05}.txt"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: vec![],
                    size_bytes: Some(payload.len() as u64),
                })),
            }),
        })
        .collect();

    let large_tree_id = vec![0x7e; 20];
    store
        .put_tree("wide-repo", &large_tree_id, &entries)
        .await
        .unwrap();

    assert!(
        meta.find_existing_trees("wide-proj", std::slice::from_ref(&large_tree_id))
            .await
            .unwrap()
            .contains(&large_tree_id)
    );
    let fetched = store.get_tree("wide-repo", &large_tree_id).await.unwrap();
    assert_eq!(fetched.len(), entry_count);
    assert_eq!(fetched[0].name, "file_00000.txt");
    assert_eq!(fetched[entry_count - 1].name, "file_04499.txt");

    let (page1, tok1) = store
        .get_tree_page("wide-repo", &large_tree_id, "", 2_500)
        .await
        .unwrap();
    assert_eq!(page1.len(), 2_500);
    assert!(!tok1.is_empty());
    let (page2, tok2) = store
        .get_tree_page("wide-repo", &large_tree_id, &tok1, 2_500)
        .await
        .unwrap();
    assert_eq!(page2.len(), 2_000);
    assert!(tok2.is_empty());

    // Re-uploading a ready >4,000-entry tree must skip without flipping Ready to false or
    // hiding the tree from concurrent readers.
    let store_reader = store.clone();
    let meta_reader = meta.clone();
    let tree_for_reader = large_tree_id.clone();
    let reader_task = tokio::spawn(async move {
        for _ in 0..10 {
            assert!(
                meta_reader
                    .find_existing_trees("wide-proj", std::slice::from_ref(&tree_for_reader))
                    .await
                    .unwrap()
                    .contains(&tree_for_reader)
            );
            let (page, _) = store_reader
                .get_tree_page("wide-repo", &tree_for_reader, "", 16)
                .await
                .unwrap();
            assert_eq!(page.len(), 16);
        }
    });

    for _ in 0..5 {
        store
            .put_tree("wide-repo", &large_tree_id, &entries)
            .await
            .unwrap();
    }
    reader_task.await.unwrap();

    // Direct MetadataStore re-upload with altered entries is skipped because Ready = TRUE.
    let mut altered = entries.clone();
    altered[0].name = "file_00000_mutated.txt".to_string();
    meta.put_tree("wide-proj", &large_tree_id, &altered)
        .await
        .unwrap();
    let after_reupload = store.get_tree("wide-repo", &large_tree_id).await.unwrap();
    assert_eq!(after_reupload[0].name, "file_00000.txt");

    // Shared project IDs resolve directly in CompositeStore even when no repository carries the
    // project's ID as its RepoId.
    assert!(meta.is_project_registered("wide-proj").await.unwrap());
    assert!(
        !meta
            .is_project_registered("nonexistent-proj")
            .await
            .unwrap()
    );
    let via_project = store.get_tree("wide-proj", &large_tree_id).await.unwrap();
    assert_eq!(via_project.len(), entry_count);
}

#[tokio::test]
async fn test_spanner_sharded_commits_by_inserted_at_orders_and_paginates_across_shards() {
    use jj_commit_cloud_server::store::spannerstore::{
        COMMIT_INSERTED_AT_SHARDS, commit_inserted_at_shard,
    };

    fn make_other_commit(counter_val: &mut u32, label: &str) -> (Vec<u8>, Commit) {
        let id_num = *counter_val;
        *counter_val += 1;
        let mut cid = vec![0u8; cc_common::COMMIT_ID_LENGTH];
        cid[0] = 0xee;
        cid[16..20].copy_from_slice(&id_num.to_be_bytes());
        let mut change_id = vec![0u8; cc_common::CHANGE_ID_LENGTH];
        change_id[0] = 0xee;
        change_id[12..16].copy_from_slice(&id_num.to_be_bytes());
        let commit = Commit {
            commit_id: cid.clone(),
            change_id,
            parent_commit_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
            description: format!("other project commit {label}\n"),
            ..Default::default()
        };
        (cid, commit)
    }

    let Some(emulator) = testutils::SpannerEmulatorGuard::start_or_skip(
        "test_spanner_sharded_commits_by_inserted_at_orders_and_paginates_across_shards",
        false,
    )
    .await
    else {
        return;
    };

    let cfg = SpannerConnectConfig {
        database: emulator.database_uri(&unique_db_id("cc_shard_idx")),
        endpoint: Some(emulator.grpc_endpoint()),
        admin_endpoint: Some(emulator.rest_endpoint().to_string()),
        auto_migrate: true,
        emulator: true,
        ..Default::default()
    };
    let meta = Arc::new(SpannerMetadataStore::connect(&cfg).await.unwrap());
    let store = CompositeStore::new(meta.clone(), Arc::new(MemoryBlobStore::new()));

    store
        .register_project("sharded-proj", Some("Sharded Index Proj"))
        .await
        .unwrap();
    store
        .register_repo_in_project("sharded-repo", Some("sharded-proj"), None)
        .await
        .unwrap();
    store
        .register_project("other-proj", Some("Other Sharded Proj"))
        .await
        .unwrap();
    store
        .register_repo_in_project("other-repo", Some("other-proj"), None)
        .await
        .unwrap();

    let other_empty_watermark = meta.current_commit_watermark("other-proj").await.unwrap();
    let mut other_ids: Vec<Vec<u8>> = Vec::new();
    let mut other_counter = 10_000u32;
    let (other_initial_cid, other_initial_commit) =
        make_other_commit(&mut other_counter, "initial");
    store
        .put_commit("other-repo", &other_initial_cid, &other_initial_commit)
        .await
        .unwrap();
    other_ids.push(other_initial_cid);

    // Empty project returns epoch watermark and empty results for both limit == 0 and limit > 0,
    // even when another project already has commits in CommitsByInsertedAt.
    let empty_watermark = meta.current_commit_watermark("sharded-proj").await.unwrap();
    assert_eq!(empty_watermark, other_empty_watermark);
    assert_eq!(
        meta.list_commit_ids_since("sharded-proj", &empty_watermark, 0)
            .await
            .unwrap(),
        (Vec::new(), empty_watermark.clone(), false)
    );
    assert_eq!(
        meta.list_commit_ids_since("sharded-proj", &empty_watermark, 10)
            .await
            .unwrap(),
        (Vec::new(), empty_watermark.clone(), false)
    );

    // Pick 20 commit IDs guaranteed to cover every shard in 0..COMMIT_INSERTED_AT_SHARDS
    // (1 commit per shard, plus 4 extra commits across distinct shards). Use a high leading
    // byte (0x80) so later delta commits with a smaller leading byte (0x10) still satisfy
    // InsertedAt > @ts even though CommitId < @after_id.
    let mut selected_ids: Vec<Vec<u8>> = Vec::with_capacity(20);
    let mut covered_shards: HashSet<i64> = HashSet::new();
    let mut counter = 1u32;
    while covered_shards.len() < COMMIT_INSERTED_AT_SHARDS as usize {
        let mut cid = vec![0u8; cc_common::COMMIT_ID_LENGTH];
        cid[0] = 0x80;
        cid[16..20].copy_from_slice(&counter.to_be_bytes());
        counter += 1;
        let shard = commit_inserted_at_shard(&cid);
        if covered_shards.insert(shard) {
            selected_ids.push(cid);
        }
    }
    let mut extra_shards: HashSet<i64> = HashSet::new();
    while extra_shards.len() < 4 {
        let mut cid = vec![0u8; cc_common::COMMIT_ID_LENGTH];
        cid[0] = 0x80;
        cid[16..20].copy_from_slice(&counter.to_be_bytes());
        counter += 1;
        let shard = commit_inserted_at_shard(&cid);
        if extra_shards.insert(shard) {
            selected_ids.push(cid);
        }
    }
    assert_eq!(covered_shards.len(), COMMIT_INSERTED_AT_SHARDS as usize);
    assert_eq!(extra_shards.len(), 4);
    assert_eq!(selected_ids.len(), COMMIT_INSERTED_AT_SHARDS as usize + 4);

    for (idx, cid) in selected_ids.iter().enumerate() {
        let mut change_id = vec![0u8; cc_common::CHANGE_ID_LENGTH];
        change_id[12..16].copy_from_slice(&(idx as u32 + 1).to_be_bytes());
        let commit = Commit {
            commit_id: cid.clone(),
            change_id,
            parent_commit_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
            description: format!("sharded commit {idx}\n"),
            ..Default::default()
        };
        store
            .put_commit("sharded-repo", cid, &commit)
            .await
            .unwrap();
    }

    // Seed newer commits in another project landing on overlapping shards to verify cross-project
    // isolation in current_commit_watermark and list_commit_ids_since.
    let mut other_overlap_shards: HashSet<i64> = HashSet::new();
    while other_overlap_shards.len() < extra_shards.len() {
        let (cid, commit) = make_other_commit(&mut other_counter, "overlap");
        let shard = commit_inserted_at_shard(&cid);
        if extra_shards.contains(&shard) && other_overlap_shards.insert(shard) {
            store.put_commit("other-repo", &cid, &commit).await.unwrap();
            other_ids.push(cid);
        }
    }

    // limit == 0 on a non-empty delta still short-circuits with the original token and has_more == false.
    assert_eq!(
        meta.list_commit_ids_since("sharded-proj", &empty_watermark, 0)
            .await
            .unwrap(),
        (Vec::new(), empty_watermark.clone(), false)
    );

    // Single unbounded scan across all 16 shards returns all 20 commits in (InsertedAt, CommitId) order.
    let (full_order, full_watermark, full_has_more) = meta
        .list_commit_ids_since("sharded-proj", &empty_watermark, 100)
        .await
        .unwrap();
    assert!(!full_has_more);
    assert_eq!(full_order, selected_ids);

    let current_wm = meta.current_commit_watermark("sharded-proj").await.unwrap();
    assert_eq!(full_watermark, current_wm);

    // Paginating with non-dividing page size (3) reproduces exact global order and final watermark.
    let mut paginated = Vec::with_capacity(20);
    let mut cursor = empty_watermark.clone();
    let mut page_count = 0usize;
    loop {
        let (page, next_cursor, has_more) = meta
            .list_commit_ids_since("sharded-proj", &cursor, 3)
            .await
            .unwrap();
        page_count += 1;
        if page_count <= 6 {
            assert_eq!(page.len(), 3);
            assert!(has_more);
        } else {
            assert_eq!(page.len(), 2);
            assert!(!has_more);
        }
        paginated.extend(page);
        cursor = next_cursor;
        if !has_more {
            break;
        }
    }
    assert_eq!(page_count, 7);
    assert_eq!(paginated, full_order);
    assert_eq!(cursor, current_wm);

    // Paginating with exact-boundary page size (5) reports has_more == false on page 4.
    let mut boundary_paginated = Vec::with_capacity(20);
    let mut boundary_cursor = empty_watermark;
    for page_idx in 0..4 {
        let (page, next_cursor, has_more) = meta
            .list_commit_ids_since("sharded-proj", &boundary_cursor, 5)
            .await
            .unwrap();
        assert_eq!(page.len(), 5);
        assert_eq!(has_more, page_idx < 3);
        boundary_paginated.extend(page);
        boundary_cursor = next_cursor;
    }
    assert_eq!(boundary_paginated, full_order);
    assert_eq!(boundary_cursor, current_wm);

    // Incremental sync after current_wm returns empty, then streams newly inserted commits across shards.
    let (empty_delta, same_tok, empty_more) = meta
        .list_commit_ids_since("sharded-proj", &current_wm, 10)
        .await
        .unwrap();
    assert!(empty_delta.is_empty());
    assert_eq!(same_tok, current_wm);
    assert!(!empty_more);

    // Use a smaller leading byte (0x10 < 0x80) so each delta commit has a strictly smaller
    // CommitId than current_wm's trailing CommitId, distinguishing InsertedAt > @ts from
    // CommitId-only ordering.
    let mut delta_ids = Vec::with_capacity(3);
    let mut delta_shards = HashSet::new();
    while delta_ids.len() < 3 {
        let mut cid = vec![0u8; cc_common::COMMIT_ID_LENGTH];
        cid[0] = 0x10;
        cid[16..20].copy_from_slice(&counter.to_be_bytes());
        counter += 1;
        let shard = commit_inserted_at_shard(&cid);
        if delta_shards.insert(shard) {
            let mut change_id = vec![0u8; cc_common::CHANGE_ID_LENGTH];
            change_id[12..16].copy_from_slice(&counter.to_be_bytes());
            store
                .put_commit(
                    "sharded-repo",
                    &cid,
                    &Commit {
                        commit_id: cid.clone(),
                        change_id,
                        parent_commit_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                        root_tree_id: vec![cc_common::EMPTY_TREE_ID_BYTES.to_vec()],
                        description: format!("delta commit {}\n", delta_ids.len()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            delta_ids.push(cid);
        }
    }

    // Seed another newer commit in other-proj on an overlapping delta shard to verify incremental
    // sync and watermark queries ignore sibling projects.
    loop {
        let (cid, commit) = make_other_commit(&mut other_counter, "delta-overlap");
        if delta_shards.contains(&commit_inserted_at_shard(&cid)) {
            store.put_commit("other-repo", &cid, &commit).await.unwrap();
            other_ids.push(cid);
            break;
        }
    }

    let (delta_page1, delta_next1, delta_sync1) = store
        .list_commits_with_sync("sharded-repo", &[], 2, &current_wm)
        .await
        .unwrap();
    assert_eq!(delta_page1.len(), 2);
    assert!(!delta_next1.is_empty());
    assert_eq!(delta_next1, delta_sync1);

    let (delta_page2, delta_next2, delta_sync2) = store
        .list_commits_with_sync("sharded-repo", &delta_next1, 2, &current_wm)
        .await
        .unwrap();
    assert_eq!(delta_page2.len(), 1);
    assert!(delta_next2.is_empty());

    let mut combined_delta = delta_page1;
    combined_delta.extend(delta_page2);
    let (single_shot_delta, single_shot_wm, single_shot_more) = meta
        .list_commit_ids_since("sharded-proj", &current_wm, 10)
        .await
        .unwrap();
    assert!(!single_shot_more);
    assert_eq!(combined_delta, single_shot_delta);
    assert_eq!(combined_delta, delta_ids);
    assert_eq!(delta_sync2, single_shot_wm);
    assert_eq!(
        meta.current_commit_watermark("sharded-proj").await.unwrap(),
        single_shot_wm
    );

    let (other_order, other_wm, other_has_more) = meta
        .list_commit_ids_since("other-proj", &other_empty_watermark, 100)
        .await
        .unwrap();
    assert!(!other_has_more);
    assert_eq!(other_order, other_ids);
    assert_eq!(
        meta.current_commit_watermark("other-proj").await.unwrap(),
        other_wm
    );
    assert_ne!(other_wm, single_shot_wm);
}
