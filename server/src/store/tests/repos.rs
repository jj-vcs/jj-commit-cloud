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
        vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()]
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
    let op_id = vec![0x91; jj_server_common::OPERATION_ID_LENGTH];
    let op = Operation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    meta.put_operation(&repo_a, &op_id, &op).await.unwrap();
    meta.update_op_heads(
        &repo_a,
        &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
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
    cache.insert("a".to_string(), ());
    cache.insert("b".to_string(), ());
    cache.insert("c".to_string(), ());
    assert!(!cache.contains("a"));
    assert!(cache.contains("b"));
    assert!(cache.contains("c"));
    // Re-inserting an existing key updates in place without evicting another entry.
    cache.insert("b".to_string(), ());
    assert!(cache.contains("b"));
    assert!(cache.contains("c"));
    cache.insert("d".to_string(), ());
    assert!(!cache.contains("b"));
    assert!(cache.contains("c"));
    assert!(cache.contains("d"));
}

#[tokio::test]
async fn test_delete_repository_memory_and_sqlite_cascades_children_and_preserves_shared_project() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("delete_repo.db");
    let backends: Vec<(&str, Arc<dyn MetadataStore>)> = vec![
        ("memory", Arc::new(MemoryMetadataStore::new())),
        (
            "sqlite",
            Arc::new(SqliteMetadataStore::open(&db_path).unwrap()),
        ),
    ];

    for (label, meta) in backends {
        let store = CompositeStore::new(meta.clone(), Arc::new(MemoryBlobStore::new()));
        store
            .register_project("shared-proj", Some("Shared"))
            .await
            .unwrap();
        store
            .register_repo_in_project("repo-a", Some("shared-proj"), None)
            .await
            .unwrap();
        store
            .register_repo_in_project("repo-b", Some("shared-proj"), None)
            .await
            .unwrap();

        // Shared project objects: blob, symlink, tree, commit.
        let file_id = vec![0x11; jj_server_common::FILE_ID_LENGTH];
        store
            .put_file("repo-a", &file_id, Bytes::from_static(b"shared payload"))
            .await
            .unwrap();
        let sym_id = vec![0x22; jj_server_common::SYMLINK_ID_LENGTH];
        store
            .put_symlink("repo-a", &sym_id, "../target")
            .await
            .unwrap();
        let tree_id = vec![0x33; jj_server_common::TREE_ID_LENGTH];
        store
            .put_tree(
                "repo-a",
                &tree_id,
                &[
                    TreeEntry {
                        name: "file.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: file_id.clone(),
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    },
                    TreeEntry {
                        name: "link".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::SymlinkId(sym_id.clone())),
                        }),
                    },
                ],
            )
            .await
            .unwrap();
        let commit_id = vec![0x44; jj_server_common::COMMIT_ID_LENGTH];
        let commit = Commit {
            commit_id: commit_id.clone(),
            change_id: vec![0x55; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![tree_id.clone()],
            description: "shared commit\n".to_string(),
            ..Default::default()
        };
        store
            .put_commit("repo-a", &commit_id, &commit)
            .await
            .unwrap();

        // Repo-scoped children for repo-a and repo-b.
        let view_id = vec![0x66; jj_server_common::VIEW_ID_LENGTH];
        let view = View {
            head_ids: vec![commit_id.clone()],
            ..Default::default()
        };
        let op_id = vec![0x77; jj_server_common::OPERATION_ID_LENGTH];
        let op = Operation {
            view_id: view_id.clone(),
            parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            ..Default::default()
        };
        for repo in ["repo-a", "repo-b"] {
            store
                .publish_operation(
                    repo,
                    &view_id,
                    &view,
                    &op_id,
                    &op,
                    &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                )
                .await
                .unwrap();
            #[allow(deprecated)]
            let ws = WorkspaceState {
                repo_id: repo.to_string(),
                user: "alice".to_string(),
                workspace_name: "default".to_string(),
                commit_id: commit_id.clone(),
                operation_id: op_id.clone(),
                tree_id: tree_id.clone(),
                tree_ids: vec![tree_id.clone()],
                conflict_labels: Vec::new(),
                sparse_patterns: vec![String::new()],
                sparse_patterns_set: true,
            };
            store.put_workspace(&ws).await.unwrap();
        }

        // Missing repo is idempotent Ok(false), with or without expected project_id.
        assert!(
            !store.delete_repository("no-such-repo", None).await.unwrap(),
            "{label}"
        );
        assert!(
            !store
                .delete_repository("no-such-repo", Some("shared-proj"))
                .await
                .unwrap(),
            "{label}"
        );

        // Mismatched project_id returns FailedPrecondition without deleting repo-a.
        let err = store
            .delete_repository("repo-a", Some("wrong-proj"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::FailedPrecondition(_)),
            "{label}: {err:?}"
        );
        assert_eq!(
            store.get_op_heads("repo-a").await.unwrap(),
            vec![op_id.clone()]
        );
        assert_eq!(store.list_workspaces("repo-a").await.unwrap().len(), 1);

        // Matching project_id deletes repo-a and returns Ok(true); second call is Ok(false).
        assert!(
            store
                .delete_repository("repo-a", Some("shared-proj"))
                .await
                .unwrap(),
            "{label}"
        );
        assert!(
            !store
                .delete_repository("repo-a", Some("shared-proj"))
                .await
                .unwrap(),
            "{label}"
        );

        // Cache evicted & repo-scoped endpoints report RepoNotFound.
        assert!(matches!(
            store.get_op_heads("repo-a").await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store.get_view("repo-a", &view_id).await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store.get_operation("repo-a", &op_id).await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            store.list_workspaces("repo-a").await,
            Err(StoreError::RepoNotFound { .. })
        ));

        // Direct metadata inspection confirms child rows were deleted.
        assert!(
            meta.get_view("repo-a", &view_id).await.unwrap().is_none(),
            "{label}"
        );
        assert!(
            meta.get_operation("repo-a", &op_id)
                .await
                .unwrap()
                .is_none(),
            "{label}"
        );
        assert!(
            meta.get_op_heads("repo-a").await.unwrap().is_none(),
            "{label}"
        );
        assert!(
            meta.list_workspaces("repo-a").await.unwrap().is_empty(),
            "{label}"
        );

        // Shared project objects remain intact and readable from sibling repo-b and project.
        assert_eq!(
            store
                .get_file_range("repo-b", &file_id, 0, None)
                .await
                .unwrap()
                .as_ref(),
            b"shared payload"
        );
        assert_eq!(
            store.get_symlink("repo-b", &sym_id).await.unwrap(),
            "../target"
        );
        assert_eq!(store.get_tree("repo-b", &tree_id).await.unwrap().len(), 2);
        assert_eq!(
            store
                .get_commit("repo-b", &commit_id)
                .await
                .unwrap()
                .description,
            "shared commit\n"
        );
        assert_eq!(
            store
                .get_commit("shared-proj", &commit_id)
                .await
                .unwrap()
                .description,
            "shared commit\n"
        );
        // Sibling repo-b's children are unaffected.
        assert_eq!(
            store.get_op_heads("repo-b").await.unwrap(),
            vec![op_id.clone()]
        );
        assert_eq!(store.list_workspaces("repo-b").await.unwrap().len(), 1);

        // Re-registering repo-a starts clean without resurrecting old children.
        store
            .register_repo_in_project("repo-a", Some("shared-proj"), None)
            .await
            .unwrap();
        assert_eq!(
            store.get_op_heads("repo-a").await.unwrap(),
            vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()]
        );
        assert!(store.get_view("repo-a", &view_id).await.unwrap().is_none());
        assert!(
            store
                .get_operation("repo-a", &op_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(store.list_workspaces("repo-a").await.unwrap().is_empty());

        // Deleting directly in MetadataStore (simulating another server replica) must cause
        // get_op_heads to evict the cached binding and return RepoNotFound, and direct
        // repo-scoped writes on a deleted repo must return RepoNotFound without creating rows.
        assert!(
            meta.delete_repository("repo-a", Some("shared-proj"))
                .await
                .unwrap(),
            "{label}"
        );
        assert!(
            matches!(
                store.get_op_heads("repo-a").await,
                Err(StoreError::RepoNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                meta.put_view("repo-a", &view_id, &View::default()).await,
                Err(StoreError::RepoNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                meta.put_operation("repo-a", &op_id, &Operation::default())
                    .await,
                Err(StoreError::RepoNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                meta.update_op_heads("repo-a", &[], &op_id).await,
                Err(StoreError::RepoNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                meta.publish_operation_atomic(
                    "repo-a",
                    &view_id,
                    &View::default(),
                    &op_id,
                    &Operation::default(),
                    &[],
                )
                .await,
                Err(StoreError::RepoNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                meta.compare_and_swap_op_heads("repo-a", &[], &op_id).await,
                Err(StoreError::RepoNotFound { .. })
            ),
            "{label}"
        );
        #[allow(deprecated)]
        let deleted_repo_ws = WorkspaceState {
            repo_id: "repo-a".to_string(),
            user: "alice@example.com".to_string(),
            workspace_name: "default".to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        };
        for expected in [None, Some([].as_slice()), Some(op_id.as_slice())] {
            assert!(
                matches!(
                    meta.put_workspace_cas(&deleted_repo_ws, expected).await,
                    Err(StoreError::RepoNotFound { .. })
                ),
                "{label} expected={expected:?}"
            );
        }
        assert!(meta.get_view("repo-a", &view_id).await.unwrap().is_none());
        assert!(
            meta.get_operation("repo-a", &op_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(meta.list_workspaces("repo-a").await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn test_multi_replica_re_registration_has_zero_stale_window_across_projects() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("multi_replica.db");
    let backends: Vec<(&str, Arc<dyn MetadataStore>)> = vec![
        ("memory", Arc::new(MemoryMetadataStore::new())),
        (
            "sqlite",
            Arc::new(SqliteMetadataStore::open(&db_path).unwrap()),
        ),
    ];

    for (label, meta) in backends {
        let blobs = Arc::new(MemoryBlobStore::new());
        let replica_a = CompositeStore::new(meta.clone(), blobs.clone());
        let replica_b = CompositeStore::new(meta.clone(), blobs);

        replica_a.register_project("proj-a", None).await.unwrap();
        replica_a.register_project("proj-b", None).await.unwrap();
        replica_a
            .register_repo_in_project("repo-1", Some("proj-a"), None)
            .await
            .unwrap();

        // Write proj-a objects through repo-1 and warm replica_b with reads on repo-1.
        let file_a = vec![0x11; jj_server_common::FILE_ID_LENGTH];
        let sym_a = vec![0x22; jj_server_common::SYMLINK_ID_LENGTH];
        let tree_a = vec![0x33; jj_server_common::TREE_ID_LENGTH];
        let commit_a = vec![0x44; jj_server_common::COMMIT_ID_LENGTH];
        replica_a
            .put_file("repo-1", &file_a, Bytes::from_static(b"proj-a secret"))
            .await
            .unwrap();
        replica_a
            .put_symlink("repo-1", &sym_a, "../proj-a-target")
            .await
            .unwrap();
        replica_a
            .put_tree(
                "repo-1",
                &tree_a,
                &[TreeEntry {
                    name: "secret.txt".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: file_a.clone(),
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                }],
            )
            .await
            .unwrap();
        replica_a
            .put_commit(
                "repo-1",
                &commit_a,
                &Commit {
                    commit_id: commit_a.clone(),
                    change_id: vec![0x55; jj_server_common::CHANGE_ID_LENGTH],
                    parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                    root_tree_id: vec![tree_a.clone()],
                    description: "proj-a commit\n".to_string(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // Warm replica_b before re-registration.
        assert_eq!(
            replica_b
                .resolve_repo_project("repo-1", "test")
                .await
                .unwrap(),
            "proj-a",
            "{label}"
        );
        assert_eq!(
            replica_b
                .get_file_range("repo-1", &file_a, 0, None)
                .await
                .unwrap()
                .as_ref(),
            b"proj-a secret",
            "{label}"
        );

        // Replica A deletes repo-1 (proj-a) and immediately re-registers repo-1 under proj-b.
        assert!(
            replica_a
                .delete_repository("repo-1", Some("proj-a"))
                .await
                .unwrap(),
            "{label}"
        );
        replica_a
            .register_repo_in_project("repo-1", Some("proj-b"), None)
            .await
            .unwrap();

        // Replica B must observe proj-b immediately with zero stale cache window.
        assert_eq!(
            replica_b
                .resolve_repo_project("repo-1", "test")
                .await
                .unwrap(),
            "proj-b",
            "{label}"
        );
        assert_eq!(
            replica_b
                .resolve_project_namespace("repo-1", "test")
                .await
                .unwrap(),
            "proj-b",
            "{label}"
        );

        // Replica B cannot read any proj-a object through repo-1.
        assert!(
            matches!(
                replica_b.get_file_range("repo-1", &file_a, 0, None).await,
                Err(StoreError::ObjectNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                replica_b.get_symlink("repo-1", &sym_a).await,
                Err(StoreError::ObjectNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                replica_b.get_tree("repo-1", &tree_a).await,
                Err(StoreError::ObjectNotFound { .. })
            ),
            "{label}"
        );
        assert!(
            matches!(
                replica_b.get_commit("repo-1", &commit_a).await,
                Err(StoreError::ObjectNotFound { .. })
            ),
            "{label}"
        );

        // Writes via repo-1 on Replica B route strictly to proj-b, never proj-a.
        let file_b = vec![0x99; jj_server_common::FILE_ID_LENGTH];
        replica_b
            .put_file("repo-1", &file_b, Bytes::from_static(b"proj-b data"))
            .await
            .unwrap();
        assert_eq!(
            replica_a
                .get_file_range("proj-b", &file_b, 0, None)
                .await
                .unwrap()
                .as_ref(),
            b"proj-b data",
            "{label}"
        );
        assert!(
            matches!(
                replica_a.get_file_range("proj-a", &file_b, 0, None).await,
                Err(StoreError::ObjectNotFound { .. })
            ),
            "{label}"
        );

        // Replica B cannot persist a view referencing proj-a's commit into repo-1 (proj-b).
        let view_id = vec![0x66; jj_server_common::VIEW_ID_LENGTH];
        let cross_view = View {
            head_ids: vec![commit_a],
            ..Default::default()
        };
        assert!(
            matches!(
                replica_b.put_view("repo-1", &view_id, &cross_view).await,
                Err(StoreError::MissingDependency { .. })
            ),
            "{label}"
        );
        assert!(
            meta.get_view("repo-1", &view_id).await.unwrap().is_none(),
            "{label}"
        );
    }
}

#[tokio::test]
async fn test_project_checked_writes_reject_stale_project_atomically_on_memory_and_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("toctou_for_project.db");
    let backends: Vec<(&str, Arc<dyn MetadataStore>)> = vec![
        ("memory", Arc::new(MemoryMetadataStore::new())),
        (
            "sqlite",
            Arc::new(SqliteMetadataStore::open(&db_path).unwrap()),
        ),
    ];

    for (label, meta) in backends {
        let store = CompositeStore::new(meta.clone(), Arc::new(MemoryBlobStore::new()));
        store.register_project("proj-a", None).await.unwrap();
        store.register_project("proj-b", None).await.unwrap();
        store
            .register_repo_in_project("repo-1", Some("proj-a"), None)
            .await
            .unwrap();

        // Simulate TOCTOU: caller validated commits against proj-a, then another actor
        // deleted repo-1 (proj-a) and re-registered repo-1 under proj-b before the write.
        assert!(
            store
                .delete_repository("repo-1", Some("proj-a"))
                .await
                .unwrap(),
            "{label}"
        );
        store
            .register_repo_in_project("repo-1", Some("proj-b"), None)
            .await
            .unwrap();

        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let view_id = vec![0xaa; jj_server_common::VIEW_ID_LENGTH];
        let view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            ..Default::default()
        };
        let op_id = vec![0xbb; jj_server_common::OPERATION_ID_LENGTH];
        let op = Operation {
            view_id: view_id.clone(),
            parents: vec![root_op.clone()],
            ..Default::default()
        };
        #[allow(deprecated)]
        let ws = WorkspaceState {
            repo_id: "repo-1".to_string(),
            user: "alice@example.com".to_string(),
            workspace_name: "default".to_string(),
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            operation_id: root_op.clone(),
            tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
            tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            conflict_labels: Vec::new(),
            sparse_patterns: vec![String::new()],
            sparse_patterns_set: true,
        };

        // Every *_for_project write with stale expected_project_id = "proj-a" must fail
        // atomically with FailedPrecondition and persist nothing under repo-1 (proj-b).
        assert!(
            matches!(
                meta.put_view_for_project("repo-1", "proj-a", &view_id, &view)
                    .await,
                Err(StoreError::FailedPrecondition(_))
            ),
            "{label}: put_view_for_project"
        );
        assert!(
            matches!(
                meta.put_operation_for_project("repo-1", "proj-a", &op_id, &op, true)
                    .await,
                Err(StoreError::FailedPrecondition(_))
            ),
            "{label}: put_operation_for_project"
        );
        assert!(
            matches!(
                meta.publish_operation_for_project(
                    "repo-1",
                    "proj-a",
                    &view_id,
                    &view,
                    &op_id,
                    &op,
                    std::slice::from_ref(&root_op),
                    true,
                )
                .await,
                Err(StoreError::FailedPrecondition(_))
            ),
            "{label}: publish_operation_for_project"
        );
        assert!(
            matches!(
                meta.update_op_heads_for_project(
                    "repo-1",
                    "proj-a",
                    std::slice::from_ref(&root_op),
                    &op_id,
                    true,
                )
                .await,
                Err(StoreError::FailedPrecondition(_))
            ),
            "{label}: update_op_heads_for_project"
        );
        assert!(
            matches!(
                meta.update_op_heads_cas_for_project(
                    "repo-1",
                    "proj-a",
                    std::slice::from_ref(&root_op),
                    &op_id,
                    true,
                )
                .await,
                Err(StoreError::FailedPrecondition(_))
            ),
            "{label}: update_op_heads_cas_for_project"
        );
        for expected in [None, Some([].as_slice()), Some(root_op.as_slice())] {
            assert!(
                matches!(
                    meta.put_workspace_cas_for_project("proj-a", &ws, expected, true)
                        .await,
                    Err(StoreError::FailedPrecondition(_))
                ),
                "{label}: put_workspace_cas_for_project expected={expected:?}"
            );
        }
        assert!(
            matches!(
                store
                    .put_workspace_cas_for_project("proj-a", &ws, None)
                    .await,
                Err(StoreError::FailedPrecondition(_))
            ),
            "{label}: CompositeStore::put_workspace_cas_for_project"
        );

        // Confirm nothing leaked into repo-1 under proj-b.
        assert!(meta.get_view("repo-1", &view_id).await.unwrap().is_none());
        assert!(
            meta.get_operation("repo-1", &op_id)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            meta.get_op_heads("repo-1").await.unwrap(),
            Some(vec![root_op.clone()])
        );
        assert!(meta.list_workspaces("repo-1").await.unwrap().is_empty());

        // All 6 succeed when expected_project_id matches "proj-b".
        meta.put_view_for_project("repo-1", "proj-b", &view_id, &view)
            .await
            .unwrap();
        meta.put_operation_for_project("repo-1", "proj-b", &op_id, &op, true)
            .await
            .unwrap();
        let heads = meta
            .update_op_heads_for_project(
                "repo-1",
                "proj-b",
                std::slice::from_ref(&root_op),
                &op_id,
                true,
            )
            .await
            .unwrap();
        assert_eq!(heads, vec![op_id.clone()]);

        let op2_id = vec![0xcc; jj_server_common::OPERATION_ID_LENGTH];
        let op2 = Operation {
            view_id: view_id.clone(),
            parents: vec![op_id.clone()],
            ..Default::default()
        };
        let heads2 = meta
            .publish_operation_for_project(
                "repo-1",
                "proj-b",
                &view_id,
                &view,
                &op2_id,
                &op2,
                std::slice::from_ref(&op_id),
                true,
            )
            .await
            .unwrap();
        assert_eq!(heads2, vec![op2_id.clone()]);

        let op3_id = vec![0xdd; jj_server_common::OPERATION_ID_LENGTH];
        let op3 = Operation {
            view_id: view_id.clone(),
            parents: vec![op2_id.clone()],
            ..Default::default()
        };
        meta.put_operation_for_project("repo-1", "proj-b", &op3_id, &op3, true)
            .await
            .unwrap();
        meta.update_op_heads_cas_for_project(
            "repo-1",
            "proj-b",
            std::slice::from_ref(&op2_id),
            &op3_id,
            true,
        )
        .await
        .unwrap();
        assert_eq!(
            meta.get_op_heads("repo-1").await.unwrap(),
            Some(vec![op3_id])
        );

        meta.put_workspace_cas_for_project("proj-b", &ws, Some(&[]), true)
            .await
            .unwrap();
        assert_eq!(meta.list_workspaces("repo-1").await.unwrap().len(), 1);

        // Deleting repo-1 causes all 6 *_for_project writes to return RepoNotFound.
        assert!(
            store
                .delete_repository("repo-1", Some("proj-b"))
                .await
                .unwrap(),
            "{label}"
        );
        assert!(matches!(
            meta.put_view_for_project("repo-1", "proj-b", &view_id, &view)
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            meta.put_operation_for_project("repo-1", "proj-b", &op_id, &op, true)
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            meta.publish_operation_for_project(
                "repo-1",
                "proj-b",
                &view_id,
                &view,
                &op_id,
                &op,
                &[],
                true,
            )
            .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            meta.update_op_heads_for_project("repo-1", "proj-b", &[], &op_id, true)
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            meta.update_op_heads_cas_for_project("repo-1", "proj-b", &[], &op_id, true)
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
        assert!(matches!(
            meta.put_workspace_cas_for_project("proj-b", &ws, None, true)
                .await,
            Err(StoreError::RepoNotFound { .. })
        ));
    }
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
    async fn delete_repository(
        &self,
        repo_id: &str,
        expected_project_id: Option<&str>,
    ) -> StoreResult<bool> {
        self.inner
            .delete_repository(repo_id, expected_project_id)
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
    async fn get_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
    ) -> StoreResult<Option<Operation>> {
        self.inner
            .get_operation_for_project(repo_id, expected_project_id, op_id)
            .await
    }
    async fn put_operation(&self, repo_id: &str, op_id: &[u8], op: &Operation) -> StoreResult<()> {
        self.inner.put_operation(repo_id, op_id, op).await
    }
    async fn put_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        op_id: &[u8],
        op: &Operation,
        require_dependencies_exist: bool,
    ) -> StoreResult<()> {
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
            .resolve_operation_id_prefix_for_project(repo_id, expected_project_id, min_id, max_id)
            .await
    }
    async fn get_view(&self, repo_id: &str, view_id: &[u8]) -> StoreResult<Option<View>> {
        self.inner.get_view(repo_id, view_id).await
    }
    async fn get_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
    ) -> StoreResult<Option<View>> {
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
    async fn put_view(&self, repo_id: &str, view_id: &[u8], view: &View) -> StoreResult<()> {
        self.inner.put_view(repo_id, view_id, view).await
    }
    async fn put_view_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
    ) -> StoreResult<()> {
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
        view: &View,
        op_id: &[u8],
        op: &Operation,
        old_ids: &[Vec<u8>],
    ) -> StoreResult<Vec<OpId>> {
        self.inner
            .publish_operation_atomic(repo_id, view_id, view, op_id, op, old_ids)
            .await
    }
    async fn publish_operation_for_project(
        &self,
        repo_id: &str,
        expected_project_id: &str,
        view_id: &[u8],
        view: &View,
        op_id: &[u8],
        op: &Operation,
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
