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

use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use jj_server::store::{
    BlobRecord, CompositeStore, IdPrefixResolution, MemoryBlobStore, MetadataStore,
    PostgresConnectConfig, PostgresMetadataStore, StoreError,
};
use jj_server_common::backend::*;
use jj_server_common::op_store::*;
use jj_server_common::workspace::WorkspaceState;

/// Coordinates tests that assert exact idle-cluster `pg_snapshot_xmin` advancement (exclusive
/// write lock) against sibling tests running concurrent write transactions in the same
/// PostgreSQL cluster (shared read lock).
static PG_CLUSTER_TX_GATE: LazyLock<tokio::sync::RwLock<()>> =
    LazyLock::new(|| tokio::sync::RwLock::new(()));

fn unique_id(prefix: &str) -> String {
    format!("{prefix}_{:08x}", rand::random::<u32>())
}

fn random_bytes(len: usize) -> Vec<u8> {
    (0..len).map(|_| rand::random::<u8>()).collect()
}

fn pg_url_or_skip(test_name: &str) -> Option<String> {
    let require = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = std::env::var("POSTGRES_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("DATABASE_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    match url {
        Some(u) => Some(u),
        None if require => panic!(
            "{test_name}: JJ_SERVER_REQUIRE_POSTGRES is set, but neither POSTGRES_URL nor DATABASE_URL is configured"
        ),
        None => {
            eprintln!(
                "skipping {test_name}: set POSTGRES_URL or DATABASE_URL to run PostgreSQL integration tests"
            );
            None
        }
    }
}

async fn connect_or_skip(test_name: &str) -> Option<Arc<PostgresMetadataStore>> {
    let require = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));
    let url = pg_url_or_skip(test_name)?;
    let cfg = PostgresConnectConfig {
        url,
        max_conns: 16,
        auto_migrate: true,
        tx_retries: Some(Arc::new(AtomicU64::new(0))),
        ..Default::default()
    };
    match PostgresMetadataStore::connect(&cfg).await {
        Ok(meta) => Some(Arc::new(meta)),
        Err(err) if require => panic!(
            "{test_name}: JJ_SERVER_REQUIRE_POSTGRES is set, but PostgreSQL connect failed: {err}"
        ),
        Err(err) => {
            eprintln!("skipping {test_name}: PostgreSQL not reachable: {err}");
            None
        }
    }
}

fn make_view(head_commit: Vec<u8>) -> View {
    View {
        head_ids: vec![head_commit],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    }
}

fn make_op(view_id: &[u8], parents: Vec<Vec<u8>>, desc: &str) -> Operation {
    Operation {
        view_id: view_id.to_vec(),
        parents,
        metadata: Some(OperationMetadata {
            description: desc.to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    }
}

#[tokio::test]
async fn test_postgres_concurrent_auto_migrate_is_idempotent() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(url) = pg_url_or_skip("test_postgres_concurrent_auto_migrate_is_idempotent") else {
        return;
    };
    let require = std::env::var("JJ_SERVER_REQUIRE_POSTGRES")
        .ok()
        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "TRUE" | "yes" | "YES"));

    // Probe connectivity once before launching concurrent startups.
    let probe = PostgresMetadataStore::connect(&PostgresConnectConfig {
        url: url.clone(),
        max_conns: 4,
        auto_migrate: true,
        ..Default::default()
    })
    .await;
    if let Err(err) = probe {
        if require {
            panic!("PostgreSQL connect failed with JJ_SERVER_REQUIRE_POSTGRES set: {err}");
        }
        eprintln!("skipping concurrent auto-migrate test: {err}");
        return;
    }

    let workers = 6usize;
    let barrier = Arc::new(tokio::sync::Barrier::new(workers));
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let url = url.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            PostgresMetadataStore::connect(&PostgresConnectConfig {
                url,
                max_conns: 4,
                auto_migrate: true,
                ..Default::default()
            })
            .await
        }));
    }
    for h in handles {
        let store = h
            .await
            .unwrap()
            .expect("concurrent auto_migrate must succeed");
        assert_eq!(store.backend_name(), "postgres");
    }
}

#[tokio::test]
async fn test_postgres_projects_repos_shadowing_and_delete_repository_cascade() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) =
        connect_or_skip("test_postgres_projects_repos_shadowing_and_delete_repository_cascade")
            .await
    else {
        return;
    };
    let store = CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::with_location("memory://pg-cascade")),
    );

    let proj_shared = unique_id("proj_shared");
    let proj_other = unique_id("proj_other");
    let repo_del = unique_id("repo_del");
    let repo_keep = unique_id("repo_keep");
    let repo_shadow = unique_id("repo_shadow");
    let alias_shared = unique_id("alias_shared");

    meta.register_project(&proj_shared, Some(&format!("  {alias_shared}  ")))
        .await
        .unwrap();
    assert!(meta.is_project_registered(&proj_shared).await.unwrap());

    // Duplicate trimmed project alias must fail with AlreadyExists.
    let dup_alias = meta
        .register_project(&unique_id("proj_dup"), Some(&alias_shared))
        .await
        .unwrap_err();
    assert!(matches!(dup_alias, StoreError::ProjectAlreadyExists(_)));

    // Whitespace-only project names normalize to None and never collide.
    meta.register_project(&unique_id("proj_blank1"), Some("   "))
        .await
        .unwrap();
    meta.register_project(&unique_id("proj_blank2"), Some(" \t "))
        .await
        .unwrap();

    assert_eq!(
        store
            .register_repo_in_project(&repo_del, Some(&proj_shared), Some("  del-name "))
            .await
            .unwrap(),
        proj_shared
    );
    assert_eq!(
        store
            .register_repo_in_project(&repo_keep, Some(&proj_shared), Some("keep-name"))
            .await
            .unwrap(),
        proj_shared
    );

    // Cross-table namespace shadowing guards.
    let err = meta.register_project(&repo_del, None).await.unwrap_err();
    assert_eq!(tonic::Status::from(err).code(), tonic::Code::AlreadyExists);
    assert!(!meta.is_project_registered(&repo_del).await.unwrap());

    let err = meta
        .register_repo_in_project(&repo_shadow, &repo_del, None)
        .await
        .unwrap_err();
    assert_eq!(tonic::Status::from(err).code(), tonic::Code::AlreadyExists);
    assert!(
        meta.get_repo_project_id(&repo_shadow)
            .await
            .unwrap()
            .is_none()
    );

    let err = meta
        .register_repo_in_project(&proj_shared, &proj_other, None)
        .await
        .unwrap_err();
    assert_eq!(tonic::Status::from(err).code(), tonic::Code::AlreadyExists);

    let err = meta
        .register_repo_in_project(&repo_del, &proj_other, None)
        .await
        .unwrap_err();
    assert_eq!(tonic::Status::from(err).code(), tonic::Code::AlreadyExists);

    // Populate shared project objects through `repo_del` and repo-scoped state in both repos.
    let blob_id = random_bytes(20);
    store
        .put_file(&repo_del, &blob_id, Bytes::from_static(b"shared payload"))
        .await
        .unwrap();
    let sym_id = random_bytes(20);
    store
        .put_symlink(&repo_del, &sym_id, "../target")
        .await
        .unwrap();
    let tree_id = random_bytes(20);
    store
        .put_tree(
            &repo_del,
            &tree_id,
            &[TreeEntry {
                name: "file.txt".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: blob_id.clone(),
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
            }],
        )
        .await
        .unwrap();
    let commit_id = random_bytes(20);
    let commit = Commit {
        commit_id: commit_id.clone(),
        change_id: random_bytes(16),
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![tree_id.clone()],
        description: "shared commit\n".to_string(),
        author: None,
        committer: None,
        predecessors: vec![],
        conflict_labels: vec![],
        secure_sig: None,
        raw_git_commit: vec![],
        external_ids: Default::default(),
    };
    store
        .put_commit(&repo_del, &commit_id, &commit)
        .await
        .unwrap();

    let view_del = random_bytes(16);
    let op_del = random_bytes(16);
    store
        .publish_operation(
            &repo_del,
            &view_del,
            &make_view(commit_id.clone()),
            &op_del,
            &make_op(
                &view_del,
                vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                "del op",
            ),
            &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        )
        .await
        .unwrap();

    let view_keep = random_bytes(16);
    let op_keep = random_bytes(16);
    store
        .publish_operation(
            &repo_keep,
            &view_keep,
            &make_view(commit_id.clone()),
            &op_keep,
            &make_op(
                &view_keep,
                vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                "keep op",
            ),
            &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        )
        .await
        .unwrap();

    #[allow(deprecated)]
    let ws_del = WorkspaceState {
        repo_id: repo_del.clone(),
        user: "dev@example.com".to_string(),
        workspace_name: "default".to_string(),
        commit_id: commit_id.clone(),
        operation_id: op_del.clone(),
        tree_id: tree_id.clone(),
        sparse_patterns: vec!["".to_string()],
        tree_ids: vec![tree_id.clone()],
        conflict_labels: vec![],
        sparse_patterns_set: true,
    };
    store.put_workspace(&ws_del).await.unwrap();
    let mut ws_keep = ws_del.clone();
    ws_keep.repo_id = repo_keep.clone();
    ws_keep.operation_id = op_keep.clone();
    store.put_workspace(&ws_keep).await.unwrap();

    // Deleting with mismatched expected_project_id must fail and leave `repo_del` intact.
    let mismatch_err = store
        .delete_repository(&repo_del, Some(&proj_other))
        .await
        .unwrap_err();
    assert!(matches!(mismatch_err, StoreError::FailedPrecondition(_)));
    assert_eq!(
        meta.get_repo_project_id(&repo_del)
            .await
            .unwrap()
            .as_deref(),
        Some(proj_shared.as_str())
    );

    // Deleting with matching expected_project_id cascades repo-scoped tables and preserves project.
    assert!(
        store
            .delete_repository(&repo_del, Some(&proj_shared))
            .await
            .unwrap()
    );
    assert!(
        !store
            .delete_repository(&repo_del, Some(&proj_shared))
            .await
            .unwrap()
    );

    // Repo-scoped records for `repo_del` are gone, and direct writes return RepoNotFound.
    assert!(meta.get_repo_project_id(&repo_del).await.unwrap().is_none());
    assert!(matches!(
        meta.get_repo_project_and_op_heads(&repo_del).await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(meta.get_op_heads(&repo_del).await.unwrap().is_none());
    assert!(meta.get_view(&repo_del, &view_del).await.unwrap().is_none());
    assert!(
        meta.get_operation(&repo_del, &op_del)
            .await
            .unwrap()
            .is_none()
    );
    assert!(meta.list_workspaces(&repo_del).await.unwrap().is_empty());
    assert!(matches!(
        meta.put_view(&repo_del, &view_del, &make_view(commit_id.clone()))
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.put_operation(
            &repo_del,
            &op_del,
            &make_op(
                &view_del,
                vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                "after delete",
            ),
        )
        .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    for expected in [None, Some(&[][..]), Some(op_del.as_slice())] {
        assert!(
            matches!(
                meta.put_workspace_cas(&ws_del, expected).await,
                Err(StoreError::RepoNotFound { .. })
            ),
            "put_workspace_cas on deleted repo with expected={expected:?} must return RepoNotFound"
        );
    }

    // Project-scoped writes against an unregistered project must map FK violations to
    // RepoNotFound, and a failed put_blob_record must roll back its blobs row atomically.
    let missing_project = unique_id("missing_proj");
    let unreg_commit_id = random_bytes(20);
    let mut unreg_commit = commit.clone();
    unreg_commit.commit_id = unreg_commit_id.clone();
    assert!(matches!(
        meta.put_commit(&missing_project, &unreg_commit_id, &unreg_commit, 1)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.put_tree(&missing_project, &random_bytes(20), &[])
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        meta.put_symlink(&missing_project, &random_bytes(20), "../missing")
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    let unreg_blob_id = random_bytes(20);
    let unreg_blob = BlobRecord {
        blob_id: unreg_blob_id.clone(),
        content_size: 4,
        inline_content: Some(Bytes::from_static(b"test")),
        primary_location: None,
        replicated_locations: Vec::new(),
    };
    assert!(matches!(
        meta.put_blob_record(&missing_project, &unreg_blob).await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(
        meta.get_global_blob_record(&unreg_blob_id)
            .await
            .unwrap()
            .is_none(),
        "failed put_blob_record on unregistered project must roll back blobs row"
    );

    // Shared project objects and sibling `repo_keep` survive untouched.
    assert!(meta.is_project_registered(&proj_shared).await.unwrap());
    assert!(
        meta.get_commit(&proj_shared, &commit_id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        meta.get_tree(&proj_shared, &tree_id)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        meta.get_symlink(&proj_shared, &sym_id)
            .await
            .unwrap()
            .as_deref(),
        Some("../target")
    );
    assert!(
        meta.get_blob_record(&proj_shared, &blob_id)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        meta.get_repo_project_and_op_heads(&repo_keep)
            .await
            .unwrap(),
        (proj_shared.clone(), vec![op_keep.clone()])
    );
    assert_eq!(
        meta.get_op_heads(&repo_keep).await.unwrap(),
        Some(vec![op_keep.clone()])
    );
    assert!(
        meta.get_view(&repo_keep, &view_keep)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        meta.get_operation(&repo_keep, &op_keep)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        meta.list_workspaces(&repo_keep).await.unwrap(),
        vec![ws_keep]
    );
}

#[tokio::test]
async fn test_postgres_commits_watermarks_prefixes_blobs_and_symlinks() {
    let _exclusive = PG_CLUSTER_TX_GATE.write().await;
    let Some(meta) =
        connect_or_skip("test_postgres_commits_watermarks_prefixes_blobs_and_symlinks").await
    else {
        return;
    };
    let blobs = Arc::new(MemoryBlobStore::with_location("gs://pg-bucket-uc1"));
    let store = CompositeStore::new(meta.clone(), blobs);

    let repo_a = unique_id("repo_a");
    let repo_b = unique_id("repo_b");
    store.register_repo(&repo_a, Some("alpha")).await.unwrap();
    store.register_repo(&repo_b, Some("beta")).await.unwrap();

    // Blobs: project isolation, sizes batch, global lookup, and replica location append.
    let file_id = random_bytes(20);
    let payload = Bytes::from_static(b"postgres blob payload");
    store
        .put_file(&repo_a, &file_id, payload.clone())
        .await
        .unwrap();
    assert_eq!(
        store
            .get_file_range(&repo_a, &file_id, 0, Some(8))
            .await
            .unwrap()
            .as_ref(),
        b"postgres"
    );
    assert!(matches!(
        store.get_file_range(&repo_b, &file_id, 0, None).await,
        Err(StoreError::ObjectNotFound { .. })
    ));

    meta.add_blob_replica_location(&file_id, "gs://pg-bucket-ew1")
        .await
        .unwrap();
    meta.add_blob_replica_location(&file_id, "gs://pg-bucket-ew1")
        .await
        .unwrap();
    let global = meta
        .get_global_blob_record(&file_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        global.primary_location.as_deref(),
        Some("gs://pg-bucket-uc1")
    );
    assert_eq!(
        global.replicated_locations,
        vec![
            "gs://pg-bucket-uc1".to_string(),
            "gs://pg-bucket-ew1".to_string()
        ]
    );
    let sizes = meta
        .get_blob_sizes_batch(&repo_a, &[file_id.clone(), random_bytes(20)])
        .await
        .unwrap();
    assert_eq!(sizes.get(&file_id), Some(&(payload.len() as u64)));
    assert_eq!(sizes.len(), 1);

    // Symlinks: insert-only & batched existence check.
    let sym_id = random_bytes(20);
    let missing_sym = random_bytes(20);
    store
        .put_symlink(&repo_a, &sym_id, "../original")
        .await
        .unwrap();
    meta.put_symlink(&repo_a, &sym_id, "../forged")
        .await
        .unwrap();
    assert_eq!(
        store.get_symlink(&repo_a, &sym_id).await.unwrap(),
        "../original"
    );
    let found_syms = meta
        .find_existing_symlinks(&repo_a, &[sym_id.clone(), missing_sym.clone()])
        .await
        .unwrap();
    assert!(found_syms.contains(&sym_id));
    assert!(!found_syms.contains(&missing_sym));

    // Commits: generations batch, insert-only immutability, prefixes, and incremental seq sync.
    let mut c1_id = vec![0u8; 20];
    c1_id[0] = 0x10;
    c1_id[19] = 0x01;
    let c1_change = vec![0x91; 16];
    let c1 = Commit {
        commit_id: c1_id.clone(),
        change_id: c1_change.clone(),
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "first pg commit\n".to_string(),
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
    store.put_commit(&repo_a, &c1_id, &c1).await.unwrap();

    // Immutable insert-only check.
    let mut forged = c1.clone();
    forged.description = "forged\n".to_string();
    store.put_commit(&repo_a, &c1_id, &forged).await.unwrap();
    assert_eq!(
        store.get_commit(&repo_a, &c1_id).await.unwrap().description,
        "first pg commit\n"
    );

    let mut c2_id = vec![0u8; 20];
    c2_id[0] = 0x1f;
    c2_id[19] = 0x02;
    let mut c2 = c1.clone();
    c2.commit_id = c2_id.clone();
    c2.change_id = vec![0xa2; 16];
    c2.parent_commit_ids = vec![c1_id.clone()];
    c2.description = "second pg commit\n".to_string();
    store.put_commit(&repo_a, &c2_id, &c2).await.unwrap();

    let gens = meta
        .get_commit_generations(&repo_a, &[c1_id.clone(), c2_id.clone(), random_bytes(20)])
        .await
        .unwrap();
    assert_eq!(gens.get(&c1_id), Some(&1));
    assert_eq!(gens.get(&c2_id), Some(&2));
    assert_eq!(gens.len(), 2);

    // Prefix resolution (commit hex).
    assert_eq!(
        store.resolve_commit_prefix(&repo_a, "1").await.unwrap(),
        IdPrefixResolution::AmbiguousMatch
    );
    assert_eq!(
        store.resolve_commit_prefix(&repo_a, "1000").await.unwrap(),
        IdPrefixResolution::SingleMatch(c1_id.clone())
    );

    // Full scan with mid-scan commit insertion + incremental `since_token` sync.
    let (p1, tok1, sync1) = store
        .list_commits_with_sync(&repo_a, &[], 1, &[])
        .await
        .unwrap();
    assert_eq!(p1, vec![c1_id.clone()]);
    assert!(!tok1.is_empty());
    assert_eq!(sync1.len(), 20);
    assert_eq!(&sync1[..4], b"pg2:");

    // Insert commit `0x05...` sorting before `c1_id` during the scan.
    let mut c_low_id = vec![0u8; 20];
    c_low_id[0] = 0x05;
    let mut c_low = c1.clone();
    c_low.commit_id = c_low_id.clone();
    c_low.change_id = vec![0xb3; 16];
    store.put_commit(&repo_a, &c_low_id, &c_low).await.unwrap();

    let (p2, tok2, sync2) = store
        .list_commits_with_sync(&repo_a, &tok1, 1, &[])
        .await
        .unwrap();
    assert_eq!(p2, vec![c2_id.clone()]);
    assert!(tok2.is_empty());
    assert_eq!(sync2, sync1);

    let (delta, delta_next, sync3) = store
        .list_commits_with_sync(&repo_a, &[], 10, &sync2)
        .await
        .unwrap();
    assert_eq!(delta, vec![c_low_id]);
    assert!(delta_next.is_empty());
    assert_ne!(sync3, sync2);

    let (empty_delta, _, _) = store
        .list_commits_with_sync(&repo_a, &[], 10, &sync3)
        .await
        .unwrap();
    assert!(empty_delta.is_empty());

    // Pool session timeouts are applied via `post_create` on every checked-out connection.
    {
        let client = meta.checkout_client_for_test().await.unwrap();
        let stmt_timeout: String = client
            .query_one("SHOW statement_timeout", &[])
            .await
            .unwrap()
            .get(0);
        // PostgreSQL displays `'60s'` (60000 ms) as `"1min"`.
        assert!(
            matches!(stmt_timeout.as_str(), "1min" | "60s"),
            "unexpected statement_timeout: {stmt_timeout}"
        );
        let lock_timeout: String = client
            .query_one("SHOW lock_timeout", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(lock_timeout, "10s");
        let idle_tx_timeout: String = client
            .query_one("SHOW idle_in_transaction_session_timeout", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(idle_tx_timeout, "30s");
    }

    // Mismatched `cluster_system_id` watermarks and bare unversioned legacy 8-byte tokens must be
    // rejected with `InvalidArgument` so callers restart a full index sync after `pg_restore`.
    let mut foreign_cluster_token = sync3.clone();
    foreign_cluster_token[11] ^= 0x01;
    let mismatch_err = meta
        .list_commit_ids_since(&repo_a, &foreign_cluster_token, 10)
        .await
        .unwrap_err();
    assert!(
        matches!(mismatch_err, StoreError::InvalidArgument(ref msg) if msg.contains("different database cluster")),
        "expected cluster-mismatch InvalidArgument, got {mismatch_err:?}"
    );
    let legacy_bare_token = 1u64.to_be_bytes().to_vec();
    let legacy_err = meta
        .list_commit_ids_since(&repo_a, &legacy_bare_token, 10)
        .await
        .unwrap_err();
    assert!(
        matches!(legacy_err, StoreError::InvalidArgument(_)),
        "expected InvalidArgument for legacy bare 8-byte token, got {legacy_err:?}"
    );
}

#[tokio::test]
async fn test_postgres_wide_trees_and_collate_c_utf8_byte_order() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) =
        connect_or_skip("test_postgres_wide_trees_and_collate_c_utf8_byte_order").await
    else {
        return;
    };
    let store = CompositeStore::new(meta.clone(), Arc::new(MemoryBlobStore::new()));

    let repo_id = unique_id("wide_tree_repo");
    store.register_repo(&repo_id, None).await.unwrap();
    let file_id = random_bytes(20);
    let payload = Bytes::from_static(b"leaf");
    store
        .put_file(&repo_id, &file_id, payload.clone())
        .await
        .unwrap();

    // Exercise COLLATE "C" UTF-8 byte order explicitly:
    // ASCII byte values: '-' (0x2d) < '.' (0x2e) < 'A' (0x41) < 'Z' (0x5a) < '_' (0x5f) < 'a' (0x61).
    let tricky_names = [
        "foo.rs", "foo-bar", "foo", "Foo", "foo_bar", "FOO", "foo.a", "foo-a",
    ];
    let mut expected_order: Vec<String> = tricky_names.iter().map(|s| (*s).to_string()).collect();
    expected_order.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(
        expected_order,
        vec![
            "FOO", "Foo", "foo", "foo-a", "foo-bar", "foo.a", "foo.rs", "foo_bar"
        ]
    );

    let tricky_entries: Vec<TreeEntry> = tricky_names
        .iter()
        .map(|name| TreeEntry {
            name: (*name).to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
        })
        .collect();
    let tricky_tree_id = random_bytes(20);
    store
        .put_tree(&repo_id, &tricky_tree_id, &tricky_entries)
        .await
        .unwrap();

    let fetched = store.get_tree(&repo_id, &tricky_tree_id).await.unwrap();
    let fetched_names: Vec<String> = fetched.iter().map(|e| e.name.clone()).collect();
    assert_eq!(fetched_names, expected_order);

    // Paginate through the tricky names 2 at a time to validate `name COLLATE "C" > $3`.
    let mut paged_names = Vec::new();
    let mut cursor = String::new();
    loop {
        let (page, next) = store
            .get_tree_page(&repo_id, &tricky_tree_id, &cursor, 2)
            .await
            .unwrap();
        paged_names.extend(page.into_iter().map(|e| e.name));
        if next.is_empty() {
            break;
        }
        cursor = next;
    }
    assert_eq!(paged_names, expected_order);

    // Wide directory: >4,500 entries chunked via UNNEST(1,000) with ready=TRUE immutability.
    let entry_count = 4_600usize;
    let wide_entries: Vec<TreeEntry> = (0..entry_count)
        .map(|i| TreeEntry {
            name: format!("entry_{i:05}.txt"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: file_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(payload.len() as u64),
                })),
            }),
        })
        .collect();
    let wide_tree_id = random_bytes(20);
    store
        .put_tree(&repo_id, &wide_tree_id, &wide_entries)
        .await
        .unwrap();

    let found = meta
        .find_existing_trees(&repo_id, &[wide_tree_id.clone(), random_bytes(20)])
        .await
        .unwrap();
    assert!(found.contains(&wide_tree_id));
    assert_eq!(found.len(), 1);

    let wide_fetched = store.get_tree(&repo_id, &wide_tree_id).await.unwrap();
    assert_eq!(wide_fetched.len(), entry_count);
    assert_eq!(wide_fetched[0].name, "entry_00000.txt");
    assert_eq!(wide_fetched[entry_count - 1].name, "entry_04599.txt");

    // Re-uploading altered entries for an existing ready tree is ignored (immutable).
    let mut altered = wide_entries.clone();
    altered[0].name = "entry_00000_mutated.txt".to_string();
    meta.put_tree(&repo_id, &wide_tree_id, &altered)
        .await
        .unwrap();
    let after = store.get_tree(&repo_id, &wide_tree_id).await.unwrap();
    assert_eq!(after[0].name, "entry_00000.txt");
}

#[tokio::test]
async fn test_postgres_operations_publish_atomic_and_concurrent_op_heads() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) =
        connect_or_skip("test_postgres_operations_publish_atomic_and_concurrent_op_heads").await
    else {
        return;
    };
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));

    // `published` flag semantics across put_operation, publish_operation_atomic,
    // compare_and_swap_op_heads, and update_op_heads.
    let repo_pub = unique_id("repo_pub");
    store.register_repo(&repo_pub, None).await.unwrap();
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let view_id = random_bytes(16);
    let view = make_view(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec());
    meta.put_view(&repo_pub, &view_id, &view).await.unwrap();

    let op_a_id = hex::decode("a7b10000000000000000000000000001").unwrap();
    let op_a = make_op(&view_id, vec![root_op.clone()], "op_a");
    meta.put_operation(&repo_pub, &op_a_id, &op_a)
        .await
        .unwrap();

    let op_sib_id = hex::decode("a7b20000000000000000000000000002").unwrap();
    let op_sib = make_op(&view_id, vec![root_op.clone()], "op_sib");
    let heads = meta
        .publish_operation_atomic(
            &repo_pub,
            &view_id,
            &view,
            &op_sib_id,
            &op_sib,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(heads, vec![op_sib_id.clone()]);

    // Prefix resolution on operations (odd and even nibbles).
    assert_eq!(
        store
            .resolve_operation_prefix(&repo_pub, "a7b")
            .await
            .unwrap(),
        IdPrefixResolution::AmbiguousMatch
    );
    assert_eq!(
        store
            .resolve_operation_prefix(&repo_pub, "a7b1")
            .await
            .unwrap(),
        IdPrefixResolution::SingleMatch(op_a_id.clone())
    );

    // Pre-written unpublished `op_a` is added on first publish.
    let heads_after_a = meta
        .publish_operation_atomic(
            &repo_pub,
            &view_id,
            &view,
            &op_a_id,
            &op_a,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(heads_after_a, vec![op_sib_id.clone(), op_a_id.clone()]);
    assert_eq!(
        meta.get_repo_project_and_op_heads(&repo_pub).await.unwrap(),
        (repo_pub.clone(), vec![op_sib_id.clone(), op_a_id.clone()])
    );

    // CAS fails on mismatched expected set and succeeds on matching set (order-insensitive).
    let op_merge_id = random_bytes(16);
    let op_merge = make_op(&view_id, vec![op_sib_id.clone(), op_a_id.clone()], "merge");
    meta.put_operation(&repo_pub, &op_merge_id, &op_merge)
        .await
        .unwrap();
    let cas_err = meta
        .compare_and_swap_op_heads(&repo_pub, std::slice::from_ref(&op_sib_id), &op_merge_id)
        .await
        .unwrap_err();
    assert!(matches!(cas_err, StoreError::CasConflict(_)));

    meta.compare_and_swap_op_heads(
        &repo_pub,
        &[op_a_id.clone(), op_sib_id.clone()],
        &op_merge_id,
    )
    .await
    .unwrap();
    assert_eq!(
        meta.get_op_heads(&repo_pub).await.unwrap(),
        Some(vec![op_merge_id.clone()])
    );

    // Retrying publish of superseded `op_a` (even after put_operation) must NOT resurrect it.
    meta.put_operation(&repo_pub, &op_a_id, &op_a)
        .await
        .unwrap();
    let retry_a = meta
        .publish_operation_atomic(
            &repo_pub,
            &view_id,
            &view,
            &op_a_id,
            &op_a,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(retry_a, vec![op_merge_id.clone()]);

    // Concurrent `update_op_heads` race preserves all sibling heads.
    let repo_race = unique_id("repo_race");
    store.register_repo(&repo_race, None).await.unwrap();
    let race_view_id = random_bytes(16);
    store
        .put_view(
            &repo_race,
            &race_view_id,
            &make_view(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()),
        )
        .await
        .unwrap();

    let worker_count = 10usize;
    let mut expected_ops = Vec::with_capacity(worker_count);
    for i in 0..worker_count {
        let mut op_id = vec![0u8; 16];
        op_id[0] = 0x80;
        op_id[15] = (i + 1) as u8;
        store
            .put_operation(
                &repo_race,
                &op_id,
                &make_op(&race_view_id, vec![root_op.clone()], "race"),
            )
            .await
            .unwrap();
        expected_ops.push(op_id);
    }

    let barrier = Arc::new(tokio::sync::Barrier::new(worker_count));
    let mut handles = Vec::with_capacity(worker_count);
    for op_id in expected_ops.clone() {
        let store_c = Arc::clone(&store);
        let barrier_c = Arc::clone(&barrier);
        let repo_c = repo_race.clone();
        let root_c = root_op.clone();
        handles.push(tokio::spawn(async move {
            barrier_c.wait().await;
            store_c
                .update_op_heads(&repo_c, &[root_c], &op_id)
                .await
                .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let final_heads: HashSet<Vec<u8>> = store
        .get_op_heads(&repo_race)
        .await
        .unwrap()
        .into_iter()
        .collect();
    let expected_set: HashSet<Vec<u8>> = expected_ops.iter().cloned().collect();
    assert_eq!(final_heads, expected_set);

    // Direct `get_repo_project_and_op_heads` checks:
    // 1. Newly registered repository with 0 `op_heads` rows returns `(project_id, vec![])`
    //    (exercising the `COALESCE(ARRAY_AGG(...) FILTER (WHERE h.op_id IS NOT NULL), ARRAY[]::BYTEA[])` path).
    // 2. Multiple `op_heads` rows return exact `(added_seq ASC, op_id ASC)` ordering.
    let proj_order = unique_id("proj_heads_order");
    let repo_order = unique_id("repo_heads_order");
    meta.register_repo_in_project(&repo_order, &proj_order, None)
        .await
        .unwrap();
    assert_eq!(
        meta.get_repo_project_and_op_heads(&repo_order)
            .await
            .unwrap(),
        (proj_order.clone(), vec![root_op.clone()])
    );

    let pg_client = meta.checkout_client_for_test().await.unwrap();
    pg_client
        .execute("DELETE FROM op_heads WHERE repo_id = $1", &[&repo_order])
        .await
        .unwrap();
    assert_eq!(
        meta.get_repo_project_and_op_heads(&repo_order)
            .await
            .unwrap(),
        (proj_order.clone(), Vec::new())
    );
    assert_eq!(
        meta.get_op_heads(&repo_order).await.unwrap(),
        Some(Vec::new())
    );

    let op_seq10_hi = vec![0xff; 16];
    let op_seq20_hi = vec![0x20; 16];
    let op_seq20_lo = vec![0x10; 16];
    for (op_id, seq) in [
        (&op_seq10_hi, 10i64),
        (&op_seq20_hi, 20i64),
        (&op_seq20_lo, 20i64),
    ] {
        pg_client
            .execute(
                "INSERT INTO op_heads (repo_id, op_id, added_seq) VALUES ($1, $2, $3)",
                &[&repo_order, op_id, &seq],
            )
            .await
            .unwrap();
    }
    let expected_ordered = vec![op_seq10_hi, op_seq20_lo, op_seq20_hi];
    assert_eq!(
        meta.get_repo_project_and_op_heads(&repo_order)
            .await
            .unwrap(),
        (proj_order, expected_ordered.clone())
    );
    assert_eq!(
        meta.get_op_heads(&repo_order).await.unwrap(),
        Some(expected_ordered)
    );
}

#[tokio::test]
async fn test_postgres_workspaces_cas_collation_and_delete() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) = connect_or_skip("test_postgres_workspaces_cas_collation_and_delete").await
    else {
        return;
    };
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));

    let repo_id = unique_id("repo_ws");
    store.register_repo(&repo_id, None).await.unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let view_id = random_bytes(16);
    store
        .put_view(&repo_id, &view_id, &make_view(root_commit))
        .await
        .unwrap();
    let op1 = vec![0x11; 16];
    let op2 = vec![0x22; 16];
    let op3 = vec![0x33; 16];
    for (op_id, desc) in [(&op1, "ws-op1"), (&op2, "ws-op2"), (&op3, "ws-op3")] {
        store
            .put_operation(
                &repo_id,
                op_id,
                &make_op(&view_id, vec![root_op.clone()], desc),
            )
            .await
            .unwrap();
    }

    #[allow(deprecated)]
    let ws1 = WorkspaceState {
        repo_id: repo_id.clone(),
        user: "alice@example.com".to_string(),
        workspace_name: "ws-main".to_string(),
        commit_id: vec![0x01; 20],
        operation_id: op1.clone(),
        tree_id: vec![0xaa; 20],
        sparse_patterns: vec!["crates/core".to_string(), "crates/server".to_string()],
        tree_ids: vec![vec![0xaa; 20], vec![0xbb; 20], vec![0xcc; 20]],
        conflict_labels: vec!["left".into(), "base".into(), "right".into()],
        sparse_patterns_set: true,
    };

    // Updating non-existent workspace with non-empty expected_operation_id fails with CasConflict.
    let err = store.put_workspace_cas(&ws1, Some(&op1)).await.unwrap_err();
    assert!(matches!(err, StoreError::CasConflict(_)));

    // Create-only CAS (`Some(b"")`) succeeds once, is idempotent on identical payload, and
    // rejects conflicting concurrent creates.
    store.put_workspace_cas(&ws1, Some(&[])).await.unwrap();
    store.put_workspace_cas(&ws1, Some(&[])).await.unwrap();

    let mut ws1_conflict = ws1.clone();
    ws1_conflict.operation_id = op2.clone();
    let err = store
        .put_workspace_cas(&ws1_conflict, Some(&[]))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::CasConflict(_)));

    // Concurrent create-only CAS race on a fresh workspace allows only one winner.
    let mut race_a = ws1.clone();
    race_a.workspace_name = "ws-race".to_string();
    race_a.operation_id = op1.clone();
    let mut race_b = race_a.clone();
    race_b.operation_id = op2.clone();

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let s1 = Arc::clone(&store);
    let b1 = Arc::clone(&barrier);
    let h1 = tokio::spawn(async move {
        b1.wait().await;
        s1.put_workspace_cas(&race_a, Some(&[])).await
    });
    let s2 = Arc::clone(&store);
    let b2 = Arc::clone(&barrier);
    let h2 = tokio::spawn(async move {
        b2.wait().await;
        s2.put_workspace_cas(&race_b, Some(&[])).await
    });
    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    let successes = [r1.is_ok(), r2.is_ok()].into_iter().filter(|&x| x).count();
    let conflicts = [
        matches!(r1, Err(StoreError::CasConflict(_))),
        matches!(r2, Err(StoreError::CasConflict(_))),
    ]
    .into_iter()
    .filter(|&x| x)
    .count();
    assert_eq!(successes, 1, "expected exactly 1 create-only winner");
    assert_eq!(conflicts, 1, "expected exactly 1 create-only conflict");

    // Advance `ws-main` with matching expected_operation_id, fail on stale expected_operation_id.
    let mut ws1_v2 = ws1.clone();
    ws1_v2.operation_id = op2.clone();
    ws1_v2.commit_id = vec![0x02; 20];
    store.put_workspace_cas(&ws1_v2, Some(&op1)).await.unwrap();

    let mut ws1_v3 = ws1_v2.clone();
    ws1_v3.operation_id = op3.clone();
    let stale_err = store
        .put_workspace_cas(&ws1_v3, Some(&op1))
        .await
        .unwrap_err();
    assert!(matches!(stale_err, StoreError::CasConflict(_)));

    assert_eq!(
        store.get_workspace(&repo_id, "ws-main").await.unwrap(),
        Some(ws1_v2.clone())
    );

    // Updating the mutable non-key `user` via valid CAS updates in place and rejects stale CAS.
    let mut ws1_reassigned = ws1_v2;
    ws1_reassigned.user = "agent-42".to_string();
    let stale_user_err = store
        .put_workspace_cas(&ws1_reassigned, Some(&op1))
        .await
        .unwrap_err();
    assert!(matches!(stale_user_err, StoreError::CasConflict(_)));
    store
        .put_workspace_cas(&ws1_reassigned, Some(&op2))
        .await
        .unwrap();
    assert_eq!(
        store.get_workspace(&repo_id, "ws-main").await.unwrap(),
        Some(ws1_reassigned)
    );

    // Add workspaces testing COLLATE "C" ordering strictly by `workspace_name` across distinct users.
    for (user, ws_name) in [
        ("Bob@example.com", "z"),
        ("sa-runner-01", "ws.dot"),
        ("", "ws-dash"),
    ] {
        let mut w = ws1.clone();
        w.user = user.to_string();
        w.workspace_name = ws_name.to_string();
        store.put_workspace(&w).await.unwrap();
    }
    let listed = store.list_workspaces(&repo_id).await.unwrap();
    let keys: Vec<(String, String)> = listed
        .iter()
        .map(|w| (w.user.clone(), w.workspace_name.clone()))
        .collect();
    assert_eq!(
        keys,
        vec![
            ("".to_string(), "ws-dash".to_string()),
            ("agent-42".to_string(), "ws-main".to_string()),
            ("alice@example.com".to_string(), "ws-race".to_string()),
            ("sa-runner-01".to_string(), "ws.dot".to_string()),
            ("Bob@example.com".to_string(), "z".to_string()),
        ]
    );

    assert!(store.delete_workspace(&repo_id, "ws-main").await.unwrap());
    assert!(!store.delete_workspace(&repo_id, "ws-main").await.unwrap());
    assert!(
        store
            .get_workspace(&repo_id, "ws-main")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_postgres_list_workspaces_page_keyset_pagination() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) = connect_or_skip("test_postgres_list_workspaces_page_keyset_pagination").await
    else {
        return;
    };
    let store = CompositeStore::new(meta.clone(), Arc::new(MemoryBlobStore::new()));

    let repo_id = unique_id("repo_ws_page");
    store.register_repo(&repo_id, None).await.unwrap();

    // Missing repo and zero limit return empty pages.
    assert_eq!(
        meta.list_workspaces_page(&unique_id("missing_repo"), None, 10, None)
            .await
            .unwrap(),
        (Vec::new(), false)
    );
    assert_eq!(
        meta.list_workspaces_page(&repo_id, None, 0, None)
            .await
            .unwrap(),
        (Vec::new(), false)
    );

    // Populate keys covering empty user, non-email agent/service-account users, and ASCII
    // case/punctuation `COLLATE "C"` order strictly on `workspace_name`.
    let entries = [
        ("alice@example.com", "ws.dot"),
        ("", "anon-b"),
        ("Bob@example.com", "z"),
        ("agent-42", "ws-dash"),
        ("", "anon-a"),
        ("sa-runner-01", "ws_under"),
        ("Bob@example.com", "A"),
    ];
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let view_id = random_bytes(16);
    store
        .put_view(&repo_id, &view_id, &make_view(root_commit))
        .await
        .unwrap();
    for (idx, (user, ws_name)) in entries.iter().enumerate() {
        let op_id = vec![idx as u8 + 0x10; 16];
        store
            .put_operation(
                &repo_id,
                &op_id,
                &make_op(
                    &view_id,
                    vec![root_op.clone()],
                    &format!("ws-page-op-{idx}"),
                ),
            )
            .await
            .unwrap();
        #[allow(deprecated)]
        let ws = WorkspaceState {
            repo_id: repo_id.clone(),
            user: (*user).to_string(),
            workspace_name: (*ws_name).to_string(),
            commit_id: vec![idx as u8 + 1; 20],
            operation_id: op_id,
            tree_id: vec![idx as u8 + 0x40; 20],
            sparse_patterns: vec![format!("dir/{idx}")],
            tree_ids: vec![vec![idx as u8 + 0x40; 20]],
            conflict_labels: vec![],
            sparse_patterns_set: true,
        };
        store.put_workspace(&ws).await.unwrap();
    }

    let expected_keys = vec![
        ("Bob@example.com".to_string(), "A".to_string()),
        ("".to_string(), "anon-a".to_string()),
        ("".to_string(), "anon-b".to_string()),
        ("agent-42".to_string(), "ws-dash".to_string()),
        ("alice@example.com".to_string(), "ws.dot".to_string()),
        ("sa-runner-01".to_string(), "ws_under".to_string()),
        ("Bob@example.com".to_string(), "z".to_string()),
    ];

    let all = meta.list_workspaces(&repo_id).await.unwrap();
    let all_keys: Vec<(String, String)> = all
        .iter()
        .map(|w| (w.user.clone(), w.workspace_name.clone()))
        .collect();
    assert_eq!(all_keys, expected_keys);

    // Paginate through the full set with page sizes 1, 2, 3, and 7 (exact boundary).
    for page_size in [1usize, 2, 3, 7] {
        let mut collected = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let (page, has_more) = meta
                .list_workspaces_page(&repo_id, cursor.as_deref(), page_size, None)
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
            collected, all,
            "keyset pagination mismatch for page_size={page_size}"
        );
    }

    // Cursor advances past `"anon-a"`, and past-the-end returns empty.
    let (after_anon_a, has_more_after_anon_a) = meta
        .list_workspaces_page(&repo_id, Some("anon-a"), 2, None)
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

    assert_eq!(
        meta.list_workspaces_page(&repo_id, Some("z"), 5, None)
            .await
            .unwrap(),
        (Vec::new(), false)
    );
    assert_eq!(
        meta.list_workspaces_page(&repo_id, Some("ws-dash"), 0, None)
            .await
            .unwrap(),
        (Vec::new(), false)
    );

    // Byte-capped pagination returns at least 1 workspace and flags `has_more = true`.
    let (byte_capped, has_more_capped) = meta
        .list_workspaces_page(&repo_id, None, 10, Some(1))
        .await
        .unwrap();
    assert_eq!(byte_capped.len(), 1);
    assert!(has_more_capped);
}

#[tokio::test]
async fn test_postgres_commit_watermark_mvcc_overlapping_transactions() {
    use prost::Message as _;

    let _exclusive = PG_CLUSTER_TX_GATE.write().await;
    let Some(meta) =
        connect_or_skip("test_postgres_commit_watermark_mvcc_overlapping_transactions").await
    else {
        return;
    };
    let store = Arc::new(CompositeStore::new(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
    ));
    let repo_id = unique_id("repo_mvcc");
    store.register_repo(&repo_id, None).await.unwrap();

    // Verify the schema creates `commits_by_xid` for MVCC watermark scans.
    {
        let client = meta.checkout_client_for_test().await.unwrap();
        let has_xid_index: bool = client
            .query_one(
                "SELECT EXISTS (
                   SELECT 1 FROM pg_class c
                   JOIN pg_namespace n ON n.oid = c.relnamespace
                   WHERE n.nspname = current_schema() AND c.relname = 'commits_by_xid'
                 )",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert!(has_xid_index, "commits_by_xid index must exist");
    }

    let make_commit = |cid: &[u8], desc: &str| Commit {
        commit_id: cid.to_vec(),
        change_id: random_bytes(16),
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: desc.to_string(),
        author: None,
        committer: None,
        predecessors: vec![],
        conflict_labels: vec![],
        secure_sig: None,
        raw_git_commit: vec![],
        external_ids: Default::default(),
    };

    // Seed an initial committed commit `c0` and capture a baseline `pg_snapshot_xmin` watermark.
    let c0_id = vec![0x10; 20];
    store
        .put_commit(&repo_id, &c0_id, &make_commit(&c0_id, "c0\n"))
        .await
        .unwrap();
    let baseline_token = meta.current_commit_watermark(&repo_id).await.unwrap();
    assert_eq!(baseline_token.len(), 20);
    assert_eq!(&baseline_token[..4], b"pg2:");

    // Hold an explicit in-flight `INSERT INTO commits` transaction T1 (`c1`, assigned lower xid8)
    // WITHOUT committing yet, then prove:
    // - Concurrent `store.put_commit` calls T2..T4 (`c2`, `c3`, `c4`) commit IMMEDIATELY with zero
    //   cross-actor `projects` row-lock contention (higher xid8s committing ahead of T1).
    // - Full-scan and multi-page incremental polls taken while T1 is open observe `c2..c4` right
    //   away AND pin `next_sync_token` at `snapshot_xmin <= xid(T1)` so `c1` is never skipped.
    // - Once T1 commits, polling from either token discovers `c1` (even after multi-page
    //   pagination completed while T1 was open) and then advances `next_sync_token` cleanly so
    //   the next poll returns 0 rows.
    let mut raw_client = meta
        .checkout_client_for_test()
        .await
        .expect("pooled postgres client for MVCC test");
    let tx1 = raw_client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await
        .unwrap();
    let c1_id = vec![0x11; 20];
    let c1 = make_commit(&c1_id, "c1 uncommitted\n");
    tx1.execute(
        "INSERT INTO commits (project_id, commit_id, change_id, generation, proto_bytes)
         VALUES ($1, $2, $3, 1, $4)",
        &[&repo_id, &c1_id, &c1.change_id, &c1.encode_to_vec()],
    )
    .await
    .unwrap();

    // T2..T4 must complete lock-free while T1 is still open on the same project.
    let c2_id = vec![0x22; 20];
    let c3_id = vec![0x23; 20];
    let c4_id = vec![0x24; 20];
    for (cid, label) in [(&c2_id, "c2"), (&c3_id, "c3"), (&c4_id, "c4")] {
        let c = make_commit(cid, label);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            store.put_commit(&repo_id, cid, &c),
        )
        .await
        .expect("lock-free xid8 put_commit must not block behind in-flight T1")
        .unwrap();
    }

    // Full scan while T1 is open sees `c0, c2, c3, c4` and captures `full_scan_token <= xid(T1)`.
    let (scan_ids, scan_next, full_scan_token) = store
        .list_commits_with_sync(&repo_id, &[], 10, &[])
        .await
        .unwrap();
    assert_eq!(
        scan_ids,
        vec![c0_id.clone(), c2_id.clone(), c3_id.clone(), c4_id.clone()]
    );
    assert!(scan_next.is_empty());

    // Multi-page incremental scan (`page_size = 2`) while T1 is open sees `[c2, c3]` then `[c4]`
    // and emits `token_before_t1_commit <= xid(T1)` on the final page.
    let (inc_p1, inc_next1, _) = store
        .list_commits_with_sync(&repo_id, &[], 2, &baseline_token)
        .await
        .unwrap();
    assert_eq!(inc_p1, vec![c2_id.clone(), c3_id.clone()]);
    assert!(!inc_next1.is_empty());

    let (inc_p2, inc_next2, token_before_t1_commit) = store
        .list_commits_with_sync(&repo_id, &inc_next1, 2, &baseline_token)
        .await
        .unwrap();
    assert_eq!(inc_p2, vec![c4_id.clone()]);
    assert!(inc_next2.is_empty());
    assert_eq!(token_before_t1_commit.len(), 20);
    assert_eq!(&token_before_t1_commit[..4], b"pg2:");

    // Flipping `cluster_system_id` inside an active page cursor also fails closed with InvalidArgument.
    let mut foreign_page_cursor = inc_next1.clone();
    assert_eq!(&foreign_page_cursor[..4], b"pg2p");
    foreign_page_cursor[11] ^= 0x01;
    let page_mismatch_err = meta
        .list_commit_ids_since(&repo_id, &foreign_page_cursor, 2)
        .await
        .unwrap_err();
    assert!(
        matches!(page_mismatch_err, StoreError::InvalidArgument(ref msg) if msg.contains("different database cluster")),
        "expected cluster-mismatch InvalidArgument on page cursor, got {page_mismatch_err:?}"
    );

    // Commit T1 (`c1`) now that T2..T4 have already been scanned and returned.
    tx1.commit().await.unwrap();

    // Polling from BOTH `full_scan_token` and `token_before_t1_commit` discovers `c1` with zero
    // skipped commits, and the returned steady-state watermark yields 0 rows on the next poll.
    let (delta_from_full, full_delta_next, token_after_full) = store
        .list_commits_with_sync(&repo_id, &[], 10, &full_scan_token)
        .await
        .unwrap();
    assert!(full_delta_next.is_empty());
    assert!(
        delta_from_full.contains(&c1_id),
        "full-scan watermark must discover out-of-order committed c1, got {delta_from_full:?}"
    );
    let (empty_after_full, _, _) = store
        .list_commits_with_sync(&repo_id, &[], 10, &token_after_full)
        .await
        .unwrap();
    assert!(empty_after_full.is_empty());

    let (delta_from_inc, inc_delta_next, token_after_inc) = store
        .list_commits_with_sync(&repo_id, &[], 10, &token_before_t1_commit)
        .await
        .unwrap();
    assert!(inc_delta_next.is_empty());
    assert!(
        delta_from_inc.contains(&c1_id),
        "incremental watermark must discover out-of-order committed c1, got {delta_from_inc:?}"
    );
    let (empty_after_inc, _, _) = store
        .list_commits_with_sync(&repo_id, &[], 10, &token_after_inc)
        .await
        .unwrap();
    assert!(empty_after_inc.is_empty());

    // Multi-page incremental scan where T1 commits BETWEEN page 1 and page 2: page 2's final
    // `next_sync_token` preserves page 1's `resume_xmin <= xid(T1)` so `c1_mid` is discovered
    // on the next poll instead of being skipped!
    let mid_baseline = meta.current_commit_watermark(&repo_id).await.unwrap();
    let tx_mid = raw_client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await
        .unwrap();
    let c_mid_late = vec![0x31; 20];
    let c_mid_commit = make_commit(&c_mid_late, "mid-pagination late commit\n");
    tx_mid
        .execute(
            "INSERT INTO commits (project_id, commit_id, change_id, generation, proto_bytes)
             VALUES ($1, $2, $3, 1, $4)",
            &[
                &repo_id,
                &c_mid_late,
                &c_mid_commit.change_id,
                &c_mid_commit.encode_to_vec(),
            ],
        )
        .await
        .unwrap();
    let c_mid_a = vec![0x32; 20];
    let c_mid_b = vec![0x33; 20];
    let c_mid_c = vec![0x34; 20];
    for (cid, label) in [
        (&c_mid_a, "mid-a"),
        (&c_mid_b, "mid-b"),
        (&c_mid_c, "mid-c"),
    ] {
        store
            .put_commit(&repo_id, cid, &make_commit(cid, label))
            .await
            .unwrap();
    }
    let (mp1, mnext1, _) = store
        .list_commits_with_sync(&repo_id, &[], 2, &mid_baseline)
        .await
        .unwrap();
    assert_eq!(mp1, vec![c_mid_a, c_mid_b]);
    assert!(!mnext1.is_empty());

    // Commit `tx_mid` between page 1 and page 2!
    tx_mid.commit().await.unwrap();

    let (mp2, mnext2, msync_after_p2) = store
        .list_commits_with_sync(&repo_id, &mnext1, 2, &mid_baseline)
        .await
        .unwrap();
    assert_eq!(mp2, vec![c_mid_c]);
    assert!(mnext2.is_empty());

    let (m_followup, _, msync_final) = store
        .list_commits_with_sync(&repo_id, &[], 10, &msync_after_p2)
        .await
        .unwrap();
    assert!(
        m_followup.contains(&c_mid_late),
        "commit landing between incremental pages must be discovered on follow-up poll, got {m_followup:?}"
    );
    let (m_empty, _, _) = store
        .list_commits_with_sync(&repo_id, &[], 10, &msync_final)
        .await
        .unwrap();
    assert!(m_empty.is_empty());

    // Concurrent storm of 12 writers on `repo_id` + continuous incremental reader never
    // misses a single commit.
    let storm_count = 12usize;
    let mut expected_storm = HashSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(storm_count + 1));
    let mut writer_handles = Vec::with_capacity(storm_count);
    for i in 0..storm_count {
        let mut cid = vec![0x70; 20];
        cid[19] = i as u8;
        expected_storm.insert(cid.clone());
        let commit = make_commit(&cid, &format!("storm {i}\n"));
        let s = Arc::clone(&store);
        let r = repo_id.clone();
        let b = Arc::clone(&barrier);
        writer_handles.push(tokio::spawn(async move {
            b.wait().await;
            s.put_commit(&r, &cid, &commit).await.unwrap();
        }));
    }
    let mut seen_storm = HashSet::new();
    let mut cursor_tok = msync_final;
    barrier.wait().await;
    for _ in 0..20 {
        let (batch, _, next_tok) = store
            .list_commits_with_sync(&repo_id, &[], 3, &cursor_tok)
            .await
            .unwrap();
        seen_storm.extend(batch);
        cursor_tok = next_tok;
        if seen_storm.len() == storm_count {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    for h in writer_handles {
        h.await.unwrap();
    }
    // Final drain to guarantee every committed storm entry is returned.
    let mut drain_page = Vec::new();
    loop {
        let (batch, next_page, next_tok) = store
            .list_commits_with_sync(&repo_id, &drain_page, 4, &cursor_tok)
            .await
            .unwrap();
        seen_storm.extend(batch);
        if next_page.is_empty() {
            cursor_tok = next_tok;
            break;
        }
        drain_page = next_page;
    }
    // One more poll from the steady-state watermark ensures any commit that committed between
    // storm pagination pages is also caught, followed by an empty steady-state poll.
    let (tail_batch, _, final_tok) = store
        .list_commits_with_sync(&repo_id, &[], 20, &cursor_tok)
        .await
        .unwrap();
    seen_storm.extend(tail_batch);
    assert_eq!(seen_storm, expected_storm);
    let (steady_empty, _, _) = store
        .list_commits_with_sync(&repo_id, &[], 20, &final_tok)
        .await
        .unwrap();
    assert!(steady_empty.is_empty());

    drop(raw_client);
}

#[tokio::test]
async fn test_postgres_project_checked_writes_prevent_cross_project_toctou() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) =
        connect_or_skip("test_postgres_project_checked_writes_prevent_cross_project_toctou").await
    else {
        return;
    };

    let proj_a = unique_id("proj_a");
    let proj_b = unique_id("proj_b");
    let repo_id = unique_id("repo_toctou");
    meta.register_project(&proj_a, None).await.unwrap();
    meta.register_project(&proj_b, None).await.unwrap();
    meta.register_repo_in_project(&repo_id, &proj_a, None)
        .await
        .unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let empty_tree = jj_server_common::EMPTY_TREE_ID_BYTES.to_vec();

    let view1_id = random_bytes(16);
    let view1 = make_view(root_commit.clone());
    let op1_id = random_bytes(16);
    let op1 = make_op(&view1_id, vec![root_op.clone()], "op1");

    // Wrong project must fail with FailedPrecondition and write nothing.
    assert!(matches!(
        meta.put_view_for_project(&repo_id, &proj_b, &view1_id, &view1)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(meta.get_view(&repo_id, &view1_id).await.unwrap().is_none());

    assert!(matches!(
        meta.put_operation_for_project(&repo_id, &proj_b, &op1_id, &op1, true)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(
        meta.get_operation(&repo_id, &op1_id)
            .await
            .unwrap()
            .is_none()
    );

    assert!(matches!(
        meta.publish_operation_for_project(
            &repo_id,
            &proj_b,
            &view1_id,
            &view1,
            &op1_id,
            &op1,
            std::slice::from_ref(&root_op),
            true,
        )
        .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap(),
        Some(vec![root_op.clone()])
    );

    // Requiring dependencies rejects missing views, empty view IDs, and missing parent operations.
    assert!(matches!(
        meta.put_operation_for_project(&repo_id, &proj_a, &op1_id, &op1, true)
            .await,
        Err(StoreError::MissingDependency {
            parent_kind: "operation",
            missing_kind: "view",
            ..
        })
    ));
    assert!(
        meta.get_operation(&repo_id, &op1_id)
            .await
            .unwrap()
            .is_none()
    );

    let op_empty_view_id = random_bytes(16);
    let op_empty_view = make_op(&[], vec![root_op.clone()], "op-empty-view");
    assert!(matches!(
        meta.put_operation_for_project(&repo_id, &proj_a, &op_empty_view_id, &op_empty_view, true)
            .await,
        Err(StoreError::MissingDependency {
            parent_kind: "operation",
            missing_kind: "view",
            id_hex,
        }) if id_hex.is_empty()
    ));
    assert!(
        meta.get_operation(&repo_id, &op_empty_view_id)
            .await
            .unwrap()
            .is_none()
    );

    // Matching project succeeds for view, operation, and atomic publish.
    meta.put_view_for_project(&repo_id, &proj_a, &view1_id, &view1)
        .await
        .unwrap();

    let missing_parent_id = random_bytes(16);
    let op_missing_parent_id = random_bytes(16);
    let op_missing_parent = make_op(&view1_id, vec![missing_parent_id.clone()], "missing-parent");
    assert!(matches!(
        meta.put_operation_for_project(
            &repo_id,
            &proj_a,
            &op_missing_parent_id,
            &op_missing_parent,
            true,
        )
        .await,
        Err(StoreError::MissingDependency {
            parent_kind: "operation",
            missing_kind: "parent operation",
            ..
        })
    ));
    assert!(
        meta.get_operation(&repo_id, &op_missing_parent_id)
            .await
            .unwrap()
            .is_none()
    );

    meta.put_operation_for_project(&repo_id, &proj_a, &op1_id, &op1, true)
        .await
        .unwrap();

    // Idempotent re-write of an already-stored operation short-circuits before dependency checks
    // while preserving the existing payload and still enforcing project ownership.
    let op1_missing_deps = make_op(&[], vec![missing_parent_id], "op1-retry-missing-deps");
    meta.put_operation_for_project(&repo_id, &proj_a, &op1_id, &op1_missing_deps, true)
        .await
        .unwrap();
    assert!(matches!(
        meta.put_operation_for_project(&repo_id, &proj_b, &op1_id, &op1, true)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert_eq!(
        meta.get_operation(&repo_id, &op1_id).await.unwrap(),
        Some(op1)
    );

    assert!(matches!(
        meta.update_op_heads_for_project(
            &repo_id,
            &proj_b,
            std::slice::from_ref(&root_op),
            &op1_id,
            true,
        )
        .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.update_op_heads_cas_for_project(
            &repo_id,
            &proj_b,
            std::slice::from_ref(&root_op),
            &op1_id,
            true,
        )
        .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap(),
        Some(vec![root_op.clone()])
    );

    // Requiring operation existence inside the transaction rejects committing a missing operation.
    let missing_op_id = random_bytes(16);
    assert!(matches!(
        meta.update_op_heads_for_project(
            &repo_id,
            &proj_a,
            std::slice::from_ref(&root_op),
            &missing_op_id,
            true,
        )
        .await,
        Err(StoreError::MissingDependency {
            parent_kind: "op_heads",
            missing_kind: "operation",
            ..
        })
    ));
    assert!(matches!(
        meta.update_op_heads_cas_for_project(
            &repo_id,
            &proj_a,
            std::slice::from_ref(&root_op),
            &missing_op_id,
            true,
        )
        .await,
        Err(StoreError::MissingDependency {
            parent_kind: "op_heads",
            missing_kind: "operation",
            ..
        })
    ));
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap(),
        Some(vec![root_op.clone()])
    );

    let heads_after_update = meta
        .update_op_heads_for_project(
            &repo_id,
            &proj_a,
            std::slice::from_ref(&root_op),
            &op1_id,
            true,
        )
        .await
        .unwrap();
    assert_eq!(heads_after_update, vec![op1_id.clone()]);

    let view2_id = random_bytes(16);
    let view2 = make_view(root_commit.clone());
    let op2_id = random_bytes(16);
    let op2 = make_op(&view2_id, vec![op1_id.clone()], "op2");
    let heads_after_publish = meta
        .publish_operation_for_project(
            &repo_id,
            &proj_a,
            &view2_id,
            &view2,
            &op2_id,
            &op2,
            std::slice::from_ref(&op1_id),
            true,
        )
        .await
        .unwrap();
    assert_eq!(heads_after_publish, vec![op2_id.clone()]);

    let op3_id = random_bytes(16);
    let op3 = make_op(&view2_id, vec![op2_id.clone()], "op3");
    meta.put_operation_for_project(&repo_id, &proj_a, &op3_id, &op3, true)
        .await
        .unwrap();
    meta.update_op_heads_cas_for_project(
        &repo_id,
        &proj_a,
        std::slice::from_ref(&op2_id),
        &op3_id,
        true,
    )
    .await
    .unwrap();
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap(),
        Some(vec![op3_id.clone()])
    );

    #[allow(deprecated)]
    let ws = WorkspaceState {
        repo_id: repo_id.clone(),
        user: "dev@example.com".to_string(),
        workspace_name: "default".to_string(),
        commit_id: root_commit,
        operation_id: op3_id.clone(),
        tree_id: empty_tree.clone(),
        sparse_patterns: vec!["".to_string()],
        tree_ids: vec![empty_tree],
        conflict_labels: vec![],
        sparse_patterns_set: true,
    };
    assert!(matches!(
        meta.put_workspace_cas_for_project(&proj_b, &ws, Some(&[]), true)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(
        meta.get_workspace(&repo_id, "default")
            .await
            .unwrap()
            .is_none()
    );

    // Project ownership is checked before operation existence, and a missing operation is rejected.
    let mut ws_missing_op = ws.clone();
    ws_missing_op.operation_id = missing_op_id.clone();
    assert!(matches!(
        meta.put_workspace_cas_for_project(&proj_b, &ws_missing_op, Some(&[]), true)
            .await,
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        meta.put_workspace_cas_for_project(&proj_a, &ws_missing_op, Some(&[]), true)
            .await,
        Err(StoreError::MissingDependency {
            parent_kind: "workspace",
            missing_kind: "operation",
            id_hex,
        }) if id_hex == hex::encode(&missing_op_id)
    ));
    assert!(
        meta.get_workspace(&repo_id, "default")
            .await
            .unwrap()
            .is_none()
    );

    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "default")
            .await
            .unwrap(),
        Some((proj_a.clone(), None))
    );

    meta.put_workspace_cas_for_project(&proj_a, &ws, Some(&[]), true)
        .await
        .unwrap();
    assert_eq!(
        meta.get_workspace(&repo_id, "default").await.unwrap(),
        Some(ws.clone())
    );
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "default")
            .await
            .unwrap(),
        Some((proj_a.clone(), Some(ws.clone())))
    );
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "absent")
            .await
            .unwrap(),
        Some((proj_a.clone(), None))
    );

    // After repo deletion, project-checked writes return RepoNotFound and atomic lookup returns None.
    assert!(
        meta.delete_repository(&repo_id, Some(&proj_a))
            .await
            .unwrap()
    );
    assert_eq!(
        meta.get_repo_project_and_workspace(&repo_id, "default")
            .await
            .unwrap(),
        None
    );
    assert!(matches!(
        meta.put_workspace_cas_for_project(&proj_a, &ws, Some(&op3_id), true)
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
}

#[tokio::test]
async fn test_postgres_update_op_heads_retry_does_not_resurrect_superseded_and_preserves_ancestor_pruning()
 {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) = connect_or_skip(
        "test_postgres_update_op_heads_retry_does_not_resurrect_superseded_and_preserves_ancestor_pruning",
    )
    .await
    else {
        return;
    };

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let root_commit = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    let view_id = random_bytes(16);
    let view = make_view(root_commit);

    // Retrying `update_op_heads([root], op_a)` after `op_a` was superseded by `op_b`
    // must NOT resurrect `op_a` as a divergent head.
    let repo_retry = unique_id("pg_op_retry");
    meta.register_repo(&repo_retry, None).await.unwrap();
    meta.put_view(&repo_retry, &view_id, &view).await.unwrap();

    let op_a = random_bytes(16);
    let op_b = random_bytes(16);
    meta.put_operation(
        &repo_retry,
        &op_a,
        &make_op(&view_id, vec![root_op.clone()], "op_a"),
    )
    .await
    .unwrap();
    meta.put_operation(
        &repo_retry,
        &op_b,
        &make_op(&view_id, vec![op_a.clone()], "op_b"),
    )
    .await
    .unwrap();

    let heads_a = meta
        .update_op_heads(&repo_retry, std::slice::from_ref(&root_op), &op_a)
        .await
        .unwrap();
    assert_eq!(heads_a, vec![op_a.clone()]);

    let heads_b = meta
        .update_op_heads(&repo_retry, std::slice::from_ref(&op_a), &op_b)
        .await
        .unwrap();
    assert_eq!(heads_b, vec![op_b.clone()]);

    let retry_a = meta
        .update_op_heads(&repo_retry, std::slice::from_ref(&root_op), &op_a)
        .await
        .unwrap();
    assert_eq!(retry_a, vec![op_b.clone()]);
    assert_eq!(
        meta.get_op_heads(&repo_retry).await.unwrap(),
        Some(vec![op_b.clone()])
    );

    // Ancestor pruning: when both `op_anc` and `op_desc` are concurrently present in
    // `op_heads` and already published, `update_op_heads([op_anc, op_desc], op_desc)` must still
    // prune `op_anc` to `[op_desc]`.
    let repo_prune = unique_id("pg_op_prune");
    meta.register_repo(&repo_prune, None).await.unwrap();
    meta.put_view(&repo_prune, &view_id, &view).await.unwrap();

    let op_anc = random_bytes(16);
    let op_desc = random_bytes(16);
    meta.put_operation(
        &repo_prune,
        &op_anc,
        &make_op(&view_id, vec![root_op.clone()], "op_anc"),
    )
    .await
    .unwrap();
    meta.put_operation(
        &repo_prune,
        &op_desc,
        &make_op(&view_id, vec![op_anc.clone()], "op_desc"),
    )
    .await
    .unwrap();

    meta.update_op_heads(&repo_prune, std::slice::from_ref(&root_op), &op_anc)
        .await
        .unwrap();
    let divergent = meta
        .update_op_heads(&repo_prune, &[], &op_desc)
        .await
        .unwrap();
    assert_eq!(divergent, vec![op_anc.clone(), op_desc.clone()]);

    let pruned = meta
        .update_op_heads(&repo_prune, &[op_anc.clone(), op_desc.clone()], &op_desc)
        .await
        .unwrap();
    assert_eq!(pruned, vec![op_desc.clone()]);
    assert_eq!(
        meta.get_op_heads(&repo_prune).await.unwrap(),
        Some(vec![op_desc])
    );
}

fn append_pg_options(base_url: &str, options_value: &str) -> String {
    let trimmed = base_url.trim();
    if trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://") {
        let encoded: String = options_value
            .bytes()
            .map(|b| match b {
                b' ' => "%20".to_string(),
                b'=' => "%3D".to_string(),
                _ => (b as char).to_string(),
            })
            .collect();
        let sep = if trimmed.contains('?') { '&' } else { '?' };
        format!("{trimmed}{sep}options={encoded}")
    } else {
        format!("{trimmed} options='{options_value}'")
    }
}

#[tokio::test]
async fn test_postgres_auto_migrate_and_writes_use_explicit_read_committed() {
    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(base_url) =
        pg_url_or_skip("test_postgres_auto_migrate_and_writes_use_explicit_read_committed")
    else {
        return;
    };
    let Some(base_meta) =
        connect_or_skip("test_postgres_auto_migrate_and_writes_use_explicit_read_committed").await
    else {
        return;
    };

    let schema_name = unique_id("ser_rc");
    let admin = base_meta.checkout_client_for_test().await.unwrap();
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema_name};"))
        .await
        .unwrap();

    // Connect with `default_transaction_isolation=serializable` AND `search_path=<schema_name>`
    // to prove explicit `IsolationLevel::ReadCommitted` on schema migration and mutable
    // transactions.
    let isolated_url = append_pg_options(
        &base_url,
        &format!("-c search_path={schema_name} -c default_transaction_isolation=serializable"),
    );
    let isolated = Arc::new(
        PostgresMetadataStore::connect(&PostgresConnectConfig {
            url: isolated_url,
            max_conns: 8,
            auto_migrate: true,
            ..Default::default()
        })
        .await
        .expect("auto-migrate under serializable session default must succeed"),
    );

    let check_client = isolated.checkout_client_for_test().await.unwrap();
    let has_xid_col: bool = check_client
        .query_one(
            "SELECT EXISTS (
               SELECT 1 FROM pg_attribute a
               JOIN pg_class c ON c.oid = a.attrelid
               JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = current_schema()
                 AND c.relname = 'commits'
                 AND a.attname = 'commit_xid'
                 AND NOT a.attisdropped
             )",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(has_xid_col, "migrated schema must have commits.commit_xid");

    let session_iso: String = check_client
        .query_one("SHOW default_transaction_isolation", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        session_iso, "read committed",
        "post_create must override serializable session default to read committed"
    );
    drop(check_client);

    let proj = "ser-proj";
    isolated.register_project(proj, None).await.unwrap();
    let cid = vec![0x66; 20];
    let commit = Commit {
        commit_id: cid.clone(),
        change_id: vec![0x77; 16],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "explicit read committed commit\n".to_string(),
        ..Default::default()
    };
    isolated.put_commit(proj, &cid, &commit, 1).await.unwrap();
    assert_eq!(isolated.get_commit(proj, &cid).await.unwrap(), Some(commit));

    isolated
        .register_repo_in_project("ser-repo", proj, None)
        .await
        .unwrap();
    let (bound_proj, heads) = isolated
        .get_repo_project_and_op_heads("ser-repo")
        .await
        .unwrap();
    assert_eq!(bound_proj, proj);
    assert_eq!(
        heads,
        vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()]
    );

    // Seed a non-root parent operation so the concurrent put_operation_for_project CTEs read
    // operations (parents_ok) while inserting into operations; under serializable isolation
    // this triggers unretried 40001 SSI conflicts.
    let parent_op_id = vec![0x80; jj_server_common::OPERATION_ID_LENGTH];
    let parent_op = Operation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    isolated
        .put_operation_for_project("ser-repo", proj, &parent_op_id, &parent_op, true)
        .await
        .unwrap();

    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut handles = Vec::with_capacity(8);
    for i in 0u8..8 {
        let isolated = Arc::clone(&isolated);
        let barrier = Arc::clone(&barrier);
        let parent_op_id = parent_op_id.clone();
        handles.push(tokio::spawn(async move {
            let mut op_id = vec![0x88; jj_server_common::OPERATION_ID_LENGTH];
            op_id[0] = i.wrapping_add(1);
            let op = Operation {
                view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
                parents: vec![parent_op_id],
                metadata: None,
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            };
            barrier.wait().await;
            isolated
                .put_operation_for_project("ser-repo", proj, &op_id, &op, true)
                .await
        }));
    }
    for handle in handles {
        handle
            .await
            .unwrap()
            .expect("concurrent put_operation_for_project under serializable default must succeed");
    }

    drop(isolated);
    admin
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema_name} CASCADE"))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_postgres_sync_token_steady_state_future_xmax_and_sanitized_auth_errors() {
    let _exclusive = PG_CLUSTER_TX_GATE.write().await;
    let Some(base_url) = pg_url_or_skip(
        "test_postgres_sync_token_steady_state_future_xmax_and_sanitized_auth_errors",
    ) else {
        return;
    };
    let Some(meta) = connect_or_skip(
        "test_postgres_sync_token_steady_state_future_xmax_and_sanitized_auth_errors",
    )
    .await
    else {
        return;
    };

    let repo_id = unique_id("pg_xmax_guard");
    meta.register_repo(&repo_id, None).await.unwrap();

    // Seed one commit so we have a real `commit_xid` and non-empty project.
    let c1_id = vec![0x31; 20];
    let c1 = Commit {
        commit_id: c1_id.clone(),
        change_id: vec![0x41; 16],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "xmax guard commit\n".to_string(),
        ..Default::default()
    };
    meta.put_commit(&repo_id, &c1_id, &c1, 1).await.unwrap();

    // Steady-state idle cluster: `current_commit_watermark` emits `xmin == xmax`, and polling
    // `list_commit_ids_since` with that exact token must succeed with 0 new commits (never
    // spuriously rejected at the `since == current_xmax` boundary).
    let steady_token = meta.current_commit_watermark(&repo_id).await.unwrap();
    assert_eq!(steady_token.len(), 20);
    assert_eq!(&steady_token[..4], b"pg2:");

    let client = meta.checkout_client_for_test().await.unwrap();
    let xmax_text: String = client
        .query_one("SELECT pg_snapshot_xmax(pg_current_snapshot())::TEXT", &[])
        .await
        .unwrap()
        .get(0);
    let current_xmax: u64 = xmax_text.parse().unwrap();
    let steady_xid = u64::from_be_bytes(steady_token[12..20].try_into().unwrap());
    assert_eq!(
        steady_xid, current_xmax,
        "idle cluster watermark should equal current pg_snapshot_xmax"
    );

    let (steady_ids, next_token, has_more) = meta
        .list_commit_ids_since(&repo_id, &steady_token, 10)
        .await
        .expect("steady-state watermark with since == current_xmax must succeed");
    assert!(steady_ids.is_empty());
    assert!(!has_more);
    assert_eq!(next_token, steady_token);

    // A watermark with matching `system_identifier` but `xid > current_xmax` (simulating PITR
    // xid rewind or a cluster swap) must be rejected with `InvalidArgument` (even for limit=0).
    let cluster_bytes = &steady_token[4..12];
    for future_xid in [current_xmax + 1, current_xmax + 10_000, u64::MAX] {
        let mut future_token = Vec::with_capacity(20);
        future_token.extend_from_slice(b"pg2:");
        future_token.extend_from_slice(cluster_bytes);
        future_token.extend_from_slice(&future_xid.to_be_bytes());
        for limit in [10usize, 0usize] {
            let err = meta
                .list_commit_ids_since(&repo_id, &future_token, limit)
                .await
                .expect_err(&format!(
                    "future watermark xid={future_xid} (xmax={current_xmax}, limit={limit}) must be rejected"
                ));
            assert!(
                matches!(err, StoreError::InvalidArgument(ref msg) if msg.contains("ahead of current cluster snapshot")),
                "expected future-xid InvalidArgument for xid={future_xid}, got {err:?}"
            );
            assert_eq!(
                tonic::Status::from(err).code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    // A page cursor (`pg2p`) with matching `system_identifier` whose `resume_xmin > current_xmax`
    // or `after_xid >= current_xmax` must also be rejected with `InvalidArgument`.
    for (resume_xmin, after_xid) in [
        (current_xmax + 1, current_xmax - 1),
        (current_xmax, current_xmax),
        (current_xmax, current_xmax + 1),
    ] {
        let mut future_page = Vec::with_capacity(4 + 8 + 8 + 8 + 20);
        future_page.extend_from_slice(b"pg2p");
        future_page.extend_from_slice(cluster_bytes);
        future_page.extend_from_slice(&resume_xmin.to_be_bytes());
        future_page.extend_from_slice(&after_xid.to_be_bytes());
        future_page.extend_from_slice(&c1_id);
        let err = meta
            .list_commit_ids_since(&repo_id, &future_page, 10)
            .await
            .expect_err(&format!(
                "future page cursor resume_xmin={resume_xmin} after_xid={after_xid} (xmax={current_xmax}) must be rejected"
            ));
        assert!(
            matches!(err, StoreError::InvalidArgument(ref msg) if msg.contains("ahead of current cluster snapshot")),
            "expected future-xid InvalidArgument for page cursor, got {err:?}"
        );
    }

    // Live PostgreSQL authentication failure (`28P01` invalid password) maps to generic
    // `StoreError::Backend` (`Code::Internal`), never `Unauthenticated`, and never leaks raw
    // PostgreSQL auth text or the password.
    if let Ok(mut parsed) = url::Url::parse(&base_url)
        && parsed.password().is_some()
    {
        parsed
            .set_password(Some("WRONG-LIVE-PG-SECRET-PASSWORD"))
            .unwrap();
        let bad_pw_err = PostgresMetadataStore::connect(&PostgresConnectConfig {
            url: parsed.to_string(),
            max_conns: 2,
            auto_migrate: false,
            ..Default::default()
        })
        .await
        .err()
        .expect("wrong PostgreSQL password must fail connect");
        assert!(
            matches!(bad_pw_err, StoreError::Backend(_)),
            "expected sanitized StoreError::Backend for live PG 28P01, got {bad_pw_err:?}"
        );
        let status = tonic::Status::from(bad_pw_err.clone());
        assert_eq!(status.code(), tonic::Code::Internal);
        let msg = format!("{bad_pw_err} {}", status.message());
        assert!(
            !msg.contains("WRONG-LIVE-PG-SECRET-PASSWORD")
                && !msg.contains("password authentication failed"),
            "live PG 28P01 leaked raw auth error or secret: {msg}"
        );
    }
}

fn namespace_lock_key_for_test(id: &str) -> i64 {
    use sha2::{Digest as _, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(b"jj-server:namespace:");
    hasher.update(id.as_bytes());
    let digest = hasher.finalize();
    let mut key_bytes = [0u8; 8];
    key_bytes.copy_from_slice(&digest[..8]);
    i64::from_be_bytes(key_bytes)
}

#[tokio::test]
async fn test_postgres_concurrent_repo_registration_in_shared_project() {
    let _tx_gate = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) =
        connect_or_skip("test_postgres_concurrent_repo_registration_in_shared_project").await
    else {
        return;
    };

    // Pick a project_id whose lock key lies in the middle half of i64 so the bounded
    // repo_lo / repo_hi search below is effectively deterministic.
    let (project_id, project_lock_key) = std::iter::repeat_with(|| unique_id("pg_conc_proj"))
        .map(|id| {
            let key = namespace_lock_key_for_test(&id);
            (id, key)
        })
        .find(|(_, key)| (i64::MIN / 2..=i64::MAX / 2).contains(key))
        .expect("find project_id with interior advisory-lock key");
    let barrier = Arc::new(tokio::sync::Barrier::new(16));
    let mut handles = Vec::with_capacity(16);
    for i in 0..16 {
        let meta = Arc::clone(&meta);
        let project_id = project_id.clone();
        let barrier = Arc::clone(&barrier);
        let repo_id = format!("{project_id}_repo_{i}");
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let bound = meta
                .register_repo_in_project(&repo_id, &project_id, Some(&format!("Repo {i}")))
                .await
                .expect("concurrent repo registration in same project must succeed");
            assert_eq!(bound, project_id);
            repo_id
        }));
    }

    for handle in handles {
        let repo_id = handle.await.unwrap();
        assert_eq!(
            meta.get_repo_project_id(&repo_id).await.unwrap().as_deref(),
            Some(project_id.as_str())
        );
    }
    assert!(meta.is_project_registered(&project_id).await.unwrap());

    // Pick two repo IDs that exercise both advisory-lock key orderings against project_lock_key.
    let repo_lo = (0..1000)
        .map(|i| format!("{project_id}_shared_lo_{i}"))
        .find(|id| namespace_lock_key_for_test(id) < project_lock_key)
        .expect("find repo_id with lock key < project_lock_key");
    let repo_hi = (0..1000)
        .map(|i| format!("{project_id}_shared_hi_{i}"))
        .find(|id| namespace_lock_key_for_test(id) > project_lock_key)
        .expect("find repo_id with lock key > project_lock_key");

    // Hold a shared advisory lock on the project key in a separate transaction.
    // Registering repos in both key orderings must still finish without blocking,
    // while register_project must wait until the transaction ends.
    let mut raw_client = meta
        .checkout_client_for_test()
        .await
        .expect("checkout pooled postgres client");
    let tx = raw_client.transaction().await.unwrap();
    tx.execute(
        "SELECT pg_advisory_xact_lock_shared($1)",
        &[&project_lock_key],
    )
    .await
    .unwrap();

    for (label, repo_id) in [("key<project", &repo_lo), ("key>project", &repo_hi)] {
        let bound = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            meta.register_repo_in_project(repo_id, &project_id, Some(label)),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("register_repo_in_project ({label}) should not block on a shared project lock")
        })
        .expect("register_repo_in_project under shared project lock should succeed");
        assert_eq!(bound, project_id);
    }

    let meta_excl = Arc::clone(&meta);
    let proj_excl = project_id.clone();
    let mut reg_proj =
        tokio::spawn(async move { meta_excl.register_project(&proj_excl, None).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut reg_proj)
            .await
            .is_err(),
        "register_project should block while the shared project lock is held"
    );

    tx.rollback().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), reg_proj)
        .await
        .expect("register_project should finish after the shared project lock is released")
        .unwrap()
        .unwrap();

    // Holding an exclusive advisory lock on the project key must block register_repo_in_project
    // until rollback, proving the project-level shared lock is still taken.
    let tx_excl = raw_client.transaction().await.unwrap();
    tx_excl
        .execute("SELECT pg_advisory_xact_lock($1)", &[&project_lock_key])
        .await
        .unwrap();
    let blocked_repo_id = format!("{project_id}_blocked_by_excl");
    let meta_blocked = Arc::clone(&meta);
    let proj_blocked = project_id.clone();
    let blocked_repo_clone = blocked_repo_id.clone();
    let mut reg_blocked = tokio::spawn(async move {
        meta_blocked
            .register_repo_in_project(&blocked_repo_clone, &proj_blocked, None)
            .await
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut reg_blocked)
            .await
            .is_err(),
        "register_repo_in_project should block while an exclusive project lock is held"
    );
    tx_excl.rollback().await.unwrap();
    let bound = tokio::time::timeout(std::time::Duration::from_secs(5), reg_blocked)
        .await
        .expect("register_repo_in_project should finish after exclusive project lock rollback")
        .unwrap()
        .unwrap();
    assert_eq!(bound, project_id);

    // Registering a repo whose ID equals the existing project_id into another project must still
    // be rejected by the exclusive lock + shadowing check.
    let other_proj = unique_id("pg_other_proj");
    assert!(matches!(
        meta.register_repo_in_project(&project_id, &other_proj, None)
            .await,
        Err(StoreError::RepoAlreadyExists(_))
    ));
}

#[tokio::test]
async fn test_postgres_concurrent_single_head_cas_and_cte_atomicity() {
    let _tx_gate = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) =
        connect_or_skip("test_postgres_concurrent_single_head_cas_and_cte_atomicity").await
    else {
        return;
    };

    let project_id = unique_id("pg_cas_proj");
    let repo_id = unique_id("pg_cas_repo");
    meta.register_repo_in_project(&repo_id, &project_id, None)
        .await
        .unwrap();

    // Missing-project put_blob_record CTE must fail with RepoNotFound and leave no orphan blob row.
    let orphan_blob_id = random_bytes(jj_server_common::FILE_ID_LENGTH);
    let orphan_err = meta
        .put_blob_record(
            &unique_id("pg_missing_proj"),
            &BlobRecord {
                blob_id: orphan_blob_id.clone(),
                content_size: 4,
                inline_content: Some(Bytes::from_static(b"abcd")),
                primary_location: None,
                replicated_locations: Vec::new(),
            },
        )
        .await
        .expect_err("put_blob_record for missing project must fail");
    assert!(matches!(orphan_err, StoreError::RepoNotFound { .. }));
    assert!(
        meta.get_global_blob_record(&orphan_blob_id)
            .await
            .unwrap()
            .is_none(),
        "failed put_blob_record CTE must roll back blobs insert"
    );

    // Missing-project put_tree CTE must fail with RepoNotFound and leave no orphan rows.
    let missing_tree_proj = unique_id("pg_missing_tree_proj");
    let orphan_tree_id = random_bytes(jj_server_common::TREE_ID_LENGTH);
    let orphan_tree_err = meta
        .put_tree(
            &missing_tree_proj,
            &orphan_tree_id,
            &[TreeEntry {
                name: "file.txt".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: random_bytes(jj_server_common::FILE_ID_LENGTH),
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
            }],
        )
        .await
        .expect_err("put_tree for missing project must fail");
    assert!(matches!(orphan_tree_err, StoreError::RepoNotFound { .. }));
    let pg_client = meta.checkout_client_for_test().await.unwrap();
    let orphan_trees: i64 = pg_client
        .query_one(
            "SELECT COUNT(*) FROM trees WHERE project_id = $1 AND tree_id = $2",
            &[&missing_tree_proj, &orphan_tree_id],
        )
        .await
        .unwrap()
        .get(0);
    let orphan_entries: i64 = pg_client
        .query_one(
            "SELECT COUNT(*) FROM tree_entries WHERE project_id = $1 AND tree_id = $2",
            &[&missing_tree_proj, &orphan_tree_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        orphan_trees, 0,
        "failed put_tree CTE must leave no trees row"
    );
    assert_eq!(
        orphan_entries, 0,
        "failed put_tree CTE must leave no tree_entries rows"
    );

    // Prepare 8 candidate operations off the initial root head.
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let mut candidate_ops = Vec::with_capacity(8);
    for i in 0u8..8 {
        let mut op_id = random_bytes(jj_server_common::OPERATION_ID_LENGTH);
        op_id[0] = i.wrapping_add(1);
        let op = Operation {
            view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
            parents: vec![root_op.clone()],
            metadata: None,
            commit_predecessors: Vec::new(),
            commit_predecessors_set: true,
        };
        meta.put_operation_for_project(&repo_id, &project_id, &op_id, &op, true)
            .await
            .unwrap();
        candidate_ops.push(op_id);
    }

    // Race all 8 single-head CAS operations simultaneously against root_op.
    // Exactly one must win and the remaining 7 must receive CasConflict, leaving a single head.
    let barrier = Arc::new(tokio::sync::Barrier::new(candidate_ops.len()));
    let mut handles = Vec::with_capacity(candidate_ops.len());
    for op_id in candidate_ops.clone() {
        let meta = Arc::clone(&meta);
        let repo_id = repo_id.clone();
        let root_op = root_op.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let res = meta
                .compare_and_swap_op_heads(&repo_id, &[root_op], &op_id)
                .await;
            (op_id, res)
        }));
    }

    let mut winners = Vec::new();
    let mut conflicts = 0usize;
    for handle in handles {
        let (op_id, res) = handle.await.unwrap();
        match res {
            Ok(()) => winners.push(op_id),
            Err(StoreError::CasConflict(_)) => conflicts += 1,
            Err(other) => panic!("unexpected CAS error: {other:?}"),
        }
    }
    assert_eq!(winners.len(), 1, "exactly one CAS racer must win");
    assert_eq!(conflicts, candidate_ops.len() - 1);
    let winner = winners[0].clone();
    let final_heads = meta.get_op_heads(&repo_id).await.unwrap().unwrap();
    assert_eq!(final_heads, winners);

    // Verify published flag: TRUE for the CAS winner and FALSE for every loser.
    for op_id in &candidate_ops {
        let published: bool = pg_client
            .query_one(
                "SELECT published FROM operations WHERE repo_id = $1 AND op_id = $2",
                &[&repo_id, op_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            published,
            op_id == &winner,
            "published flag must be true only for the CAS winner"
        );
    }

    // Single-head CAS CTE with require_op_exists = true must reject a missing new_id
    // with MissingDependency and leave op_heads untouched.
    let missing_op_id = random_bytes(jj_server_common::OPERATION_ID_LENGTH);
    let missing_err = meta
        .update_op_heads_cas_for_project(
            &repo_id,
            &project_id,
            std::slice::from_ref(&winner),
            &missing_op_id,
            true,
        )
        .await
        .expect_err("CAS to missing op_id with require_op_exists=true must fail");
    assert!(matches!(missing_err, StoreError::MissingDependency { .. }));
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap().unwrap(),
        vec![winner.clone()],
        "failed single-head CAS must not modify op_heads"
    );

    // Replay-resurrection protection: once winner is superseded, replaying an update_op_heads
    // for winner must not add it back because operations.published is already TRUE.
    let newer_op_id = random_bytes(jj_server_common::OPERATION_ID_LENGTH);
    let newer_op = Operation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![winner.clone()],
        metadata: None,
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    meta.put_operation_for_project(&repo_id, &project_id, &newer_op_id, &newer_op, true)
        .await
        .unwrap();
    meta.update_op_heads_cas_for_project(
        &repo_id,
        &project_id,
        std::slice::from_ref(&winner),
        &newer_op_id,
        true,
    )
    .await
    .unwrap();
    let after_replay = meta
        .update_op_heads(&repo_id, &[root_op], &winner)
        .await
        .unwrap();
    assert_eq!(
        after_replay,
        vec![newer_op_id.clone()],
        "replaying already-published CAS winner must not resurrect it"
    );
    assert_eq!(
        meta.get_op_heads(&repo_id).await.unwrap().unwrap(),
        vec![newer_op_id]
    );
}

#[tokio::test]
async fn test_postgres_write_files_and_batch_write_multi_wave_above_concurrency() {
    use jj_server::backend::JjServerBackendService;
    use jj_server::hash_utils::{
        compute_git_commit_hash, compute_git_tree_hash, try_compute_git_blob_hash,
    };
    use jj_server_common::backend::backend_service_server::BackendService as _;
    use jj_server_common::backend::{
        BatchCommitItem, BatchPublishOperation, BatchSymlinkItem, BatchTreeItem, BatchWriteRequest,
        File, HashAlgorithm, RegisterRepositoryRequest, Signature, Timestamp, TreeEntry, TreeValue,
        WriteFileItem, WriteFilesRequest, tree_value,
    };
    use jj_server_common::op_store::{Operation, OperationMetadata, View};

    let _shared = PG_CLUSTER_TX_GATE.read().await;
    let Some(meta) =
        connect_or_skip("test_postgres_write_files_and_batch_write_multi_wave_above_concurrency")
            .await
    else {
        return;
    };

    let store = Arc::new(CompositeStore::new(meta, Arc::new(MemoryBlobStore::new())));
    let svc = JjServerBackendService::new(store.clone());
    let proj_id = unique_id("pg-bw-proj");
    let repo_id = unique_id("pg-bw-repo");

    svc.register_repository(tonic::Request::new(RegisterRepositoryRequest {
        project_id: proj_id.clone(),
        repo_id: Some(repo_id.clone()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    // 1. WriteFiles with 24 files (> BATCH_WRITE_CONCURRENCY = 16).
    let wf_items: Vec<WriteFileItem> = (0..24usize)
        .map(|i| WriteFileItem {
            content: format!("pg write_files payload {i}\n").into_bytes(),
            path: format!("wf/file_{i:02}.txt"),
            expected_file_id: None,
        })
        .collect();
    let wf_resp = svc
        .write_files(tonic::Request::new(WriteFilesRequest {
            project_id: proj_id.clone(),
            files: wf_items,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(wf_resp.file_ids.len(), 24);

    // 2. BatchWrite with 24 files, 20 symlinks, 2-level nested trees (parent listed before child),
    //    2 stacked commits (child listed before parent), and atomic PublishOperation.
    let mut bw_files = Vec::with_capacity(24);
    let mut sub_entries = Vec::with_capacity(44);
    for i in 0..24usize {
        let content = format!("pg batch_write payload {i}\n").into_bytes();
        let fid = try_compute_git_blob_hash(&content).unwrap();
        bw_files.push(WriteFileItem {
            content,
            path: format!("sub/f_{i:02}.txt"),
            expected_file_id: Some(fid.clone()),
        });
        sub_entries.push(TreeEntry {
            name: format!("f_{i:02}.txt"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: fid,
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
        });
    }

    let mut bw_symlinks = Vec::with_capacity(20);
    for i in 0..20usize {
        let target = format!("f_{i:02}.txt");
        let sid = try_compute_git_blob_hash(target.as_bytes()).unwrap();
        bw_symlinks.push(BatchSymlinkItem {
            target,
            path: format!("sub/l_{i:02}"),
            expected_symlink_id: Some(sid.clone()),
        });
        sub_entries.push(TreeEntry {
            name: format!("l_{i:02}"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::SymlinkId(sid)),
            }),
        });
    }

    let sub_tree_id = compute_git_tree_hash(&sub_entries).unwrap();
    let root_entries = vec![TreeEntry {
        name: "sub".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::TreeId(sub_tree_id.clone())),
        }),
    }];
    let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();

    let sig = Signature {
        name: "PG Bench".to_string(),
        email: "pg@example.com".to_string(),
        timestamp: Some(Timestamp {
            millis_since_epoch: 1_700_000_000_000,
            tz_offset: 0,
        }),
    };
    let c1 = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x41; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![root_tree_id.clone()],
        description: "pg batch parent\n".to_string(),
        author: Some(sig.clone()),
        committer: Some(sig.clone()),
        ..Default::default()
    };
    let c1_id = compute_git_commit_hash(&c1).unwrap();
    let c2 = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x42; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![c1_id.clone()],
        root_tree_id: vec![root_tree_id.clone()],
        description: "pg batch child\n".to_string(),
        author: Some(sig.clone()),
        committer: Some(sig),
        ..Default::default()
    };
    let c2_id = compute_git_commit_hash(&c2).unwrap();

    let mut wc_commit_ids = HashMap::new();
    wc_commit_ids.insert("default".to_string(), c2_id.clone());
    let view = View {
        head_ids: vec![c2_id.clone()],
        wc_commit_ids,
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op = Operation {
        view_id: Vec::new(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata {
            description: "pg batch publish".to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    let bw_resp = svc
        .batch_write(tonic::Request::new(BatchWriteRequest {
            project_id: proj_id.clone(),
            files: bw_files,
            symlinks: bw_symlinks,
            trees: vec![
                BatchTreeItem {
                    path: String::new(),
                    entries: root_entries,
                    expected_tree_id: Some(root_tree_id),
                },
                BatchTreeItem {
                    path: "sub".to_string(),
                    entries: sub_entries,
                    expected_tree_id: Some(sub_tree_id),
                },
            ],
            commits: vec![
                BatchCommitItem { commit: Some(c2) },
                BatchCommitItem { commit: Some(c1) },
            ],
            publish: Some(BatchPublishOperation {
                repo_id: repo_id.clone(),
                view: Some(view),
                operation: Some(op),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(bw_resp.file_ids.len(), 24);
    assert_eq!(bw_resp.symlink_ids.len(), 20);
    assert_eq!(bw_resp.tree_ids.len(), 2);
    assert_eq!(bw_resp.commit_ids, vec![c2_id.clone(), c1_id]);
    let pub_resp = bw_resp.publish.expect("publish response expected");
    assert_eq!(
        store.get_op_heads(&repo_id).await.unwrap(),
        vec![pub_resp.operation_id]
    );
    assert_eq!(
        store
            .get_commit(&proj_id, &c2_id)
            .await
            .unwrap()
            .description,
        "pg batch child\n"
    );
}
