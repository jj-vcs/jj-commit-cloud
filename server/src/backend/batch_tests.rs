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

use std::collections::HashMap;
use std::sync::Arc;

use jj_server_common::backend::backend_service_server::BackendService;
use jj_server_common::backend::*;
use jj_server_common::op_store::{Operation, OperationMetadata, View};
use tokio_stream::StreamExt as _;
use tonic::Request;

use super::JjServerBackendService;
use crate::auth::{
    ACTOR_SUB_EXTERNAL_ID_KEY, ACTOR_UID_EXTERNAL_ID_KEY, CallerIdentity, CallerKind,
};
use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};
use crate::metrics::ServerMetrics;
use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode};
use crate::store::{
    BlobStore, CompositeStore, MemoryBlobStore, MemoryMetadataStore, SqliteMetadataStore,
    StoreError, StoreResult,
};

fn test_commit(
    change_id_byte: u8,
    parents: Vec<Vec<u8>>,
    root_tree_id: Vec<u8>,
    description: &str,
) -> Commit {
    Commit {
        commit_id: Vec::new(),
        change_id: vec![change_id_byte; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: parents,
        root_tree_id: vec![root_tree_id],
        description: description.to_string(),
        author: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_700_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
        raw_git_commit: Vec::new(),
        external_ids: HashMap::new(),
    }
}

fn file_entry(name: &str, id: Vec<u8>, executable: bool) -> TreeEntry {
    TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id,
                executable,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    }
}

fn tree_entry(name: &str, id: Vec<u8>) -> TreeEntry {
    TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::TreeId(id)),
        }),
    }
}

fn symlink_entry(name: &str, id: Vec<u8>) -> TreeEntry {
    TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(id)),
        }),
    }
}

#[tokio::test]
async fn write_files_persists_deduplicates_and_enforces_validation_and_limits() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerBackendService::new(store.clone());

    // Unregistered project fails closed even on an empty batch.
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "missing-proj".to_string(),
            files: Vec::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);

    svc.register_project(Request::new(RegisterProjectRequest {
        project_id: Some("proj-wf".to_string()),
        name: None,
    }))
    .await
    .unwrap();

    // Empty batch on registered project returns OK with empty file_ids.
    let empty_resp = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: Vec::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(empty_resp.file_ids.is_empty());

    // Multi-file upload with duplicate payloads returns 1:1 positional IDs and readable blobs.
    let expected_a = try_compute_git_blob_hash(b"alpha").unwrap();
    let expected_b = try_compute_git_blob_hash(b"beta").unwrap();
    let resp = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![
                WriteFileItem {
                    content: b"alpha".to_vec(),
                    path: "src/a.txt".to_string(),
                    expected_file_id: Some(expected_a.clone()),
                },
                WriteFileItem {
                    content: b"beta".to_vec(),
                    path: "src/b.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: b"alpha".to_vec(),
                    path: "src/a_copy.txt".to_string(),
                    expected_file_id: Some(expected_a.clone()),
                },
            ],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        resp.file_ids,
        vec![expected_a.clone(), expected_b.clone(), expected_a.clone()]
    );

    let mut stream = svc
        .read_file(Request::new(ReadFileRequest {
            project_id: "proj-wf".to_string(),
            file_id: expected_b,
            offset: 0,
            max_bytes: 0,
            path: "src/b.txt".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    let mut got = Vec::new();
    while let Some(chunk) = stream.next().await {
        got.extend_from_slice(&chunk.unwrap().chunk);
    }
    assert_eq!(got, b"beta");

    // Digest mismatch rejects upfront without writing earlier items.
    let never_written = try_compute_git_blob_hash(b"never-written").unwrap();
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![
                WriteFileItem {
                    content: b"never-written".to_vec(),
                    path: "ok.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: b"bad".to_vec(),
                    path: "bad.txt".to_string(),
                    expected_file_id: Some(vec![0x99; jj_server_common::FILE_ID_LENGTH]),
                },
            ],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        store
            .get_file_range("proj-wf", &never_written, 0, None)
            .await
            .is_err(),
        "upfront validation failure must not persist earlier items"
    );

    // Malformed path rejected with INVALID_ARGUMENT.
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![WriteFileItem {
                content: b"x".to_vec(),
                path: "../escape".to_string(),
                expected_file_id: None,
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Count limit rejected with INVALID_ARGUMENT.
    let too_many: Vec<WriteFileItem> = (0..=jj_server_common::MAX_WRITE_FILES_COUNT)
        .map(|_| WriteFileItem {
            content: Vec::new(),
            path: String::new(),
            expected_file_id: None,
        })
        .collect();
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: too_many,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Byte limit rejected with RESOURCE_EXHAUSTED.
    let err = svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-wf".to_string(),
            files: vec![WriteFileItem {
                content: vec![0u8; jj_server_common::MAX_BATCH_FILE_BYTES + 1],
                path: "huge.bin".to_string(),
                expected_file_id: None,
            }],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
}

#[tokio::test]
async fn batch_write_topologically_orders_trees_commits_and_publishes_atomically() {
    let tmp = tempfile::tempdir().unwrap();
    let sqlite_meta = Arc::new(
        SqliteMetadataStore::open(&tmp.path().join("batch.db")).expect("open sqlite store"),
    );
    let store = Arc::new(CompositeStore::new(
        sqlite_meta,
        Arc::new(MemoryBlobStore::new()),
    ));
    let svc = JjServerBackendService::new(store.clone());

    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-bw".to_string(),
        repo_id: Some("repo-bw".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    let file_bytes = b"hello batch world".to_vec();
    let file_id = try_compute_git_blob_hash(&file_bytes).unwrap();
    let sym_target = "../target.txt".to_string();
    let sym_id = try_compute_git_blob_hash(sym_target.as_bytes()).unwrap();

    let sub_entries = vec![
        file_entry("hello.txt", file_id.clone(), false),
        symlink_entry("link", sym_id.clone()),
    ];
    let sub_tree_id = compute_git_tree_hash(&sub_entries).unwrap();
    let root_entries = vec![tree_entry("dir", sub_tree_id.clone())];
    let root_tree_id = compute_git_tree_hash(&root_entries).unwrap();

    let c1 = test_commit(
        0x11,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id.clone(),
        "first commit",
    );
    let c1_id = crate::hash_utils::compute_git_commit_hash(&c1).unwrap();
    let mut c2 = test_commit(
        0x22,
        vec![c1_id.clone()],
        root_tree_id.clone(),
        "second commit",
    );
    // Client-supplied actor-sub must be stripped and replaced with verified identity.
    c2.external_ids
        .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoofed".to_vec());
    let c2_id = crate::hash_utils::compute_git_commit_hash(&c2).unwrap();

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
            start_time_millis: 1_700_000_000_000,
            end_time_millis: 1_700_000_000_100,
            description: "batch commit".to_string(),
            is_snapshot: false,
            workspace_name: Some("default".to_string()),
            hostname: "host".to_string(),
            username: "alice".to_string(),
            attributes: HashMap::new(),
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    // Intentionally supply parent tree before child tree and child commit before parent commit.
    let mut req = Request::new(BatchWriteRequest {
        project_id: "proj-bw".to_string(),
        files: vec![WriteFileItem {
            content: file_bytes,
            path: "dir/hello.txt".to_string(),
            expected_file_id: Some(file_id.clone()),
        }],
        symlinks: vec![BatchSymlinkItem {
            target: sym_target,
            path: "dir/link".to_string(),
            expected_symlink_id: Some(sym_id.clone()),
        }],
        trees: vec![
            BatchTreeItem {
                path: String::new(),
                entries: root_entries,
                expected_tree_id: Some(root_tree_id.clone()),
            },
            BatchTreeItem {
                path: "dir".to_string(),
                entries: sub_entries,
                expected_tree_id: Some(sub_tree_id.clone()),
            },
        ],
        commits: vec![
            BatchCommitItem { commit: Some(c2) },
            BatchCommitItem { commit: Some(c1) },
        ],
        publish: Some(BatchPublishOperation {
            repo_id: "repo-bw".to_string(),
            view: Some(view),
            operation: Some(op),
            old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        }),
    });
    req.extensions_mut().insert(CallerIdentity {
        kind: CallerKind::OidcUser,
        subject: "verified-user".to_string(),
        actor_uid: Some("uid-42".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
    });

    let resp = svc.batch_write(req).await.unwrap().into_inner();
    assert_eq!(resp.file_ids, vec![file_id]);
    assert_eq!(resp.symlink_ids, vec![sym_id]);
    assert_eq!(resp.tree_ids, vec![root_tree_id, sub_tree_id]);
    assert_eq!(resp.commit_ids, vec![c2_id.clone(), c1_id]);

    let pub_resp = resp.publish.expect("publish response should be populated");
    assert_eq!(
        pub_resp.current_op_head_ids,
        vec![pub_resp.operation_id.clone()]
    );

    // Stored commit must carry server-verified actor attribution, not spoofed client input.
    let stored_c2 = store.get_commit("proj-bw", &c2_id).await.unwrap();
    assert_eq!(
        stored_c2
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"verified-user".as_slice())
    );
    assert_eq!(
        stored_c2
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-42".as_slice())
    );

    // Active op heads reflect the published operation.
    let heads = store.get_op_heads("repo-bw").await.unwrap();
    assert_eq!(heads, vec![pub_resp.operation_id]);
}

#[tokio::test]
async fn batch_write_enforces_write_before_publish_cycles_binding_and_quarantine() {
    let store = Arc::new(CompositeStore::in_memory());
    let kill_switch = ReconcileKillSwitch::new();
    let svc =
        JjServerBackendService::new(store.clone()).with_reconcile_kill_switch(kill_switch.clone());

    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-a".to_string(),
        repo_id: Some("repo-a".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();
    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-b".to_string(),
        repo_id: Some("repo-b".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    // 1. Missing dependency on a commit fails with FAILED_PRECONDITION and never publishes OpHeads.
    let missing_tree = vec![0xaa; jj_server_common::TREE_ID_LENGTH];
    let bad_commit = test_commit(
        0x33,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        missing_tree,
        "missing tree",
    );
    let bad_commit_id = crate::hash_utils::compute_git_commit_hash(&bad_commit).unwrap();
    let view = View {
        head_ids: vec![bad_commit_id.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op = Operation {
        view_id: Vec::new(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata::default()),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: Vec::new(),
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: vec![BatchCommitItem {
                commit: Some(bad_commit),
            }],
            publish: Some(BatchPublishOperation {
                repo_id: "repo-a".to_string(),
                view: Some(view.clone()),
                operation: Some(op.clone()),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        store.get_op_heads("repo-a").await.unwrap(),
        vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        "failed BatchWrite must never advance OpHeads"
    );

    // 2. Repo-to-project binding mismatch fails with FAILED_PRECONDITION before writing any file.
    let probe_file_id = try_compute_git_blob_hash(b"binding-probe").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: vec![WriteFileItem {
                content: b"binding-probe".to_vec(),
                path: "probe.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: Some(BatchPublishOperation {
                repo_id: "repo-b".to_string(),
                view: Some(view.clone()),
                operation: Some(op.clone()),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        store
            .get_file_range("proj-a", &probe_file_id, 0, None)
            .await
            .is_err(),
        "repo-to-project mismatch must fail before persisting any files"
    );

    // 3. Quarantine kill switch rejects BatchWrite with publish before writing any files.
    kill_switch
        .set_mode("repo-a", ReconcileRepoMode::Quarantine)
        .unwrap();
    let q_file_id = try_compute_git_blob_hash(b"quarantine-probe").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: vec![WriteFileItem {
                content: b"quarantine-probe".to_vec(),
                path: "q.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: Some(BatchPublishOperation {
                repo_id: "repo-a".to_string(),
                view: Some(view),
                operation: Some(op),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        store
            .get_file_range("proj-a", &q_file_id, 0, None)
            .await
            .is_err(),
        "quarantined repo must reject BatchWrite before writing files"
    );

    // 4. Exceeding MAX_BATCH_OBJECTS fails upfront with INVALID_ARGUMENT.
    let too_many_files: Vec<WriteFileItem> = (0..=jj_server_common::MAX_BATCH_OBJECTS)
        .map(|_| WriteFileItem {
            content: Vec::new(),
            path: String::new(),
            expected_file_id: None,
        })
        .collect();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: too_many_files,
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 5. BatchWrite accepts 1,001 small files (above WriteFiles's 1,000 cap, within MAX_BATCH_OBJECTS).
    let over_1000_files: Vec<WriteFileItem> = (0..1_001usize)
        .map(|i| WriteFileItem {
            content: format!("f{i}").into_bytes(),
            path: format!("f{i}.txt"),
            expected_file_id: None,
        })
        .collect();
    let ok_resp = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-a".to_string(),
            files: over_1000_files,
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ok_resp.file_ids.len(), 1_001);
}

#[test]
fn topological_waves_rejects_self_loops_and_multi_node_cycles() {
    let self_loop = super::batch::topological_waves(
        vec![(vec![1u8], vec![vec![1u8]])],
        |(id, _)| id.as_slice(),
        |(_, deps)| deps.clone(),
        "cycle",
    );
    assert_eq!(self_loop.unwrap_err().code(), tonic::Code::InvalidArgument);

    let two_cycle = super::batch::topological_waves(
        vec![(vec![1u8], vec![vec![2u8]]), (vec![2u8], vec![vec![1u8]])],
        |(id, _)| id.as_slice(),
        |(_, deps)| deps.clone(),
        "cycle",
    );
    assert_eq!(two_cycle.unwrap_err().code(), tonic::Code::InvalidArgument);
}

struct CappedBlobStore {
    inner: MemoryBlobStore,
    max_blob_bytes: u64,
}

#[async_trait::async_trait]
impl BlobStore for CappedBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    fn max_blob_size_bytes(&self) -> Option<u64> {
        Some(self.max_blob_bytes)
    }

    async fn put_blob(&self, blob_id: &[u8], data: bytes::Bytes) -> StoreResult<()> {
        self.inner.put_blob(blob_id, data).await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<bytes::Bytes>> {
        self.inner.get_blob(blob_id).await
    }

    async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
        self.inner.has_blob(blob_id).await
    }
}

#[tokio::test]
async fn batch_write_enforces_shared_inline_symlink_and_max_blob_size_limits() {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerBackendService::new(store.clone());

    svc.register_project(Request::new(RegisterProjectRequest {
        project_id: Some("proj-lim".to_string()),
        name: None,
    }))
    .await
    .unwrap();

    // 1. Symlink payload alone exceeding MAX_BATCH_FILE_BYTES fails upfront with RESOURCE_EXHAUSTED.
    let small_file_id = try_compute_git_blob_hash(b"kept-out").unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-lim".to_string(),
            files: vec![WriteFileItem {
                content: b"kept-out".to_vec(),
                path: "small.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: vec![BatchSymlinkItem {
                target: "s".repeat(jj_server_common::MAX_BATCH_FILE_BYTES + 1),
                path: "huge-link".to_string(),
                expected_symlink_id: None,
            }],
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        store
            .get_file_range("proj-lim", &small_file_id, 0, None)
            .await
            .is_err(),
        "oversized symlink batch must fail before writing files"
    );

    // 2. Combined file + symlink payload exceeding MAX_BATCH_FILE_BYTES fails upfront even when
    //    each individually fits within MAX_BATCH_FILE_BYTES.
    let half_plus = jj_server_common::MAX_BATCH_FILE_BYTES / 2 + 1;
    let half_file = vec![b'a'; half_plus];
    let half_file_id = try_compute_git_blob_hash(&half_file).unwrap();
    let half_sym = "b".repeat(half_plus);
    let half_sym_id = try_compute_git_blob_hash(half_sym.as_bytes()).unwrap();
    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-lim".to_string(),
            files: vec![WriteFileItem {
                content: half_file,
                path: "half.bin".to_string(),
                expected_file_id: None,
            }],
            symlinks: vec![BatchSymlinkItem {
                target: half_sym,
                path: "half-link".to_string(),
                expected_symlink_id: None,
            }],
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        store
            .get_file_range("proj-lim", &half_file_id, 0, None)
            .await
            .is_err(),
        "combined file+symlink overflow must fail before persisting files"
    );
    assert!(
        store.get_symlink("proj-lim", &half_sym_id).await.is_err(),
        "combined file+symlink overflow must fail before persisting symlinks"
    );

    // 3. Per-file store max_blob_size_bytes() < MAX_BATCH_FILE_BYTES rejects upfront in both
    //    WriteFiles and BatchWrite without persisting earlier items.
    let capped_store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(CappedBlobStore {
            inner: MemoryBlobStore::new(),
            max_blob_bytes: 64,
        }),
    ));
    let capped_svc = JjServerBackendService::new(capped_store.clone());
    capped_svc
        .register_project(Request::new(RegisterProjectRequest {
            project_id: Some("proj-cap".to_string()),
            name: None,
        }))
        .await
        .unwrap();

    let ok_bytes = b"under-cap".to_vec();
    let ok_id = try_compute_git_blob_hash(&ok_bytes).unwrap();
    let err = capped_svc
        .write_files(Request::new(WriteFilesRequest {
            project_id: "proj-cap".to_string(),
            files: vec![
                WriteFileItem {
                    content: ok_bytes.clone(),
                    path: "ok.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: vec![b'x'; 65],
                    path: "over.bin".to_string(),
                    expected_file_id: None,
                },
            ],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        capped_store
            .get_file_range("proj-cap", &ok_id, 0, None)
            .await
            .is_err(),
        "per-blob cap rejection in WriteFiles must happen before persisting earlier items"
    );

    let err = capped_svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-cap".to_string(),
            files: vec![
                WriteFileItem {
                    content: ok_bytes,
                    path: "ok.txt".to_string(),
                    expected_file_id: None,
                },
                WriteFileItem {
                    content: vec![b'y'; 65],
                    path: "over.bin".to_string(),
                    expected_file_id: None,
                },
            ],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(
        capped_store
            .get_file_range("proj-cap", &ok_id, 0, None)
            .await
            .is_err(),
        "per-blob cap rejection in BatchWrite must happen before persisting earlier items"
    );
}

#[tokio::test]
async fn batch_write_records_commit_metrics_on_mid_wave_failure() {
    let store = Arc::new(CompositeStore::in_memory());
    let metrics = ServerMetrics::new();
    let svc = JjServerBackendService::with_metrics(store.clone(), metrics.clone());

    svc.register_project(Request::new(RegisterProjectRequest {
        project_id: Some("proj-metrics".to_string()),
        name: None,
    }))
    .await
    .unwrap();

    let c_ok = test_commit(
        0x41,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
        "persisted sibling",
    );
    let c_ok_id = crate::hash_utils::compute_git_commit_hash(&c_ok).unwrap();
    let c_bad = test_commit(
        0x42,
        vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        vec![0xee; jj_server_common::TREE_ID_LENGTH],
        "missing tree sibling",
    );

    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-metrics".to_string(),
            files: Vec::new(),
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: vec![
                BatchCommitItem { commit: Some(c_ok) },
                BatchCommitItem {
                    commit: Some(c_bad),
                },
            ],
            publish: None,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        store.has_commit("proj-metrics", &c_ok_id).await.unwrap(),
        "first sibling commit should have persisted before wave failed"
    );
    assert_eq!(
        metrics.snapshot().total_commits,
        1,
        "persisted commit must be counted in metrics even when a wave sibling fails"
    );
}

#[tokio::test]
async fn publish_operation_rejects_root_operation_id_before_repo_lookup() {
    let store = CompositeStore::in_memory();
    let view = View::default();
    let op = Operation::default();
    let err = store
        .publish_operation(
            "unregistered-repo",
            &[0x11; jj_server_common::VIEW_ID_LENGTH],
            &view,
            &jj_server_common::ROOT_OPERATION_ID_BYTES,
            &op,
            &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, StoreError::InvalidArgument(_)),
        "expected InvalidArgument before repo lookup, got {err:?}"
    );
}

struct QuarantineOnPutBlobStore {
    inner: MemoryBlobStore,
    kill_switch: ReconcileKillSwitch,
    repo_id: String,
}

#[async_trait::async_trait]
impl BlobStore for QuarantineOnPutBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    async fn put_blob(&self, blob_id: &[u8], data: bytes::Bytes) -> StoreResult<()> {
        self.inner.put_blob(blob_id, data).await?;
        self.kill_switch
            .set_mode(&self.repo_id, ReconcileRepoMode::Quarantine)
            .unwrap();
        Ok(())
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<bytes::Bytes>> {
        self.inner.get_blob(blob_id).await
    }

    async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
        self.inner.has_blob(blob_id).await
    }
}

#[tokio::test]
async fn batch_write_rechecks_quarantine_before_stage4_publish() {
    let kill_switch = ReconcileKillSwitch::new();
    let store = Arc::new(CompositeStore::new(
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(QuarantineOnPutBlobStore {
            inner: MemoryBlobStore::new(),
            kill_switch: kill_switch.clone(),
            repo_id: "repo-q".to_string(),
        }),
    ));
    let svc = JjServerBackendService::new(store.clone()).with_reconcile_kill_switch(kill_switch);

    svc.register_repository(Request::new(RegisterRepositoryRequest {
        project_id: "proj-q".to_string(),
        repo_id: Some("repo-q".to_string()),
        name: None,
        hash_algorithm: HashAlgorithm::Sha1 as i32,
    }))
    .await
    .unwrap();

    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op = Operation {
        view_id: Vec::new(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata::default()),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };

    let err = svc
        .batch_write(Request::new(BatchWriteRequest {
            project_id: "proj-q".to_string(),
            files: vec![WriteFileItem {
                content: b"trigger-quarantine".to_vec(),
                path: "trigger.txt".to_string(),
                expected_file_id: None,
            }],
            symlinks: Vec::new(),
            trees: Vec::new(),
            commits: Vec::new(),
            publish: Some(BatchPublishOperation {
                repo_id: "repo-q".to_string(),
                view: Some(view),
                operation: Some(op),
                old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        store.get_op_heads("repo-q").await.unwrap(),
        vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        "mid-batch quarantine must block Stage 4 publish"
    );
}
