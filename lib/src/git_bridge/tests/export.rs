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

use std::collections::HashMap;
use std::sync::Arc;

use gix::objs::WriteTo as _;
use gix::prelude::Write as _;
use jj_server_common::backend::{
    Commit, File, SecureSig, Signature, Timestamp, TreeEntry, TreeValue, tree_value,
};
use jj_server_common::op_store::op_store_service_server::OpStoreServiceServer;
use jj_server_common::op_store::{RefTarget, RefTargetTerm};
use jj_server_common::{
    CHANGE_ID_LENGTH, COMMIT_ID_LENGTH, EMPTY_TREE_ID_BYTES, ROOT_COMMIT_ID_BYTES, TREE_ID_LENGTH,
};

use super::*;
use crate::util::connect_backend_client;

#[tokio::test]
async fn export_tree_recursive_rejects_cyclic_trees_and_allows_diamonds() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    let tree_a = vec![0xaa; COMMIT_ID_LENGTH];
    let tree_b = vec![0xbb; COMMIT_ID_LENGTH];
    let tree_self = vec![0xcc; COMMIT_ID_LENGTH];

    // Also build a valid diamond DAG (`root -> {left, right} -> shared`) with real Git SHA-1s.
    let blob_bytes = b"shared leaf\n".to_vec();
    let blob_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &blob_bytes).unwrap();
    let shared_gix = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "leaf.txt".into(),
            oid: blob_oid,
        }],
    };
    let mut shared_buf = Vec::new();
    shared_gix.write_to(&mut shared_buf).unwrap();
    let shared_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &shared_buf).unwrap();
    let root_gix = gix::objs::Tree {
        entries: vec![
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Tree.into(),
                filename: "left".into(),
                oid: shared_oid,
            },
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Tree.into(),
                filename: "right".into(),
                oid: shared_oid,
            },
        ],
    };
    let mut root_buf = Vec::new();
    root_gix.write_to(&mut root_buf).unwrap();
    let root_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &root_buf).unwrap();

    let tree_entry = |name: &str, id: &[u8]| TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::TreeId(id.to_vec())),
        }),
    };

    let mut trees = HashMap::new();
    // Self-cycle: tree_self -> tree_self.
    trees.insert(tree_self.clone(), vec![tree_entry("loop", &tree_self)]);
    // 2-cycle: tree_a -> tree_b -> tree_a.
    trees.insert(tree_a.clone(), vec![tree_entry("b", &tree_b)]);
    trees.insert(tree_b.clone(), vec![tree_entry("a", &tree_a)]);
    // Valid diamond DAG.
    trees.insert(
        shared_oid.as_bytes().to_vec(),
        vec![TreeEntry {
            name: "leaf.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_oid.as_bytes().to_vec(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
        }],
    );
    trees.insert(
        root_oid.as_bytes().to_vec(),
        vec![
            tree_entry("left", shared_oid.as_bytes()),
            tree_entry("right", shared_oid.as_bytes()),
        ],
    );

    let backend = MockBackendService {
        commits: HashMap::new(),
        trees,
        files: HashMap::from([(blob_oid.as_bytes().to_vec(), blob_bytes)]),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let ts_repo = repo.into_sync();
    let mut backend_client = connect_backend_client(url).await.unwrap();
    let mut tree_state = ExportTreeState::default();

    // Self-cycle `A -> A` must return an explicit cycle error.
    let self_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &tree_self,
        &mut tree_state,
    )
    .await
    .expect_err("self-cyclic tree must fail with cycle error");
    assert!(
        self_err.to_string().contains("Cycle detected"),
        "unexpected error: {self_err}"
    );
    assert!(tree_state.in_progress.is_empty());

    // Two-node cycle `A -> B -> A` must return an explicit cycle error.
    let two_cycle_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &tree_a,
        &mut tree_state,
    )
    .await
    .expect_err("A -> B -> A tree cycle must fail with cycle error");
    assert!(
        two_cycle_err.to_string().contains("Cycle detected"),
        "unexpected error: {two_cycle_err}"
    );
    assert!(tree_state.in_progress.is_empty());

    // Valid diamond DAG must still succeed.
    export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        root_oid.as_bytes(),
        &mut tree_state,
    )
    .await
    .expect("diamond tree DAG must export without false cycle errors");
    assert!(tree_state.written_trees.contains(root_oid.as_bytes()));
    assert!(tree_state.written_trees.contains(shared_oid.as_bytes()));
    assert!(tree_state.in_progress.is_empty());
}

#[tokio::test]
async fn export_tree_recursive_validates_pagination_and_entries_before_fetching_children() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    let blob_bytes = b"valid blob\n".to_vec();
    let blob_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &blob_bytes).unwrap();
    let file_entry = |name: &str| TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: blob_oid.as_bytes().to_vec(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    };

    let tid_mismatch = vec![0x01; TREE_ID_LENGTH];
    let tid_empty_page = vec![0x02; TREE_ID_LENGTH];
    let tid_oversized = vec![0x03; TREE_ID_LENGTH];
    let tid_missing_val = vec![0x04; TREE_ID_LENGTH];
    let tid_missing_inner = vec![0x05; TREE_ID_LENGTH];
    let tid_dup_same = vec![0x06; TREE_ID_LENGTH];
    let tid_dup_paged = vec![0x07; TREE_ID_LENGTH];
    let tid_bad_oid_len = vec![0x08; TREE_ID_LENGTH];
    let tid_non_empty_copy_id = vec![0x09; TREE_ID_LENGTH];

    let mut trees = HashMap::new();
    trees.insert(
        tid_mismatch.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: vec![0xff; TREE_ID_LENGTH],
            entries: vec![file_entry("ok.txt")],
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        tid_empty_page.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_empty_page.clone(),
            entries: Vec::new(),
            next_page_token: "0001".to_string(),
        }]),
    );
    // 11 pages x 50,000 entries = 550,000 > MAX_TREE_ENTRIES (500,000).
    trees.insert(
        tid_oversized.clone(),
        MockTreeBehavior::Oversized {
            page_entries: 50_000,
            total_pages: 11,
        },
    );
    trees.insert(
        tid_missing_val.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_missing_val.clone(),
            entries: vec![
                file_entry("valid_first.txt"),
                TreeEntry {
                    name: "no_val.txt".to_string(),
                    value: None,
                },
            ],
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        tid_missing_inner.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_missing_inner.clone(),
            entries: vec![
                file_entry("valid_first.txt"),
                TreeEntry {
                    name: "empty_val.txt".to_string(),
                    value: Some(TreeValue { value: None }),
                },
            ],
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        tid_dup_same.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_dup_same.clone(),
            entries: vec![file_entry("dup.txt"), file_entry("dup.txt")],
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        tid_dup_paged.clone(),
        MockTreeBehavior::Pages(vec![
            jj_server_common::backend::ReadTreeResponse {
                tree_id: tid_dup_paged.clone(),
                entries: vec![file_entry("a.txt"), file_entry("dup.txt")],
                next_page_token: "0001".to_string(),
            },
            jj_server_common::backend::ReadTreeResponse {
                tree_id: tid_dup_paged.clone(),
                entries: vec![file_entry("dup.txt")],
                next_page_token: String::new(),
            },
        ]),
    );
    trees.insert(
        tid_bad_oid_len.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_bad_oid_len.clone(),
            entries: vec![
                file_entry("valid_first.txt"),
                TreeEntry {
                    name: "short_id.txt".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: vec![0x11; 4],
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                },
            ],
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        tid_non_empty_copy_id.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_non_empty_copy_id.clone(),
            entries: vec![
                file_entry("valid_first.txt"),
                TreeEntry {
                    name: "copied.txt".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: blob_oid.as_bytes().to_vec(),
                            executable: false,
                            copy_id: vec![0x42; 16],
                            size_bytes: None,
                        })),
                    }),
                },
            ],
            next_page_token: String::new(),
        }]),
    );

    let invalid_names = [
        "",
        ".",
        "..",
        ".git",
        ".GIT",
        "git~1",
        ".git.",
        ".g\u{200c}it",
        "nested/file",
        "nul\0byte",
    ];
    let child_subtree_id = vec![0x99; TREE_ID_LENGTH];
    let mut invalid_name_cases = Vec::new();
    for (i, bad_name) in invalid_names.iter().enumerate() {
        let tid = vec![0x20 + i as u8; TREE_ID_LENGTH];
        trees.insert(
            tid.clone(),
            MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                tree_id: tid.clone(),
                entries: vec![
                    // Put valid file and subtree entries first to verify validation runs BEFORE child fetches.
                    file_entry("valid_sibling.txt"),
                    TreeEntry {
                        name: "valid_subdir".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::TreeId(child_subtree_id.clone())),
                        }),
                    },
                    file_entry(bad_name),
                ],
                next_page_token: String::new(),
            }]),
        );
        invalid_name_cases.push((*bad_name, tid));
    }

    // Symlink whose target contains a NUL byte must be rejected even if its SHA-1 matches.
    let nul_symlink_target = "bad\0target".to_string();
    let nul_symlink_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        nul_symlink_target.as_bytes(),
    )
    .unwrap();
    let tid_nul_symlink = vec![0x40; TREE_ID_LENGTH];
    trees.insert(
        tid_nul_symlink.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_nul_symlink.clone(),
            entries: vec![TreeEntry {
                name: "bad.link".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(
                        nul_symlink_oid.as_bytes().to_vec(),
                    )),
                }),
            }],
            next_page_token: String::new(),
        }]),
    );

    // Valid multi-page tree to confirm pagination still succeeds when valid.
    let valid_gix_tree = gix::objs::Tree {
        entries: vec![
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: "a.txt".into(),
                oid: blob_oid,
            },
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: "b.txt".into(),
                oid: blob_oid,
            },
        ],
    };
    let mut valid_tree_buf = Vec::new();
    valid_gix_tree.write_to(&mut valid_tree_buf).unwrap();
    let valid_tree_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Tree,
        &valid_tree_buf,
    )
    .unwrap();
    let valid_tid = valid_tree_oid.as_bytes().to_vec();
    trees.insert(
        valid_tid.clone(),
        MockTreeBehavior::Pages(vec![
            jj_server_common::backend::ReadTreeResponse {
                tree_id: valid_tid.clone(),
                entries: vec![file_entry("a.txt")],
                next_page_token: "0001".to_string(),
            },
            jj_server_common::backend::ReadTreeResponse {
                tree_id: valid_tid.clone(),
                entries: vec![file_entry("b.txt")],
                next_page_token: String::new(),
            },
        ]),
    );

    let read_tree_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let read_file_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let backend = ValidationMockBackendService {
        commits: HashMap::new(),
        trees,
        files: HashMap::from([(blob_oid.as_bytes().to_vec(), blob_bytes)]),
        chunked_files: HashMap::new(),
        symlinks: HashMap::from([(nul_symlink_oid.as_bytes().to_vec(), nul_symlink_target)]),
        read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
        read_tree_calls: Arc::clone(&read_tree_calls),
        read_file_calls: Arc::clone(&read_file_calls),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let ts_repo = repo.into_sync();
    let mut backend_client = connect_backend_client(url).await.unwrap();
    let mut tree_state = ExportTreeState::default();

    for (label, tid, expected_substr) in [
        ("mismatched tree_id", &tid_mismatch, "did not match"),
        (
            "empty page with continuation token",
            &tid_empty_page,
            "empty page",
        ),
        (
            "exceeds MAX_TREE_ENTRIES",
            &tid_oversized,
            "exceeded maximum",
        ),
        ("missing TreeValue", &tid_missing_val, "missing TreeValue"),
        (
            "missing inner TreeValue::value",
            &tid_missing_inner,
            "missing TreeValue",
        ),
        (
            "duplicate name in single page",
            &tid_dup_same,
            "duplicate tree entry name",
        ),
        (
            "duplicate name across pages",
            &tid_dup_paged,
            "duplicate tree entry name",
        ),
        (
            "invalid file OID length",
            &tid_bad_oid_len,
            "must have 20-byte",
        ),
        ("non-empty file copy_id", &tid_non_empty_copy_id, "copy_id"),
    ] {
        let err = match export_tree_recursive(
            &ts_repo,
            &mut backend_client,
            "proj",
            tid,
            &mut tree_state,
        )
        .await
        {
            Ok(()) => panic!("{label} should have failed"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains(expected_substr),
            "{label}: expected {expected_substr:?} in error, got: {err}"
        );
        assert_eq!(
            read_file_calls.load(Ordering::SeqCst),
            0,
            "{label}: must not fetch child blobs before tree validation succeeds"
        );
        assert!(tree_state.in_progress.is_empty());
    }

    for (bad_name, tid) in invalid_name_cases {
        let tree_calls_before = read_tree_calls.load(Ordering::SeqCst);
        let err =
            export_tree_recursive(&ts_repo, &mut backend_client, "proj", &tid, &mut tree_state)
                .await
                .expect_err("invalid tree entry name must fail");
        assert!(
            err.to_string().contains("invalid tree entry name"),
            "bad name {bad_name:?}: unexpected error: {err}"
        );
        assert_eq!(
            read_file_calls.load(Ordering::SeqCst),
            0,
            "bad name {bad_name:?}: must not fetch sibling blobs before name validation"
        );
        assert_eq!(
            read_tree_calls.load(Ordering::SeqCst),
            tree_calls_before + 1,
            "bad name {bad_name:?}: must not fetch sibling subtrees before name validation"
        );
    }

    // Symlink target with NUL byte must be rejected without writing to `.git/objects/`.
    let nul_sym_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &tid_nul_symlink,
        &mut tree_state,
    )
    .await
    .expect_err("ReadSymlink target with NUL byte must fail");
    assert!(
        nul_sym_err.to_string().contains("NUL byte"),
        "unexpected error for NUL symlink: {nul_sym_err}"
    );
    assert!(
        ts_repo
            .to_thread_local()
            .try_find_object(nul_symlink_oid)
            .unwrap()
            .is_none(),
        "rejected NUL symlink must not be written into target ODB"
    );

    // Valid multi-page tree exports and fetches the shared blob once.
    export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &valid_tid,
        &mut tree_state,
    )
    .await
    .expect("valid paginated tree must succeed");
    assert!(tree_state.written_trees.contains(&valid_tid));
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn export_fails_closed_on_corrupt_or_mismatched_raw_git_commit() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    let parent_a = vec![0x11; COMMIT_ID_LENGTH];
    let parent_b = vec![0x22; COMMIT_ID_LENGTH];
    let fake_raw_tree = vec![0xde; TREE_ID_LENGTH];

    let base_commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x33; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "structured commit\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let canonical_bytes = serialize_proto_commit_to_git(&base_commit, true).unwrap();
    let canonical_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &canonical_bytes,
    )
    .unwrap();

    // Non-empty `raw_git_commit` whose SHA-1 does NOT match `expected_id` must fail closed
    // even though structured fields serialize to `canonical_oid`.
    let mut bad_sha_commit = base_commit.clone();
    bad_sha_commit.commit_id = canonical_oid.as_bytes().to_vec();
    bad_sha_commit.raw_git_commit = format!(
        "tree {}\nauthor Test <test@example.com> 1730000000 +0000\ncommitter Test <test@example.com> 1730000000 +0000\n\ntampered\n",
        hex::encode(&fake_raw_tree)
    )
    .into_bytes();

    let ts_repo = repo.into_sync();
    let err = export_single_commit(&ts_repo, canonical_oid.as_bytes(), &bad_sha_commit)
        .expect_err("SHA-1 mismatch in raw_git_commit must fail closed");
    assert!(
        err.to_string().contains("raw_git_commit SHA-1 mismatch"),
        "unexpected error: {err}"
    );

    // Non-empty `raw_git_commit` whose SHA-1 matches `expected_id` but whose `parent`
    // headers disagree with `commit.parent_commit_ids` must also fail closed.
    let raw_with_parent_a = format!(
        "tree {}\nparent {}\nauthor Test <test@example.com> 1730000000 +0000\ncommitter Test <test@example.com> 1730000000 +0000\n\nwith parent a\n",
        hex::encode(EMPTY_TREE_ID_BYTES),
        hex::encode(&parent_a)
    )
    .into_bytes();
    let raw_parent_a_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &raw_with_parent_a,
    )
    .unwrap();
    let mismatched_parents_commit = Commit {
        commit_id: raw_parent_a_oid.as_bytes().to_vec(),
        change_id: vec![0x44; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![parent_b.clone()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "with parent a\n".to_string(),
        raw_git_commit: raw_with_parent_a,
        ..Default::default()
    };
    let err = export_single_commit(
        &ts_repo,
        raw_parent_a_oid.as_bytes(),
        &mismatched_parents_commit,
    )
    .expect_err("parent mismatch in raw_git_commit must fail closed");
    assert!(
        err.to_string()
            .contains("raw_git_commit parents do not match"),
        "unexpected error: {err}"
    );

    // Non-conflicted `raw_git_commit` whose `tree` header disagrees with `root_tree_id`.
    let raw_mismatched_tree = format!(
        "tree {}\nauthor Test <test@example.com> 1730000000 +0000\ncommitter Test <test@example.com> 1730000000 +0000\n\nmismatched tree\n",
        hex::encode(&fake_raw_tree)
    )
    .into_bytes();
    let raw_mismatched_tree_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &raw_mismatched_tree,
    )
    .unwrap();
    let mismatched_tree_commit = Commit {
        commit_id: raw_mismatched_tree_oid.as_bytes().to_vec(),
        change_id: vec![0x45; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "mismatched tree\n".to_string(),
        raw_git_commit: raw_mismatched_tree,
        ..Default::default()
    };
    let err = export_single_commit(
        &ts_repo,
        raw_mismatched_tree_oid.as_bytes(),
        &mismatched_tree_commit,
    )
    .expect_err("tree mismatch in raw_git_commit must fail closed");
    assert!(
        err.to_string()
            .contains("raw_git_commit tree header does not match"),
        "unexpected error: {err}"
    );

    // `raw_git_commit` carrying `jj:trees` that disagrees with `commit.root_tree_id`.
    let t1 = vec![0xa1; TREE_ID_LENGTH];
    let t2 = vec![0xa2; TREE_ID_LENGTH];
    let t3 = vec![0xa3; TREE_ID_LENGTH];
    let raw_mismatched_jj_trees = format!(
        "tree {}\nauthor Test <test@example.com> 1730000000 +0000\ncommitter Test <test@example.com> 1730000000 +0000\njj:trees {} {} {}\n\nmismatched jj trees\n",
        hex::encode(&fake_raw_tree),
        hex::encode(&t1),
        hex::encode(&t2),
        hex::encode(&t3),
    )
    .into_bytes();
    let raw_mismatched_jj_trees_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &raw_mismatched_jj_trees,
    )
    .unwrap();
    let mismatched_jj_trees_commit = Commit {
        commit_id: raw_mismatched_jj_trees_oid.as_bytes().to_vec(),
        change_id: vec![0x46; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "mismatched jj trees\n".to_string(),
        raw_git_commit: raw_mismatched_jj_trees,
        ..Default::default()
    };
    let err = export_single_commit(
        &ts_repo,
        raw_mismatched_jj_trees_oid.as_bytes(),
        &mismatched_jj_trees_commit,
    )
    .expect_err("jj:trees mismatch in raw_git_commit must fail closed");
    assert!(
        err.to_string()
            .contains("raw_git_commit jj:trees does not match"),
        "unexpected error: {err}"
    );

    // `raw_git_commit` carrying a malformed (even-length) `jj:trees` header.
    let raw_malformed_jj_trees = format!(
        "tree {}\nauthor Test <test@example.com> 1730000000 +0000\ncommitter Test <test@example.com> 1730000000 +0000\njj:trees {} {}\n\nmalformed jj trees\n",
        hex::encode(EMPTY_TREE_ID_BYTES),
        hex::encode(&t1),
        hex::encode(&t2),
    )
    .into_bytes();
    let raw_malformed_jj_trees_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &raw_malformed_jj_trees,
    )
    .unwrap();
    let malformed_jj_trees_commit = Commit {
        commit_id: raw_malformed_jj_trees_oid.as_bytes().to_vec(),
        change_id: vec![0x47; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "malformed jj trees\n".to_string(),
        raw_git_commit: raw_malformed_jj_trees,
        ..Default::default()
    };
    let err = export_single_commit(
        &ts_repo,
        raw_malformed_jj_trees_oid.as_bytes(),
        &malformed_jj_trees_commit,
    )
    .expect_err("malformed jj:trees in raw_git_commit must fail closed");
    assert!(
        err.to_string().contains("jj:trees"),
        "unexpected error: {err}"
    );

    // Conflicted `commit.root_tree_id` (3 trees) when `raw_git_commit` has no `jj:trees`.
    let raw_plain_tree = format!(
        "tree {}\nauthor Test <test@example.com> 1730000000 +0000\ncommitter Test <test@example.com> 1730000000 +0000\n\nplain tree\n",
        hex::encode(&t1),
    )
    .into_bytes();
    let raw_plain_tree_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &raw_plain_tree,
    )
    .unwrap();
    let missing_jj_trees_commit = Commit {
        commit_id: raw_plain_tree_oid.as_bytes().to_vec(),
        change_id: vec![0x48; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![t1.clone(), t2.clone(), t3.clone()],
        description: "plain tree\n".to_string(),
        raw_git_commit: raw_plain_tree,
        ..Default::default()
    };
    let err = export_single_commit(
        &ts_repo,
        raw_plain_tree_oid.as_bytes(),
        &missing_jj_trees_commit,
    )
    .expect_err("3-tree root_tree_id without jj:trees in raw_git_commit must fail closed");
    assert!(
        err.to_string()
            .contains("raw_git_commit tree header does not match"),
        "unexpected error: {err}"
    );

    // End-to-end `GitExporter::run` must fail closed BEFORE issuing any `ReadTree` RPC
    // for `fake_raw_tree`.
    for (label, commit_id, bad_commit, expected_msg) in [
        (
            "bad raw_git_commit SHA-1",
            canonical_oid.as_bytes().to_vec(),
            bad_sha_commit,
            "raw_git_commit SHA-1 mismatch",
        ),
        (
            "mismatched raw_git_commit parents",
            raw_parent_a_oid.as_bytes().to_vec(),
            mismatched_parents_commit,
            "raw_git_commit parents do not match",
        ),
        (
            "mismatched raw_git_commit tree",
            raw_mismatched_tree_oid.as_bytes().to_vec(),
            mismatched_tree_commit,
            "raw_git_commit tree header does not match",
        ),
        (
            "mismatched raw_git_commit jj:trees",
            raw_mismatched_jj_trees_oid.as_bytes().to_vec(),
            mismatched_jj_trees_commit,
            "raw_git_commit jj:trees does not match",
        ),
        (
            "malformed raw_git_commit jj:trees",
            raw_malformed_jj_trees_oid.as_bytes().to_vec(),
            malformed_jj_trees_commit,
            "jj:trees",
        ),
        (
            "missing raw_git_commit jj:trees",
            raw_plain_tree_oid.as_bytes().to_vec(),
            missing_jj_trees_commit,
            "raw_git_commit tree header does not match",
        ),
    ] {
        let mut commits = HashMap::from([(commit_id.clone(), bad_commit)]);
        // Also include parent_b so the commit graph walk reaches `bad_commit`.
        commits.insert(
            parent_b.clone(),
            Commit {
                commit_id: parent_b.clone(),
                change_id: vec![0x55; CHANGE_ID_LENGTH],
                parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
                root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
                description: "parent b\n".to_string(),
                ..Default::default()
            },
        );
        // Make parent_b's real commit SHA-1 not fail before child if parent_b is exported first:
        // use a single-commit graph with `parent_commit_ids = [ROOT_COMMIT_ID_BYTES]` for the
        // parent mismatch case (raw has parent_a, proto has ROOT).
        let (test_cid, test_commits) = if label.contains("parents") {
            let mut c = commits.remove(&commit_id).unwrap();
            c.parent_commit_ids = vec![ROOT_COMMIT_ID_BYTES.to_vec()];
            (commit_id, HashMap::from([(c.commit_id.clone(), c)]))
        } else {
            (commit_id, commits)
        };

        let read_tree_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let backend = ValidationMockBackendService {
            commits: test_commits,
            trees: HashMap::new(),
            files: HashMap::new(),
            chunked_files: HashMap::new(),
            symlinks: HashMap::new(),
            read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
            read_tree_calls: Arc::clone(&read_tree_calls),
            read_file_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let op_store = MockOpStoreService {
            initial_view: jj_server_common::op_store::View {
                head_ids: vec![test_cid.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::from([(
                    "main".to_string(),
                    RefTarget {
                        removes: Vec::new(),
                        adds: vec![RefTargetTerm {
                            commit_id: test_cid,
                        }],
                    },
                )]),
                remote_bookmarks: HashMap::new(),
            },
            published_view: Arc::new(std::sync::Mutex::new(None)),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(op_store))
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let dst = dir.path().join(format!(
            "fail_closed_{}.git",
            label.replace(|c: char| !c.is_ascii_alphanumeric(), "_")
        ));
        let err = match GitExporter::new(GitExportOptions {
            git_dir: dst.clone(),
            server_url: url,
            repo_id: "repo".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        {
            Ok(_) => panic!("{label} must fail export"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains(expected_msg),
            "{label}: unexpected error: {err}"
        );
        assert_eq!(
            read_tree_calls.load(Ordering::SeqCst),
            0,
            "{label}: must fail closed before fetching raw_tree_id"
        );
        assert!(!dst.exists(), "{label}: failed export must roll back dst");
    }
}

#[tokio::test]
async fn export_git_reports_root_commit_bookmarks_in_skipped_bookmarks() {
    let dir = tempfile::tempdir().unwrap();

    let good_commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x77; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "good commit\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let raw_good = serialize_proto_commit_to_git(&good_commit, true).unwrap();
    let good_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw_good).unwrap();
    let good_cid = good_oid.as_bytes().to_vec();
    let mut stored_good = good_commit;
    stored_good.commit_id = good_cid.clone();

    let initial_view = jj_server_common::op_store::View {
        head_ids: vec![good_cid.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::from([
            (
                "good".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: good_cid.clone(),
                    }],
                },
            ),
            (
                "at-root".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: ROOT_COMMIT_ID_BYTES.to_vec(),
                    }],
                },
            ),
        ]),
        remote_bookmarks: HashMap::new(),
    };

    let op_store = MockOpStoreService {
        initial_view,
        published_view: Arc::new(std::sync::Mutex::new(None)),
    };
    let backend = MockBackendService {
        commits: HashMap::from([(good_cid.clone(), stored_good)]),
        trees: HashMap::new(),
        files: HashMap::new(),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let dst = dir.path().join("root_bm_export.git");
    let report = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("export with root-targeting bookmark must succeed");
    assert_eq!(report.bookmarks_exported, 1);
    assert_eq!(report.skipped_bookmarks, vec!["at-root".to_string()]);
    assert!(report.skipped_conflicted_bookmarks.is_empty());

    let exported_repo = gix::open_opts(&dst, gix::open::Options::isolated()).unwrap();
    assert!(
        exported_repo
            .try_find_reference("refs/heads/good")
            .unwrap()
            .is_some()
    );
    assert!(
        exported_repo
            .try_find_reference("refs/heads/at-root")
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn export_tree_recursive_rejects_oversized_read_file_stream() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    let ok_bytes = b"0123456789abcdef".to_vec(); // 16 bytes (exact limit)
    let ok_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &ok_bytes).unwrap();
    let multi_chunk_bytes = b"0123456789abcdefX".to_vec(); // 17 bytes (> 16 across 3 chunks)
    let multi_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        &multi_chunk_bytes,
    )
    .unwrap();
    let single_big_bytes = b"0123456789abcdef0123456789".to_vec(); // 26 bytes in 1 chunk
    let single_big_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        &single_big_bytes,
    )
    .unwrap();

    let make_tree = |name: &str, oid: gix::hash::ObjectId| {
        let gix_tree = gix::objs::Tree {
            entries: vec![gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: name.into(),
                oid,
            }],
        };
        let mut buf = Vec::new();
        gix_tree.write_to(&mut buf).unwrap();
        let tid = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &buf)
            .unwrap()
            .as_bytes()
            .to_vec();
        let resp = jj_server_common::backend::ReadTreeResponse {
            tree_id: tid.clone(),
            entries: vec![TreeEntry {
                name: name.to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: oid.as_bytes().to_vec(),
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
            }],
            next_page_token: String::new(),
        };
        (tid, MockTreeBehavior::Pages(vec![resp]))
    };

    let (ok_tid, ok_tree) = make_tree("ok.bin", ok_oid);
    let (multi_tid, multi_tree) = make_tree("multi.bin", multi_oid);
    let (single_tid, single_tree) = make_tree("single.bin", single_big_oid);

    let backend = ValidationMockBackendService {
        commits: HashMap::new(),
        trees: HashMap::from([
            (ok_tid.clone(), ok_tree),
            (multi_tid.clone(), multi_tree),
            (single_tid.clone(), single_tree),
        ]),
        files: HashMap::from([(single_big_oid.as_bytes().to_vec(), single_big_bytes)]),
        chunked_files: HashMap::from([
            (
                ok_oid.as_bytes().to_vec(),
                vec![b"01234567".to_vec(), b"89abcdef".to_vec()],
            ),
            (
                multi_oid.as_bytes().to_vec(),
                vec![b"01234567".to_vec(), b"89abcdef".to_vec(), b"X".to_vec()],
            ),
        ]),
        symlinks: HashMap::new(),
        read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
        read_tree_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        read_file_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let ts_repo = repo.into_sync();
    let mut backend_client = connect_backend_client(url).await.unwrap();
    let mut tree_state = ExportTreeState::default();

    // Exact limit (16 bytes across 2 chunks) succeeds.
    export_tree_recursive_with_max_file_bytes(
        &ts_repo,
        &mut backend_client,
        "proj",
        &ok_tid,
        &mut tree_state,
        16,
    )
    .await
    .expect("file matching exact byte cap must succeed");

    // Multi-chunk overflow (17 > 16 bytes) and single-chunk overflow (26 > 16 bytes) fail
    // without writing blobs into `.git/objects/`.
    for (label, tid, oid) in [
        ("multi-chunk overflow", &multi_tid, multi_oid),
        ("single-chunk overflow", &single_tid, single_big_oid),
    ] {
        let err = export_tree_recursive_with_max_file_bytes(
            &ts_repo,
            &mut backend_client,
            "proj",
            tid,
            &mut tree_state,
            16,
        )
        .await
        .expect_err("oversized ReadFile stream must fail");
        assert!(
            err.to_string().contains("exceeded maximum allowed size"),
            "{label}: unexpected error: {err}"
        );
        assert!(
            ts_repo
                .to_thread_local()
                .try_find_object(oid)
                .unwrap()
                .is_none(),
            "{label}: oversized blob must not be written to target ODB"
        );
        assert!(tree_state.in_progress.is_empty());
    }
}

#[tokio::test]
async fn export_rejects_malformed_commit_structure_without_silent_fallbacks() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    let valid_commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x61; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "empty tree commit\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let valid_raw = serialize_proto_commit_to_git(&valid_commit, true).unwrap();
    let valid_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &valid_raw)
            .unwrap();

    // Empty `root_tree_id`: must NOT fall back to `empty_tree` (which would match
    // `valid_oid` and write a commit object referencing an unwritten empty tree).
    let mut empty_trees = valid_commit.clone();
    empty_trees.commit_id = valid_oid.as_bytes().to_vec();
    empty_trees.root_tree_id = Vec::new();

    // Even-length `root_tree_id`.
    let mut even_trees = valid_commit.clone();
    even_trees.commit_id = valid_oid.as_bytes().to_vec();
    even_trees.root_tree_id = vec![EMPTY_TREE_ID_BYTES.to_vec(), vec![0x11; TREE_ID_LENGTH]];

    // Invalid-length `root_tree_id` entry.
    let mut short_tree = valid_commit.clone();
    short_tree.commit_id = valid_oid.as_bytes().to_vec();
    short_tree.root_tree_id = vec![vec![0x11; 4]];

    // Invalid-length `parent_commit_ids` entry (must NOT be silently dropped).
    let mut short_parent = valid_commit.clone();
    short_parent.commit_id = valid_oid.as_bytes().to_vec();
    short_parent.parent_commit_ids = vec![vec![0x22; 4]];

    // Empty `parent_commit_ids`.
    let mut empty_parents = valid_commit.clone();
    empty_parents.commit_id = valid_oid.as_bytes().to_vec();
    empty_parents.parent_commit_ids = Vec::new();

    // `ROOT_COMMIT_ID_BYTES` mixed with another parent.
    let mut root_merge = valid_commit.clone();
    root_merge.commit_id = valid_oid.as_bytes().to_vec();
    root_merge.parent_commit_ids =
        vec![ROOT_COMMIT_ID_BYTES.to_vec(), vec![0x33; COMMIT_ID_LENGTH]];

    // Empty and wrong-length `change_id`.
    let mut empty_change_id = valid_commit.clone();
    empty_change_id.commit_id = valid_oid.as_bytes().to_vec();
    empty_change_id.change_id = Vec::new();

    let mut short_change_id = valid_commit.clone();
    short_change_id.commit_id = valid_oid.as_bytes().to_vec();
    short_change_id.change_id = vec![0x61; 4];

    let ts_repo = repo.into_sync();
    for (label, bad_commit) in [
        ("empty root_tree_id", empty_trees.clone()),
        ("even root_tree_id", even_trees),
        ("short root_tree_id", short_tree),
        ("short parent_commit_id", short_parent),
        ("empty parent_commit_ids", empty_parents),
        ("root mixed with parent", root_merge),
        ("empty change_id", empty_change_id),
        ("short change_id", short_change_id),
    ] {
        assert!(
            serialize_proto_commit_to_git(&bad_commit, true).is_err(),
            "{label}: serialize_proto_commit_to_git(true) must error"
        );
        assert!(
            serialize_proto_commit_to_git(&bad_commit, false).is_err(),
            "{label}: serialize_proto_commit_to_git(false) must error"
        );
        assert!(
            export_single_commit(&ts_repo, valid_oid.as_bytes(), &bad_commit).is_err(),
            "{label}: export_single_commit must error"
        );
    }

    // End-to-end `GitExporter::run` with `empty_trees` must fail before creating dst.
    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View {
            head_ids: vec![valid_oid.as_bytes().to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::from([(
                "main".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: valid_oid.as_bytes().to_vec(),
                    }],
                },
            )]),
            remote_bookmarks: HashMap::new(),
        },
        published_view: Arc::new(std::sync::Mutex::new(None)),
    };
    let backend = MockBackendService {
        commits: HashMap::from([(valid_oid.as_bytes().to_vec(), empty_trees)]),
        trees: HashMap::new(),
        files: HashMap::new(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );
    let dst = dir.path().join("empty_trees_export.git");
    let err = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect_err("empty root_tree_id must fail GitExporter::run");
    assert!(
        err.to_string().contains("root_tree_id"),
        "unexpected error: {err}"
    );
    assert!(!dst.exists());
}

#[tokio::test]
async fn export_rejects_existing_repo_df_ref_conflict_before_fetching_objects() {
    let dir = tempfile::tempdir().unwrap();

    let make_tree_commit = |tree_id: Vec<u8>| {
        let mut c = Commit {
            commit_id: Vec::new(),
            change_id: vec![0x81; CHANGE_ID_LENGTH],
            parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![tree_id],
            description: "df conflict test\n".to_string(),
            author: Some(Signature {
                name: "Test".to_string(),
                email: "test@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_730_000_000_000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "Test".to_string(),
                email: "test@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_730_000_000_000,
                    tz_offset: 0,
                }),
            }),
            ..Default::default()
        };
        let raw = serialize_proto_commit_to_git(&c, true).unwrap();
        c.commit_id = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw)
            .unwrap()
            .as_bytes()
            .to_vec();
        c
    };

    // Use a non-empty tree ID so any premature `ReadTree` RPC increments `read_tree_calls`.
    let fake_tree_id = vec![0xef; TREE_ID_LENGTH];
    let commit = make_tree_commit(fake_tree_id);

    for (label, bare, existing_ref, exported_bm) in [
        (
            "bare existing nested vs exported parent",
            true,
            "refs/heads/foo/bar",
            "foo",
        ),
        (
            "bare existing parent vs exported nested",
            true,
            "refs/heads/foo",
            "foo/bar",
        ),
        (
            "non-bare existing nested vs exported parent",
            false,
            "refs/heads/foo/bar",
            "foo",
        ),
    ] {
        let repo_dir = dir.path().join(label.replace(' ', "_"));
        let repo = if bare {
            gix::init_bare(&repo_dir).unwrap()
        } else {
            gix::init(&repo_dir).unwrap()
        };
        let empty_tree = repo.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
        let existing_c = gix::objs::Commit {
            tree: empty_tree,
            parents: Default::default(),
            author: gix::actor::Signature {
                name: "Test".into(),
                email: "test@example.com".into(),
                time: gix::date::Time::new(1_730_000_000, 0),
            },
            committer: gix::actor::Signature {
                name: "Test".into(),
                email: "test@example.com".into(),
                time: gix::date::Time::new(1_730_000_000, 0),
            },
            encoding: None,
            extra_headers: Vec::new(),
            message: "existing\n".into(),
        };
        let mut buf = Vec::new();
        existing_c.write_to(&mut buf).unwrap();
        let existing_oid = repo
            .objects
            .write_buf(gix::objs::Kind::Commit, &buf)
            .unwrap();
        write_test_git_refs(
            &repo,
            vec![
                (
                    existing_ref.try_into().unwrap(),
                    gix::refs::Target::Object(existing_oid),
                ),
                // Detach HEAD on non-bare repo so checked-out branch guard doesn't mask D/F check.
                (
                    "HEAD".try_into().unwrap(),
                    gix::refs::Target::Object(existing_oid),
                ),
            ],
        )
        .unwrap();

        let read_tree_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let read_file_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let backend = ValidationMockBackendService {
            commits: HashMap::from([(commit.commit_id.clone(), commit.clone())]),
            trees: HashMap::new(),
            files: HashMap::new(),
            chunked_files: HashMap::new(),
            symlinks: HashMap::new(),
            read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
            read_tree_calls: Arc::clone(&read_tree_calls),
            read_file_calls: Arc::clone(&read_file_calls),
        };
        let op_store = MockOpStoreService {
            initial_view: jj_server_common::op_store::View {
                head_ids: vec![commit.commit_id.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::from([(
                    exported_bm.to_string(),
                    RefTarget {
                        removes: Vec::new(),
                        adds: vec![RefTargetTerm {
                            commit_id: commit.commit_id.clone(),
                        }],
                    },
                )]),
                remote_bookmarks: HashMap::new(),
            },
            published_view: Arc::new(std::sync::Mutex::new(None)),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(op_store))
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let err = GitExporter::new(GitExportOptions {
            git_dir: repo_dir,
            server_url: url,
            repo_id: "repo".to_string(),
            project_id: None,
            bare,
            force: false,
        })
        .run()
        .await
        .expect_err("existing-repo D/F ref conflict must fail");
        assert!(
            err.to_string().contains("directory/file conflict"),
            "{label}: unexpected error: {err}"
        );
        assert_eq!(
            read_tree_calls.load(Ordering::SeqCst),
            0,
            "{label}: must fail before any ReadTree RPC"
        );
        assert_eq!(
            read_file_calls.load(Ordering::SeqCst),
            0,
            "{label}: must fail before any ReadFile RPC"
        );
    }
}

#[tokio::test]
async fn export_deduplicates_read_commit_for_working_copy_heads() {
    let dir = tempfile::tempdir().unwrap();

    let make_commit = |parents: Vec<Vec<u8>>, desc: &str| {
        let mut c = Commit {
            commit_id: Vec::new(),
            change_id: vec![0x91; CHANGE_ID_LENGTH],
            parent_commit_ids: parents,
            root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
            description: desc.to_string(),
            author: Some(Signature {
                name: "Test".to_string(),
                email: "test@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_730_000_000_000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "Test".to_string(),
                email: "test@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_730_000_000_000,
                    tz_offset: 0,
                }),
            }),
            ..Default::default()
        };
        let raw = serialize_proto_commit_to_git(&c, true).unwrap();
        c.commit_id = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw)
            .unwrap()
            .as_bytes()
            .to_vec();
        c
    };

    let base = make_commit(vec![ROOT_COMMIT_ID_BYTES.to_vec()], "base\n");
    let empty_wc = make_commit(vec![base.commit_id.clone()], "");
    let described_wc = make_commit(vec![base.commit_id.clone()], "wip description\n");

    let read_commit_calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
    let backend = ValidationMockBackendService {
        commits: HashMap::from([
            (base.commit_id.clone(), base.clone()),
            (empty_wc.commit_id.clone(), empty_wc.clone()),
            (described_wc.commit_id.clone(), described_wc.clone()),
        ]),
        trees: HashMap::new(),
        files: HashMap::new(),
        chunked_files: HashMap::new(),
        symlinks: HashMap::new(),
        read_commit_calls: Arc::clone(&read_commit_calls),
        read_tree_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        read_file_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View {
            head_ids: vec![empty_wc.commit_id.clone(), described_wc.commit_id.clone()],
            wc_commit_ids: HashMap::from([
                ("ws1".to_string(), empty_wc.commit_id.clone()),
                ("ws2".to_string(), described_wc.commit_id.clone()),
            ]),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        },
        published_view: Arc::new(std::sync::Mutex::new(None)),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let dst = dir.path().join("wc_dedup.git");
    let report = GitExporter::new(GitExportOptions {
        git_dir: dst,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("export must succeed");
    assert_eq!(report.commits_exported, 2);

    let calls = read_commit_calls.lock().unwrap();
    assert_eq!(calls.get(&base.commit_id), Some(&1));
    assert_eq!(calls.get(&empty_wc.commit_id), Some(&1));
    assert_eq!(calls.get(&described_wc.commit_id), Some(&1));
}

#[tokio::test]
async fn export_validates_symlink_even_when_regular_file_shares_sha1() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    // Regular binary file containing a NUL byte followed by a SymlinkId with the exact same
    // SHA-1 must NOT bypass ReadSymlink or NUL-byte validation via `written_blobs`.
    let nul_bytes = b"binary\0payload".to_vec();
    let nul_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &nul_bytes).unwrap();
    let nul_tree_gix = gix::objs::Tree {
        entries: vec![
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: "a_file.bin".into(),
                oid: nul_oid,
            },
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Link.into(),
                filename: "b_link".into(),
                oid: nul_oid,
            },
        ],
    };
    let mut nul_tree_buf = Vec::new();
    nul_tree_gix.write_to(&mut nul_tree_buf).unwrap();
    let nul_tree_id =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &nul_tree_buf)
            .unwrap()
            .as_bytes()
            .to_vec();

    // Regular file followed by a SymlinkId of the same SHA-1 when ReadSymlink returns NotFound
    // must also fail closed rather than reusing `written_blobs`.
    let missing_sym_bytes = b"no-symlink-record".to_vec();
    let missing_sym_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        &missing_sym_bytes,
    )
    .unwrap();
    let missing_sym_tree_id = vec![0x62; TREE_ID_LENGTH];

    // Regular file and valid symlink sharing the same SHA-1 both succeed and deduplicate
    // `written_blobs` count to 1.
    let shared_bytes = b"valid-target".to_vec();
    let shared_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &shared_bytes)
            .unwrap();
    let shared_tree_gix = gix::objs::Tree {
        entries: vec![
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: "a_file.txt".into(),
                oid: shared_oid,
            },
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Link.into(),
                filename: "b_link".into(),
                oid: shared_oid,
            },
        ],
    };
    let mut shared_tree_buf = Vec::new();
    shared_tree_gix.write_to(&mut shared_tree_buf).unwrap();
    let shared_tree_id = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Tree,
        &shared_tree_buf,
    )
    .unwrap()
    .as_bytes()
    .to_vec();

    let file_and_link_entries = |oid: gix::hash::ObjectId| {
        vec![
            TreeEntry {
                name: "a_file.bin".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: oid.as_bytes().to_vec(),
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
            },
            TreeEntry {
                name: "b_link".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(oid.as_bytes().to_vec())),
                }),
            },
        ]
    };

    let mut trees = HashMap::new();
    trees.insert(
        nul_tree_id.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: nul_tree_id.clone(),
            entries: file_and_link_entries(nul_oid),
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        missing_sym_tree_id.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: missing_sym_tree_id.clone(),
            entries: file_and_link_entries(missing_sym_oid),
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        shared_tree_id.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: shared_tree_id.clone(),
            entries: vec![
                TreeEntry {
                    name: "a_file.txt".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: shared_oid.as_bytes().to_vec(),
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                },
                TreeEntry {
                    name: "b_link".to_string(),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::SymlinkId(shared_oid.as_bytes().to_vec())),
                    }),
                },
            ],
            next_page_token: String::new(),
        }]),
    );

    let backend = ValidationMockBackendService {
        commits: HashMap::new(),
        trees,
        files: HashMap::from([
            (nul_oid.as_bytes().to_vec(), nul_bytes),
            (missing_sym_oid.as_bytes().to_vec(), missing_sym_bytes),
            (shared_oid.as_bytes().to_vec(), shared_bytes),
        ]),
        chunked_files: HashMap::new(),
        symlinks: HashMap::from([
            (nul_oid.as_bytes().to_vec(), "binary\0payload".to_string()),
            (shared_oid.as_bytes().to_vec(), "valid-target".to_string()),
        ]),
        read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
        read_tree_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        read_file_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let ts_repo = repo.into_sync();
    let mut backend_client = connect_backend_client(url).await.unwrap();

    let mut state1 = ExportTreeState::default();
    let err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &nul_tree_id,
        &mut state1,
    )
    .await
    .expect_err("SymlinkId sharing SHA-1 with NUL binary file must fail closed");
    assert!(
        err.to_string().contains("NUL byte"),
        "unexpected error: {err}"
    );

    let mut state2 = ExportTreeState::default();
    let err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &missing_sym_tree_id,
        &mut state2,
    )
    .await
    .expect_err("SymlinkId missing from ReadSymlink must fail even when file blob exists");
    assert!(
        err.to_string().contains("missing symlink"),
        "unexpected error: {err}"
    );

    let mut state3 = ExportTreeState::default();
    export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &shared_tree_id,
        &mut state3,
    )
    .await
    .expect("valid file and symlink sharing SHA-1 must succeed");
    assert_eq!(state3.written_blobs.len(), 1);
    assert_eq!(state3.validated_symlinks.len(), 1);
}

#[tokio::test]
async fn export_verifies_blob_symlink_and_tree_sha1_before_writing_odb() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    // Mismatched blob payload.
    let expected_blob_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        b"expected blob",
    )
    .unwrap();
    let tampered_blob = b"tampered blob".to_vec();
    let tampered_blob_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &tampered_blob)
            .unwrap();
    let tid_bad_blob = vec![0x71; TREE_ID_LENGTH];

    // Mismatched symlink payload.
    let expected_sym_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        b"expected-link",
    )
    .unwrap();
    let tampered_sym = "tampered-link".to_string();
    let tampered_sym_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        tampered_sym.as_bytes(),
    )
    .unwrap();
    let tid_bad_sym = vec![0x72; TREE_ID_LENGTH];

    // Mismatched tree payload (entry points to valid empty subtree, so only the tree hash mismatches).
    let expected_tree_oid =
        gix::hash::ObjectId::from_hex(b"7373737373737373737373737373737373737373").unwrap();
    let empty_tree_oid = gix::hash::ObjectId::try_from(EMPTY_TREE_ID_BYTES.as_slice()).unwrap();
    let actual_gix_tree = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Tree.into(),
            filename: "sub".into(),
            oid: empty_tree_oid,
        }],
    };
    let mut actual_tree_buf = Vec::new();
    actual_gix_tree.write_to(&mut actual_tree_buf).unwrap();
    let actual_tree_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Tree,
        &actual_tree_buf,
    )
    .unwrap();

    let mut trees = HashMap::new();
    trees.insert(
        tid_bad_blob.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_bad_blob.clone(),
            entries: vec![TreeEntry {
                name: "corrupt.bin".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: expected_blob_oid.as_bytes().to_vec(),
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
            }],
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        tid_bad_sym.clone(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tid_bad_sym.clone(),
            entries: vec![TreeEntry {
                name: "corrupt.link".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::SymlinkId(
                        expected_sym_oid.as_bytes().to_vec(),
                    )),
                }),
            }],
            next_page_token: String::new(),
        }]),
    );
    trees.insert(
        expected_tree_oid.as_bytes().to_vec(),
        MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: expected_tree_oid.as_bytes().to_vec(),
            entries: vec![TreeEntry {
                name: "sub".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::TreeId(EMPTY_TREE_ID_BYTES.to_vec())),
                }),
            }],
            next_page_token: String::new(),
        }]),
    );

    let backend = ValidationMockBackendService {
        commits: HashMap::new(),
        trees,
        files: HashMap::from([(expected_blob_oid.as_bytes().to_vec(), tampered_blob)]),
        chunked_files: HashMap::new(),
        symlinks: HashMap::from([(expected_sym_oid.as_bytes().to_vec(), tampered_sym)]),
        read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
        read_tree_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        read_file_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let ts_repo = repo.into_sync();
    let mut backend_client = connect_backend_client(url).await.unwrap();
    let mut state = ExportTreeState::default();

    let blob_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &tid_bad_blob,
        &mut state,
    )
    .await
    .expect_err("mismatched blob must fail");
    assert!(
        blob_err.to_string().contains("blob SHA-1 mismatch"),
        "unexpected error: {blob_err}"
    );
    {
        let r = ts_repo.to_thread_local();
        assert!(r.try_find_object(tampered_blob_oid).unwrap().is_none());
        assert!(r.try_find_object(expected_blob_oid).unwrap().is_none());
    }

    let sym_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &tid_bad_sym,
        &mut state,
    )
    .await
    .expect_err("mismatched symlink must fail");
    assert!(
        sym_err.to_string().contains("symlink SHA-1 mismatch"),
        "unexpected error: {sym_err}"
    );
    {
        let r = ts_repo.to_thread_local();
        assert!(r.try_find_object(tampered_sym_oid).unwrap().is_none());
        assert!(r.try_find_object(expected_sym_oid).unwrap().is_none());
    }

    let tree_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        expected_tree_oid.as_bytes(),
        &mut state,
    )
    .await
    .expect_err("mismatched tree must fail");
    assert!(
        tree_err.to_string().contains("tree SHA-1 mismatch"),
        "unexpected error: {tree_err}"
    );
    {
        let r = ts_repo.to_thread_local();
        assert!(r.try_find_object(actual_tree_oid).unwrap().is_none());
        assert!(r.try_find_object(expected_tree_oid).unwrap().is_none());
    }
}

#[test]
fn export_verifies_raw_git_commit_metadata_and_conflict_labels_parity() {
    let dir = tempfile::tempdir().unwrap();
    let ts_repo = gix::init_bare(dir.path()).unwrap().into_sync();

    let t1 = vec![0xb1; TREE_ID_LENGTH];
    let t2 = vec![0xb2; TREE_ID_LENGTH];
    let t3 = vec![0xb3; TREE_ID_LENGTH];
    let sig_bytes = b"-----BEGIN PGP SIGNATURE-----\nfake\n-----END PGP SIGNATURE-----\n".to_vec();

    let valid_conflicted = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x55; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![t1.clone(), t2.clone(), t3.clone()],
        description: "conflicted signed commit\n".to_string(),
        author: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 60,
            }),
        }),
        committer: Some(Signature {
            name: "Bob".to_string(),
            email: "bob@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_100_000,
                tz_offset: -120,
            }),
        }),
        conflict_labels: vec![
            "side a".to_string(),
            "base".to_string(),
            "side b".to_string(),
        ],
        secure_sig: Some(SecureSig {
            data: Vec::new(),
            sig: sig_bytes.clone(),
        }),
        ..Default::default()
    };
    let raw_bytes = serialize_proto_commit_to_git(&valid_conflicted, true).unwrap();
    let oid = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw_bytes)
        .unwrap();
    let mut valid_with_raw = valid_conflicted.clone();
    valid_with_raw.commit_id = oid.as_bytes().to_vec();
    valid_with_raw.raw_git_commit = raw_bytes;

    // Matching raw_git_commit with all metadata, conflict labels, change-id, and gpgsig passes.
    export_single_commit(&ts_repo, oid.as_bytes(), &valid_with_raw)
        .expect("matching raw_git_commit must succeed");

    // Tampering with description fails.
    let mut bad_desc = valid_with_raw.clone();
    bad_desc.description = "tampered\n".to_string();
    assert!(
        export_single_commit(&ts_repo, oid.as_bytes(), &bad_desc)
            .unwrap_err()
            .to_string()
            .contains("message does not match")
    );

    // Tampering with author timestamp fails.
    let mut bad_author_ts = valid_with_raw.clone();
    bad_author_ts
        .author
        .as_mut()
        .unwrap()
        .timestamp
        .as_mut()
        .unwrap()
        .millis_since_epoch += 1_000;
    assert!(
        export_single_commit(&ts_repo, oid.as_bytes(), &bad_author_ts)
            .unwrap_err()
            .to_string()
            .contains("author does not match")
    );

    // Tampering with committer tz_offset fails.
    let mut bad_committer_tz = valid_with_raw.clone();
    bad_committer_tz
        .committer
        .as_mut()
        .unwrap()
        .timestamp
        .as_mut()
        .unwrap()
        .tz_offset = 0;
    assert!(
        export_single_commit(&ts_repo, oid.as_bytes(), &bad_committer_tz)
            .unwrap_err()
            .to_string()
            .contains("committer does not match")
    );

    // Tampering with change_id fails.
    let mut bad_change_id = valid_with_raw.clone();
    bad_change_id.change_id = vec![0x99; CHANGE_ID_LENGTH];
    assert!(
        export_single_commit(&ts_repo, oid.as_bytes(), &bad_change_id)
            .unwrap_err()
            .to_string()
            .contains("change-id does not match")
    );

    // Tampering with conflict_labels fails.
    let mut bad_labels = valid_with_raw.clone();
    bad_labels.conflict_labels[0] = "other".to_string();
    assert!(
        export_single_commit(&ts_repo, oid.as_bytes(), &bad_labels)
            .unwrap_err()
            .to_string()
            .contains("jj:conflict-labels does not match")
    );

    // Dropping or tampering with secure_sig fails.
    let mut missing_sig = valid_with_raw.clone();
    missing_sig.secure_sig = None;
    assert!(
        export_single_commit(&ts_repo, oid.as_bytes(), &missing_sig)
            .unwrap_err()
            .to_string()
            .contains("gpgsig")
    );
    let mut wrong_sig = valid_with_raw.clone();
    wrong_sig.secure_sig = Some(SecureSig {
        data: Vec::new(),
        sig: b"different".to_vec(),
    });
    assert!(
        export_single_commit(&ts_repo, oid.as_bytes(), &wrong_sig)
            .unwrap_err()
            .to_string()
            .contains("gpgsig does not match")
    );

    // Invalid `conflict_labels` arity, single-tree labels, and newlines are rejected.
    let single_tree_commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x66; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "single tree\n".to_string(),
        ..Default::default()
    };
    let mut single_tree_with_labels = single_tree_commit.clone();
    single_tree_with_labels.conflict_labels = vec!["a".to_string(), "b".to_string()];
    assert!(serialize_proto_commit_to_git(&single_tree_with_labels, true).is_err());

    let mut single_tree_with_one_label = single_tree_commit.clone();
    single_tree_with_one_label.conflict_labels = vec!["only".to_string()];
    assert!(serialize_proto_commit_to_git(&single_tree_with_one_label, true).is_err());

    let mut newline_label = valid_conflicted.clone();
    newline_label.conflict_labels = vec!["a\nb".to_string(), "base".to_string(), "c".to_string()];
    assert!(
        serialize_proto_commit_to_git(&newline_label, true)
            .unwrap_err()
            .to_string()
            .contains("newlines")
    );

    let mut wrong_arity = valid_conflicted;
    wrong_arity.conflict_labels = vec!["a".to_string(), "b".to_string()];
    assert!(serialize_proto_commit_to_git(&wrong_arity, true).is_err());

    // Legacy single-empty-label `[""]` on a 1-tree commit succeeds without emitting `jj:conflict-labels`.
    let mut legacy_unlabeled = single_tree_commit;
    legacy_unlabeled.conflict_labels = vec![String::new()];
    let serialized = serialize_proto_commit_to_git(&legacy_unlabeled, true).unwrap();
    let parsed = gix::objs::CommitRef::from_bytes(&serialized, gix::hash::Kind::Sha1).unwrap();
    assert!(parsed.extra_headers().find("jj:conflict-labels").is_none());
}

#[tokio::test]
async fn export_preflights_non_raw_commits_before_init_and_tree_fetches() {
    let dir = tempfile::tempdir().unwrap();
    let fake_tree_id = vec![0xf1; TREE_ID_LENGTH];

    // Non-raw commit whose SHA-1 does not match `commit_id`.
    let mismatched_cid = vec![0xe1; COMMIT_ID_LENGTH];
    let mismatched_commit = Commit {
        commit_id: mismatched_cid.clone(),
        change_id: vec![0x71; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![fake_tree_id.clone()],
        description: "corrupt non-raw commit\n".to_string(),
        ..Default::default()
    };

    // Non-raw commit with an out-of-range timezone offset.
    let bad_tz_cid = vec![0xe2; COMMIT_ID_LENGTH];
    let bad_tz_commit = Commit {
        commit_id: bad_tz_cid.clone(),
        change_id: vec![0x72; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![fake_tree_id],
        description: "bad tz non-raw commit\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 100 * 60,
            }),
        }),
        ..Default::default()
    };

    for (label, cid, commit, expected_substr) in [
        (
            "mismatched non-raw SHA-1",
            mismatched_cid,
            mismatched_commit,
            "Exported Git commit SHA-1 mismatch",
        ),
        (
            "out-of-range non-raw tz_offset",
            bad_tz_cid,
            bad_tz_commit,
            "exceeds Git +-9959 limit",
        ),
    ] {
        let read_tree_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let read_file_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let backend = ValidationMockBackendService {
            commits: HashMap::from([(cid.clone(), commit)]),
            trees: HashMap::new(),
            files: HashMap::new(),
            chunked_files: HashMap::new(),
            symlinks: HashMap::new(),
            read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
            read_tree_calls: Arc::clone(&read_tree_calls),
            read_file_calls: Arc::clone(&read_file_calls),
        };
        let op_store = MockOpStoreService {
            initial_view: jj_server_common::op_store::View {
                head_ids: vec![cid.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::from([(
                    "main".to_string(),
                    RefTarget {
                        removes: Vec::new(),
                        adds: vec![RefTargetTerm { commit_id: cid }],
                    },
                )]),
                remote_bookmarks: HashMap::new(),
            },
            published_view: Arc::new(std::sync::Mutex::new(None)),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(op_store))
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let dst = dir.path().join(format!(
            "preflight_non_raw_{}.git",
            label.replace(|c: char| !c.is_ascii_alphanumeric(), "_")
        ));
        let err = GitExporter::new(GitExportOptions {
            git_dir: dst.clone(),
            server_url: url,
            repo_id: "repo".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect_err("corrupt non-raw commit must fail in preflight");
        assert!(
            err.to_string().contains(expected_substr),
            "{label}: unexpected error: {err}"
        );
        assert!(
            !dst.exists(),
            "{label}: must fail before initializing target directory"
        );
        assert_eq!(
            read_tree_calls.load(Ordering::SeqCst),
            0,
            "{label}: must fail before fetching any trees"
        );
        assert_eq!(
            read_file_calls.load(Ordering::SeqCst),
            0,
            "{label}: must fail before fetching any files"
        );
    }
}

#[tokio::test]
async fn export_tree_recursive_handles_opaque_page_tokens_and_rejects_repeated_or_cyclic_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    let blob_bytes = b"paged blob\n".to_vec();
    let blob_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &blob_bytes).unwrap();
    let file_entry = |name: &str| TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: blob_oid.as_bytes().to_vec(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    };

    // Valid opaque / non-monotonic tokens: `"" -> "zzz" -> "aaa" -> ""`.
    let opaque_gix_tree = gix::objs::Tree {
        entries: vec![
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: "a.txt".into(),
                oid: blob_oid,
            },
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: "b.txt".into(),
                oid: blob_oid,
            },
            gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: "c.txt".into(),
                oid: blob_oid,
            },
        ],
    };
    let mut opaque_tree_buf = Vec::new();
    opaque_gix_tree.write_to(&mut opaque_tree_buf).unwrap();
    let opaque_tree_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Tree,
        &opaque_tree_buf,
    )
    .unwrap();
    let opaque_tid = opaque_tree_oid.as_bytes().to_vec();

    let repeat_tid = vec![0x91; TREE_ID_LENGTH];
    let cycle_tid = vec![0x92; TREE_ID_LENGTH];

    let mut trees = HashMap::new();
    trees.insert(
        opaque_tid.clone(),
        MockTreeBehavior::TokenMap(HashMap::from([
            (
                String::new(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: opaque_tid.clone(),
                    entries: vec![file_entry("a.txt")],
                    next_page_token: "zzz".to_string(),
                },
            ),
            (
                "zzz".to_string(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: opaque_tid.clone(),
                    entries: vec![file_entry("b.txt")],
                    next_page_token: "aaa".to_string(),
                },
            ),
            (
                "aaa".to_string(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: opaque_tid.clone(),
                    entries: vec![file_entry("c.txt")],
                    next_page_token: String::new(),
                },
            ),
        ])),
    );
    // Immediate repeated token: `"" -> "tok1" -> "tok1"`.
    trees.insert(
        repeat_tid.clone(),
        MockTreeBehavior::TokenMap(HashMap::from([
            (
                String::new(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: repeat_tid.clone(),
                    entries: vec![file_entry("a.txt")],
                    next_page_token: "tok1".to_string(),
                },
            ),
            (
                "tok1".to_string(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: repeat_tid.clone(),
                    entries: vec![file_entry("b.txt")],
                    next_page_token: "tok1".to_string(),
                },
            ),
        ])),
    );
    // Cyclic tokens: `"" -> "tok_b" -> "tok_a" -> "tok_b"`.
    trees.insert(
        cycle_tid.clone(),
        MockTreeBehavior::TokenMap(HashMap::from([
            (
                String::new(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: cycle_tid.clone(),
                    entries: vec![file_entry("a.txt")],
                    next_page_token: "tok_b".to_string(),
                },
            ),
            (
                "tok_b".to_string(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: cycle_tid.clone(),
                    entries: vec![file_entry("b.txt")],
                    next_page_token: "tok_a".to_string(),
                },
            ),
            (
                "tok_a".to_string(),
                jj_server_common::backend::ReadTreeResponse {
                    tree_id: cycle_tid.clone(),
                    entries: vec![file_entry("c.txt")],
                    next_page_token: "tok_b".to_string(),
                },
            ),
        ])),
    );

    let read_tree_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let read_file_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let backend = ValidationMockBackendService {
        commits: HashMap::new(),
        trees,
        files: HashMap::from([(blob_oid.as_bytes().to_vec(), blob_bytes)]),
        chunked_files: HashMap::new(),
        symlinks: HashMap::new(),
        read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
        read_tree_calls: Arc::clone(&read_tree_calls),
        read_file_calls: Arc::clone(&read_file_calls),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let ts_repo = repo.into_sync();
    let mut backend_client = connect_backend_client(url).await.unwrap();
    let mut state = ExportTreeState::default();

    // Immediate repeated token must fail before fetching any blobs.
    let repeat_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &repeat_tid,
        &mut state,
    )
    .await
    .expect_err("repeated page token must fail");
    assert!(
        repeat_err.to_string().contains("repeated pagination token"),
        "unexpected error: {repeat_err}"
    );
    assert_eq!(read_tree_calls.load(Ordering::SeqCst), 2);
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 0);
    assert!(state.in_progress.is_empty());

    // Cyclic page tokens must fail on the first repeat without looping.
    let cycle_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &cycle_tid,
        &mut state,
    )
    .await
    .expect_err("cyclic page tokens must fail");
    assert!(
        cycle_err.to_string().contains("repeated pagination token"),
        "unexpected error: {cycle_err}"
    );
    assert_eq!(read_tree_calls.load(Ordering::SeqCst), 5);
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 0);
    assert!(state.in_progress.is_empty());

    // Valid opaque non-monotonic tokens succeed and write the full 3-entry tree.
    export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &opaque_tid,
        &mut state,
    )
    .await
    .expect("non-monotonic opaque page tokens must succeed");
    assert_eq!(read_tree_calls.load(Ordering::SeqCst), 8);
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 1);
    assert!(state.written_trees.contains(&opaque_tid));
    let local_repo = ts_repo.to_thread_local();
    let written_obj = local_repo.find_object(opaque_tree_oid).unwrap();
    assert_eq!(written_obj.kind, gix::object::Kind::Tree);
}

#[tokio::test]
async fn export_tree_recursive_skips_existing_odb_blobs_but_validates_wrong_kind_and_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();

    let make_single_entry_tree = |name: &str,
                                  mode: gix::objs::tree::EntryKind,
                                  oid: gix::hash::ObjectId,
                                  val: tree_value::Value| {
        let gix_tree = gix::objs::Tree {
            entries: vec![gix::objs::tree::Entry {
                mode: mode.into(),
                filename: name.into(),
                oid,
            }],
        };
        let mut buf = Vec::new();
        gix_tree.write_to(&mut buf).unwrap();
        let tree_oid =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &buf).unwrap();
        let tid = tree_oid.as_bytes().to_vec();
        let resp = jj_server_common::backend::ReadTreeResponse {
            tree_id: tid.clone(),
            entries: vec![TreeEntry {
                name: name.to_string(),
                value: Some(TreeValue { value: Some(val) }),
            }],
            next_page_token: String::new(),
        };
        (tree_oid, tid, MockTreeBehavior::Pages(vec![resp]))
    };

    // Case 1: valid blob already present in target `.git/objects/` skips `ReadFile`.
    let existing_blob = b"already in target odb\n".to_vec();
    let existing_blob_oid = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &existing_blob)
        .unwrap();
    let (existing_tree_oid, existing_tid, existing_tree_behavior) = make_single_entry_tree(
        "existing.txt",
        gix::objs::tree::EntryKind::Blob,
        existing_blob_oid,
        tree_value::Value::File(File {
            id: existing_blob_oid.as_bytes().to_vec(),
            executable: false,
            copy_id: Vec::new(),
            size_bytes: None,
        }),
    );

    // Case 2: wrong-kind (`tree`) and corrupt (invalid zlib) loose objects at `blob_oid` must
    // fail closed immediately WITHOUT issuing `ReadFile`.
    let wrong_kind_blob = b"expected blob payload\n".to_vec();
    let wrong_kind_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        &wrong_kind_blob,
    )
    .unwrap();
    write_crafted_loose_object(dir.path(), wrong_kind_oid, "tree", &[]);
    let (_wrong_kind_tree_oid, wrong_kind_tid, wrong_kind_tree_behavior) = make_single_entry_tree(
        "wrong_kind.txt",
        gix::objs::tree::EntryKind::Blob,
        wrong_kind_oid,
        tree_value::Value::File(File {
            id: wrong_kind_oid.as_bytes().to_vec(),
            executable: false,
            copy_id: Vec::new(),
            size_bytes: None,
        }),
    );

    let corrupt_blob = b"expected corrupt object check\n".to_vec();
    let corrupt_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &corrupt_blob)
            .unwrap();
    {
        let hex_id = corrupt_oid.to_string();
        let obj_dir = dir.path().join("objects").join(&hex_id[..2]);
        fs::create_dir_all(&obj_dir).unwrap();
        fs::write(obj_dir.join(&hex_id[2..]), b"not valid zlib data").unwrap();
    }
    let (_corrupt_tree_oid, corrupt_tid, corrupt_tree_behavior) = make_single_entry_tree(
        "corrupt.txt",
        gix::objs::tree::EntryKind::Blob,
        corrupt_oid,
        tree_value::Value::File(File {
            id: corrupt_oid.as_bytes().to_vec(),
            executable: false,
            copy_id: Vec::new(),
            size_bytes: None,
        }),
    );

    // Case 3: blobs already present in `.git/objects/` must NOT let `SymlinkId` bypass
    // `ReadSymlink`, NUL-byte validation, or `NotFound` errors.
    let nul_sym_bytes = b"bad\0symlink-target".to_vec();
    let nul_sym_oid = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &nul_sym_bytes)
        .unwrap();
    let (_nul_sym_tree_oid, nul_sym_tid, nul_sym_tree_behavior) = make_single_entry_tree(
        "bad.link",
        gix::objs::tree::EntryKind::Link,
        nul_sym_oid,
        tree_value::Value::SymlinkId(nul_sym_oid.as_bytes().to_vec()),
    );

    let missing_sym_bytes = b"blob-exists-but-not-symlink".to_vec();
    let missing_sym_oid = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &missing_sym_bytes)
        .unwrap();
    let (_missing_sym_tree_oid, missing_sym_tid, missing_sym_tree_behavior) =
        make_single_entry_tree(
            "missing.link",
            gix::objs::tree::EntryKind::Link,
            missing_sym_oid,
            tree_value::Value::SymlinkId(missing_sym_oid.as_bytes().to_vec()),
        );

    // Case 4: `refs/replace/<missing_oid>` pointing to an existing blob must NOT trick
    // `export_tree_recursive` into skipping `ReadFile` for `<missing_oid>`.
    let replace_dir = dir.path().join("replace_repo.git");
    let replace_init = gix::init_bare(&replace_dir).unwrap();
    let decoy_blob = b"decoy replacement blob\n".to_vec();
    let decoy_oid = replace_init
        .objects
        .write_buf(gix::objs::Kind::Blob, &decoy_blob)
        .unwrap();
    let real_missing_blob = b"real missing blob payload\n".to_vec();
    let real_missing_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Blob,
        &real_missing_blob,
    )
    .unwrap();
    let replace_ref_path = replace_dir
        .join("refs/replace")
        .join(real_missing_oid.to_string());
    fs::create_dir_all(replace_ref_path.parent().unwrap()).unwrap();
    fs::write(&replace_ref_path, format!("{decoy_oid}\n")).unwrap();
    // In gix 0.85.0, `core.useReplaceRefs = false` loads `refs/replace/*` into the ODB's
    // replacement map; verify below that a default handle actually resolves the replacement.
    let cfg_path = replace_dir.join("config");
    let mut cfg = fs::read_to_string(&cfg_path).unwrap();
    cfg.push_str("\n[core]\n\tuseReplaceRefs = false\n");
    fs::write(&cfg_path, cfg).unwrap();
    drop(replace_init);

    let replace_ts_repo =
        gix::ThreadSafeRepository::open_opts(&replace_dir, gix::open::Options::isolated()).unwrap();
    {
        let mut check_repo = replace_ts_repo.to_thread_local();
        assert!(
            check_repo
                .try_find_header(real_missing_oid)
                .unwrap()
                .is_some(),
            "test precondition: default handle must see refs/replace/<missing_oid>"
        );
        check_repo.objects.ignore_replacements = true;
        assert!(
            check_repo
                .try_find_header(real_missing_oid)
                .unwrap()
                .is_none(),
            "test precondition: real_missing_oid must be physically absent before export"
        );
    }
    let (_replace_tree_oid, replace_tid, replace_tree_behavior) = make_single_entry_tree(
        "replaced.txt",
        gix::objs::tree::EntryKind::Blob,
        real_missing_oid,
        tree_value::Value::File(File {
            id: real_missing_oid.as_bytes().to_vec(),
            executable: false,
            copy_id: Vec::new(),
            size_bytes: None,
        }),
    );

    let read_file_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let backend = ValidationMockBackendService {
        commits: HashMap::new(),
        trees: HashMap::from([
            (existing_tid.clone(), existing_tree_behavior),
            (wrong_kind_tid.clone(), wrong_kind_tree_behavior),
            (corrupt_tid.clone(), corrupt_tree_behavior),
            (nul_sym_tid.clone(), nul_sym_tree_behavior),
            (missing_sym_tid.clone(), missing_sym_tree_behavior),
            (replace_tid.clone(), replace_tree_behavior),
        ]),
        // Deliberately omit `existing_blob_oid` from `files` too so any unexpected `ReadFile` fails.
        files: HashMap::from([
            (wrong_kind_oid.as_bytes().to_vec(), wrong_kind_blob),
            (corrupt_oid.as_bytes().to_vec(), corrupt_blob),
            (
                real_missing_oid.as_bytes().to_vec(),
                real_missing_blob.clone(),
            ),
        ]),
        chunked_files: HashMap::new(),
        symlinks: HashMap::from([(
            nul_sym_oid.as_bytes().to_vec(),
            "bad\0symlink-target".to_string(),
        )]),
        read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
        read_tree_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        read_file_calls: Arc::clone(&read_file_calls),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let ts_repo = repo.into_sync();
    let mut backend_client = connect_backend_client(url).await.unwrap();
    let mut state = ExportTreeState::default();

    // (i) Existing valid ODB blob skips `ReadFile`, records in `written_blobs`, and writes valid tree.
    export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &existing_tid,
        &mut state,
    )
    .await
    .expect("export with pre-existing valid blob must succeed without ReadFile");
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 0);
    assert!(state.written_blobs.contains(existing_blob_oid.as_bytes()));
    assert!(state.written_trees.contains(&existing_tid));
    {
        let local_repo = ts_repo.to_thread_local();
        let written_tree = local_repo.find_object(existing_tree_oid).unwrap();
        assert_eq!(written_tree.kind, gix::object::Kind::Tree);
    }

    // (ii) Wrong-kind ODB object (`Tree`) and corrupt loose ODB object both fail closed without
    // issuing `ReadFile`.
    let wrong_kind_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &wrong_kind_tid,
        &mut state,
    )
    .await
    .expect_err("wrong-kind ODB object at blob OID must fail closed");
    assert!(
        wrong_kind_err.to_string().contains("Tree")
            && wrong_kind_err.to_string().contains("expected blob")
            && wrong_kind_err
                .to_string()
                .contains(&wrong_kind_oid.to_string()),
        "unexpected error: {wrong_kind_err}"
    );
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 0);
    assert!(!state.written_blobs.contains(wrong_kind_oid.as_bytes()));
    assert!(state.in_progress.is_empty());

    let corrupt_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &corrupt_tid,
        &mut state,
    )
    .await
    .expect_err("corrupt loose ODB object at blob OID must fail closed");
    assert!(
        corrupt_err.to_string().contains(&corrupt_oid.to_string()),
        "unexpected error: {corrupt_err}"
    );
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 0);
    assert!(!state.written_blobs.contains(corrupt_oid.as_bytes()));
    assert!(state.in_progress.is_empty());

    // (iii) Pre-existing ODB blobs must NOT let `SymlinkId` skip `ReadSymlink` or NUL validation.
    let nul_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &nul_sym_tid,
        &mut state,
    )
    .await
    .expect_err("SymlinkId must still call ReadSymlink and reject NUL bytes even if blob exists");
    assert!(
        nul_err.to_string().contains("NUL byte"),
        "unexpected error: {nul_err}"
    );

    let missing_err = export_tree_recursive(
        &ts_repo,
        &mut backend_client,
        "proj",
        &missing_sym_tid,
        &mut state,
    )
    .await
    .expect_err("SymlinkId must still fail closed on NotFound even if blob exists in ODB");
    assert!(
        missing_err.to_string().contains("missing symlink"),
        "unexpected error: {missing_err}"
    );

    // (iv) `refs/replace/<missing_oid>` must be ignored during ODB existence probing so
    // `ReadFile` still fetches and writes the real blob to `.git/objects/`.
    let mut replace_state = ExportTreeState::default();
    export_tree_recursive(
        &replace_ts_repo,
        &mut backend_client,
        "proj",
        &replace_tid,
        &mut replace_state,
    )
    .await
    .expect("export with refs/replace/<missing_oid> must fetch real blob");
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 1);
    assert!(
        replace_state
            .written_blobs
            .contains(real_missing_oid.as_bytes())
    );
    {
        let mut verify_repo = replace_ts_repo.to_thread_local();
        verify_repo.objects.ignore_replacements = true;
        let obj = verify_repo.find_object(real_missing_oid).unwrap();
        assert_eq!(obj.kind, gix::object::Kind::Blob);
        assert_eq!(obj.data, real_missing_blob);
    }
}

/// Mock `OpStoreService` that enforces read-only credentials (`reconcile_op_heads` and all write
/// RPCs return `PERMISSION_DENIED`) and records call counts for `get_op_heads` and
/// `reconcile_op_heads`.
struct ReadOnlyOpStore {
    op_head_ids: Option<Vec<Vec<u8>>>,
    initial_view: jj_server_common::op_store::View,
    get_op_heads_calls: Arc<std::sync::atomic::AtomicUsize>,
    reconcile_op_heads_calls: Arc<std::sync::atomic::AtomicUsize>,
}

#[tonic::async_trait]
impl OpStoreService for ReadOnlyOpStore {
    async fn read_operation(
        &self,
        _request: Request<ReadOperationRequest>,
    ) -> Result<Response<ReadOperationResponse>, Status> {
        Ok(Response::new(ReadOperationResponse {
            operation: Some(Operation {
                view_id: vec![1; jj_server_common::VIEW_ID_LENGTH],
                parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                ..Default::default()
            }),
        }))
    }

    async fn write_operation(
        &self,
        _request: Request<WriteOperationRequest>,
    ) -> Result<Response<WriteOperationResponse>, Status> {
        Err(Status::permission_denied(
            "WriteOperation requires write credentials",
        ))
    }

    async fn resolve_operation_prefix(
        &self,
        _request: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
        Err(Status::unimplemented("resolve_operation_prefix"))
    }

    async fn read_view(
        &self,
        _request: Request<ReadViewRequest>,
    ) -> Result<Response<ReadViewResponse>, Status> {
        Ok(Response::new(ReadViewResponse {
            view_id: vec![1; jj_server_common::VIEW_ID_LENGTH],
            view: Some(self.initial_view.clone()),
        }))
    }

    async fn write_view(
        &self,
        _request: Request<WriteViewRequest>,
    ) -> Result<Response<WriteViewResponse>, Status> {
        Err(Status::permission_denied(
            "WriteView requires write credentials",
        ))
    }

    async fn get_op_heads(
        &self,
        request: Request<GetOpHeadsRequest>,
    ) -> Result<Response<GetOpHeadsResponse>, Status> {
        self.get_op_heads_calls.fetch_add(1, Ordering::SeqCst);
        match &self.op_head_ids {
            Some(op_head_ids) => Ok(Response::new(GetOpHeadsResponse {
                op_head_ids: op_head_ids.clone(),
            })),
            None => Err(Status::not_found(format!(
                "repository '{}' not found",
                request.into_inner().repo_id
            ))),
        }
    }

    async fn update_op_heads(
        &self,
        _request: Request<UpdateOpHeadsRequest>,
    ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
        Err(Status::permission_denied(
            "UpdateOpHeads requires write credentials",
        ))
    }

    async fn reconcile_op_heads(
        &self,
        _request: Request<ReconcileOpHeadsRequest>,
    ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
        self.reconcile_op_heads_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::permission_denied(
            "ReconcileOpHeads requires write credentials",
        ))
    }

    async fn publish_operation(
        &self,
        _request: Request<PublishOperationRequest>,
    ) -> Result<Response<PublishOperationResponse>, Status> {
        Err(Status::permission_denied(
            "PublishOperation requires write credentials",
        ))
    }
}

#[tokio::test]
async fn get_single_op_head_is_pure_read_only_across_empty_single_invalid_and_divergent_heads() {
    use std::sync::atomic::AtomicUsize;

    use crate::util::connect_op_store_client;

    let spawn_ro_op_store = |op_head_ids: Vec<Vec<u8>>| async move {
        let get_calls = Arc::new(AtomicUsize::new(0));
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let store = ReadOnlyOpStore {
            op_head_ids: Some(op_head_ids),
            initial_view: jj_server_common::op_store::View::default(),
            get_op_heads_calls: Arc::clone(&get_calls),
            reconcile_op_heads_calls: Arc::clone(&reconcile_calls),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(store))
                .serve_with_incoming(incoming),
        );
        (url, get_calls, reconcile_calls)
    };

    // 0 heads -> virtual root operation ID, zero ReconcileOpHeads calls.
    {
        let (url, get_calls, reconcile_calls) = spawn_ro_op_store(Vec::new()).await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let head = get_single_op_head(&mut client, "repo-empty")
            .await
            .expect("0 heads should fall back to root operation ID");
        assert_eq!(head, jj_server_common::ROOT_OPERATION_ID_BYTES);
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 0);
    }

    // 1 valid head -> returned directly, zero ReconcileOpHeads calls.
    {
        let expected = vec![0xab; jj_server_common::OPERATION_ID_LENGTH];
        let (url, get_calls, reconcile_calls) = spawn_ro_op_store(vec![expected.clone()]).await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let head = get_single_op_head(&mut client, "repo-single")
            .await
            .expect("single valid head should succeed");
        assert_eq!(head, expected);
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 0);
    }

    // Duplicate identical valid heads `[H, H]` -> deduplicated to `Ok(H)`.
    {
        let expected = vec![0xef; jj_server_common::OPERATION_ID_LENGTH];
        let (url, get_calls, reconcile_calls) =
            spawn_ro_op_store(vec![expected.clone(), expected.clone()]).await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let head = get_single_op_head(&mut client, "repo-dup-single")
            .await
            .expect("duplicate identical valid op heads should deduplicate to Ok(H)");
        assert_eq!(head, expected);
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 0);
    }

    // 1 invalid-length head, `[H, bad_len]`, and `[bad_len, bad_len]` -> validation error
    // mentioning 16 bytes (never masked as divergent heads), zero ReconcileOpHeads calls.
    for (label, raw_heads) in [
        ("single bad_len", vec![vec![0xcd; 8]]),
        (
            "valid plus bad_len",
            vec![
                vec![0xab; jj_server_common::OPERATION_ID_LENGTH],
                vec![0xcd; 8],
            ],
        ),
        ("duplicate bad_len", vec![vec![0xcd; 8], vec![0xcd; 8]]),
    ] {
        let (url, get_calls, reconcile_calls) = spawn_ro_op_store(raw_heads).await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let err = get_single_op_head(&mut client, "repo-bad-len")
            .await
            .expect_err("wrong-length op head must fail validation");
        assert!(
            err.to_string().contains("16 bytes"),
            "{label}: unexpected error: {err}"
        );
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 0);
    }

    // 2+ distinct divergent heads (including `[H1, H1, H2]`) -> clear actionable error reporting
    // the deduplicated count (2), zero ReconcileOpHeads calls.
    for (label, raw_heads) in [
        (
            "two distinct heads",
            vec![
                vec![0x11; jj_server_common::OPERATION_ID_LENGTH],
                vec![0x22; jj_server_common::OPERATION_ID_LENGTH],
            ],
        ),
        (
            "duplicated plus distinct head [H1, H1, H2]",
            vec![
                vec![0x11; jj_server_common::OPERATION_ID_LENGTH],
                vec![0x11; jj_server_common::OPERATION_ID_LENGTH],
                vec![0x22; jj_server_common::OPERATION_ID_LENGTH],
            ],
        ),
    ] {
        let (url, get_calls, reconcile_calls) = spawn_ro_op_store(raw_heads).await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let err = get_single_op_head(&mut client, "repo-divergent")
            .await
            .expect_err("divergent op heads must fail read-only lookup");
        let msg = err.to_string();
        assert!(
            msg.contains("repo-divergent")
                && msg.contains("2 divergent operation heads")
                && msg.contains("write credentials")
                && msg.contains("jj op log")
                && msg.contains("jj server export-git"),
            "{label}: unexpected divergent-heads error: {msg}"
        );
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn resolve_single_op_head_validates_and_deduplicates_current_and_fallback_heads() {
    use std::sync::atomic::AtomicUsize;

    use crate::util::connect_op_store_client;

    struct DedupOpStore {
        reconcile_unimplemented: bool,
        current_op_head_ids: Vec<Vec<u8>>,
        get_op_heads: Vec<Vec<u8>>,
        get_op_heads_calls: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl OpStoreService for DedupOpStore {
        async fn read_operation(
            &self,
            _request: Request<ReadOperationRequest>,
        ) -> Result<Response<ReadOperationResponse>, Status> {
            Err(Status::unimplemented("read_operation"))
        }

        async fn write_operation(
            &self,
            _request: Request<WriteOperationRequest>,
        ) -> Result<Response<WriteOperationResponse>, Status> {
            Err(Status::unimplemented("write_operation"))
        }

        async fn resolve_operation_prefix(
            &self,
            _request: Request<ResolveOperationPrefixRequest>,
        ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
            Err(Status::unimplemented("resolve_operation_prefix"))
        }

        async fn read_view(
            &self,
            _request: Request<ReadViewRequest>,
        ) -> Result<Response<ReadViewResponse>, Status> {
            Err(Status::unimplemented("read_view"))
        }

        async fn write_view(
            &self,
            _request: Request<WriteViewRequest>,
        ) -> Result<Response<WriteViewResponse>, Status> {
            Err(Status::unimplemented("write_view"))
        }

        async fn get_op_heads(
            &self,
            _request: Request<GetOpHeadsRequest>,
        ) -> Result<Response<GetOpHeadsResponse>, Status> {
            self.get_op_heads_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(GetOpHeadsResponse {
                op_head_ids: self.get_op_heads.clone(),
            }))
        }

        async fn update_op_heads(
            &self,
            _request: Request<UpdateOpHeadsRequest>,
        ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
            Err(Status::unimplemented("update_op_heads"))
        }

        async fn reconcile_op_heads(
            &self,
            _request: Request<ReconcileOpHeadsRequest>,
        ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
            if self.reconcile_unimplemented {
                return Err(Status::unimplemented("reconcile_op_heads"));
            }
            Ok(Response::new(ReconcileOpHeadsResponse {
                op_head: Vec::new(),
                client_resolution_required: true,
                current_op_head_ids: self.current_op_head_ids.clone(),
            }))
        }

        async fn publish_operation(
            &self,
            _request: Request<PublishOperationRequest>,
        ) -> Result<Response<PublishOperationResponse>, Status> {
            Err(Status::unimplemented("publish_operation"))
        }
    }

    let spawn_store = |reconcile_unimplemented: bool, heads: Vec<Vec<u8>>| async move {
        let get_calls = Arc::new(AtomicUsize::new(0));
        let store = DedupOpStore {
            reconcile_unimplemented,
            current_op_head_ids: if reconcile_unimplemented {
                Vec::new()
            } else {
                heads.clone()
            },
            get_op_heads: if reconcile_unimplemented {
                heads
            } else {
                Vec::new()
            },
            get_op_heads_calls: Arc::clone(&get_calls),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(store))
                .serve_with_incoming(incoming),
        );
        (url, get_calls)
    };

    let h1 = vec![0x31; jj_server_common::OPERATION_ID_LENGTH];
    let h2 = vec![0x32; jj_server_common::OPERATION_ID_LENGTH];
    let bad = vec![0xde; 8];

    for (mode, reconcile_unimplemented) in [
        ("ReconcileOpHeads.current_op_head_ids", false),
        ("GetOpHeads fallback", true),
    ] {
        let expected_get_calls = usize::from(reconcile_unimplemented);

        // `[H, H] -> Ok(H)`
        let (url, get_calls) =
            spawn_store(reconcile_unimplemented, vec![h1.clone(), h1.clone()]).await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let resolved = resolve_single_op_head(&mut client, "repo-resolve")
            .await
            .expect("duplicate identical valid heads should resolve to Ok(H)");
        assert_eq!(resolved, h1, "{mode}");
        assert_eq!(get_calls.load(Ordering::SeqCst), expected_get_calls);

        // `[H1, H1, H2] -> error mentioning 2 divergent operation heads`
        let (url, get_calls) = spawn_store(
            reconcile_unimplemented,
            vec![h1.clone(), h1.clone(), h2.clone()],
        )
        .await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let err = resolve_single_op_head(&mut client, "repo-resolve")
            .await
            .expect_err("divergent heads must fail");
        assert!(
            err.to_string().contains("2 divergent operation heads"),
            "{mode}: unexpected error: {err}"
        );
        assert_eq!(get_calls.load(Ordering::SeqCst), expected_get_calls);

        // `[H, bad_len]` and `[bad_len, bad_len]` -> validation error mentioning 16 bytes
        for (case_label, raw_heads) in [
            ("[H, bad_len]", vec![h1.clone(), bad.clone()]),
            ("[bad_len, bad_len]", vec![bad.clone(), bad.clone()]),
        ] {
            let (url, get_calls) = spawn_store(reconcile_unimplemented, raw_heads).await;
            let mut client = connect_op_store_client(url).await.unwrap();
            let err = resolve_single_op_head(&mut client, "repo-resolve")
                .await
                .expect_err("invalid-length op head must fail validation");
            assert!(
                err.to_string().contains("16 bytes"),
                "{mode} {case_label}: unexpected error: {err}"
            );
            assert_eq!(get_calls.load(Ordering::SeqCst), expected_get_calls);
        }
    }
}

#[tokio::test]
async fn export_git_succeeds_when_reconcile_op_heads_is_permission_denied_and_rejects_divergent_heads()
 {
    use std::sync::atomic::AtomicUsize;

    let dir = tempfile::tempdir().unwrap();

    let commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x55; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: "read-only export commit\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let raw_commit = serialize_proto_commit_to_git(&commit, true).unwrap();
    let commit_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw_commit)
            .unwrap();
    let commit_id = commit_oid.as_bytes().to_vec();
    let mut stored_commit = commit;
    stored_commit.commit_id = commit_id.clone();

    let initial_view = jj_server_common::op_store::View {
        head_ids: vec![commit_id.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::from([(
            "main".to_string(),
            RefTarget {
                removes: Vec::new(),
                adds: vec![RefTargetTerm {
                    commit_id: commit_id.clone(),
                }],
            },
        )]),
        remote_bookmarks: HashMap::new(),
    };

    let spawn_server = |op_head_ids: Vec<Vec<u8>>, view: jj_server_common::op_store::View| {
        let commits = HashMap::from([(commit_id.clone(), stored_commit.clone())]);
        async move {
            let get_calls = Arc::new(AtomicUsize::new(0));
            let reconcile_calls = Arc::new(AtomicUsize::new(0));
            let op_store = ReadOnlyOpStore {
                op_head_ids: Some(op_head_ids),
                initial_view: view,
                get_op_heads_calls: Arc::clone(&get_calls),
                reconcile_op_heads_calls: Arc::clone(&reconcile_calls),
            };
            let backend = MockBackendService {
                commits,
                trees: HashMap::new(),
                files: HashMap::new(),
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async move {
                Some((listener.accept().await.map(|(stream, _)| stream), listener))
            });
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(OpStoreServiceServer::new(op_store))
                    .add_service(
                        jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                            backend,
                        ),
                    )
                    .serve_with_incoming(incoming),
            );
            (url, get_calls, reconcile_calls)
        }
    };

    // Single op head: export succeeds even though `ReconcileOpHeads` returns `PERMISSION_DENIED`,
    // and `ReconcileOpHeads` is called 0 times.
    {
        let (url, get_calls, reconcile_calls) = spawn_server(
            vec![vec![0x02; jj_server_common::OPERATION_ID_LENGTH]],
            initial_view.clone(),
        )
        .await;
        let dst = dir.path().join("ro_single.git");
        let report = GitExporter::new(GitExportOptions {
            git_dir: dst.clone(),
            server_url: url,
            repo_id: "repo-ro-single".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect("GitExporter::run must succeed with read-only GetOpHeads credentials");
        assert_eq!(report.commits_exported, 1);
        assert_eq!(report.bookmarks_exported, 1);
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            reconcile_calls.load(Ordering::SeqCst),
            0,
            "read-only GitExporter must never call ReconcileOpHeads"
        );
        let exported = gix::open_opts(&dst, gix::open::Options::isolated()).unwrap();
        let main_ref = exported
            .try_find_reference("refs/heads/main")
            .unwrap()
            .expect("refs/heads/main should exist");
        assert_eq!(main_ref.id().detach(), commit_oid);
    }

    // 2+ divergent op heads: export fails cleanly with actionable message, 0 `ReconcileOpHeads`
    // calls, and leaves the destination directory untouched.
    {
        let (url, get_calls, reconcile_calls) = spawn_server(
            vec![
                vec![0x10; jj_server_common::OPERATION_ID_LENGTH],
                vec![0x20; jj_server_common::OPERATION_ID_LENGTH],
            ],
            initial_view,
        )
        .await;
        let dst = dir.path().join("ro_divergent.git");
        let err = GitExporter::new(GitExportOptions {
            git_dir: dst.clone(),
            server_url: url,
            repo_id: "repo-ro-divergent".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect_err("GitExporter::run must reject divergent op heads without reconciling");
        let msg = err.to_string();
        assert!(
            msg.contains("repo-ro-divergent")
                && msg.contains("2 divergent operation heads")
                && msg.contains("write credentials")
                && msg.contains("jj op log")
                && msg.contains("jj server export-git"),
            "unexpected divergent-heads export error: {msg}"
        );
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            reconcile_calls.load(Ordering::SeqCst),
            0,
            "read-only GitExporter must never call ReconcileOpHeads on divergent heads"
        );
        assert!(
            !dst.exists(),
            "divergent-heads export must fail before creating destination git dir"
        );
    }
}

#[tokio::test]
async fn export_git_propagates_not_found_without_reconciling_registering_or_creating_git_dir() {
    use std::sync::atomic::AtomicUsize;

    struct RegisterTrackingBackend {
        register_repository_calls: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl jj_server_common::backend::backend_service_server::BackendService for RegisterTrackingBackend {
        type ReadFileStream = futures::stream::Iter<
            std::vec::IntoIter<Result<jj_server_common::backend::ReadFileResponse, Status>>,
        >;

        async fn register_project(
            &self,
            _request: Request<jj_server_common::backend::RegisterProjectRequest>,
        ) -> Result<Response<jj_server_common::backend::RegisterProjectResponse>, Status> {
            Err(Status::unimplemented("register_project"))
        }

        async fn register_repository(
            &self,
            _request: Request<RegisterRepositoryRequest>,
        ) -> Result<Response<jj_server_common::backend::RegisterRepositoryResponse>, Status>
        {
            self.register_repository_calls
                .fetch_add(1, Ordering::SeqCst);
            Err(Status::permission_denied(
                "RegisterRepository must not be called for non-existent repo",
            ))
        }

        async fn delete_repository(
            &self,
            _request: Request<jj_server_common::backend::DeleteRepositoryRequest>,
        ) -> Result<Response<jj_server_common::backend::DeleteRepositoryResponse>, Status> {
            Err(Status::unimplemented("delete_repository"))
        }

        async fn read_commit(
            &self,
            _request: Request<ReadCommitRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadCommitResponse>, Status> {
            Err(Status::unimplemented("read_commit"))
        }

        async fn write_commit(
            &self,
            _request: Request<WriteCommitRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteCommitResponse>, Status> {
            Err(Status::unimplemented("write_commit"))
        }

        async fn list_commits(
            &self,
            _request: Request<jj_server_common::backend::ListCommitsRequest>,
        ) -> Result<Response<jj_server_common::backend::ListCommitsResponse>, Status> {
            Err(Status::unimplemented("list_commits"))
        }

        async fn resolve_commit_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveCommitPrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveCommitPrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_commit_prefix"))
        }

        async fn resolve_change_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveChangePrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveChangePrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_change_prefix"))
        }

        async fn read_tree(
            &self,
            _request: Request<ReadTreeRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadTreeResponse>, Status> {
            Err(Status::unimplemented("read_tree"))
        }

        async fn write_tree(
            &self,
            _request: Request<WriteTreeRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteTreeResponse>, Status> {
            Err(Status::unimplemented("write_tree"))
        }

        async fn read_file(
            &self,
            _request: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            Err(Status::unimplemented("read_file"))
        }

        async fn write_file(
            &self,
            _request: Request<WriteFileRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file"))
        }

        async fn write_file_stream(
            &self,
            _request: Request<tonic::Streaming<WriteFileChunk>>,
        ) -> Result<Response<jj_server_common::backend::WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file_stream"))
        }

        async fn read_symlink(
            &self,
            _request: Request<ReadSymlinkRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadSymlinkResponse>, Status> {
            Err(Status::unimplemented("read_symlink"))
        }

        async fn write_symlink(
            &self,
            _request: Request<WriteSymlinkRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteSymlinkResponse>, Status> {
            Err(Status::unimplemented("write_symlink"))
        }

        async fn write_files(
            &self,
            _request: tonic::Request<jj_server_common::backend::WriteFilesRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::WriteFilesResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn batch_write(
            &self,
            _request: tonic::Request<jj_server_common::backend::BatchWriteRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::BatchWriteResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    let get_calls = Arc::new(AtomicUsize::new(0));
    let reconcile_calls = Arc::new(AtomicUsize::new(0));
    let register_calls = Arc::new(AtomicUsize::new(0));

    let op_store = ReadOnlyOpStore {
        op_head_ids: None,
        initial_view: jj_server_common::op_store::View::default(),
        get_op_heads_calls: Arc::clone(&get_calls),
        reconcile_op_heads_calls: Arc::clone(&reconcile_calls),
    };
    let backend = RegisterTrackingBackend {
        register_repository_calls: Arc::clone(&register_calls),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let dir = tempfile::tempdir().unwrap();
    let dst = dir.path().join("missing_repo.git");
    let err = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url,
        repo_id: "repo-missing".to_string(),
        project_id: Some("proj-existing".to_string()),
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect_err("exporting a non-existent repo_id must fail with NotFound");

    let status = err
        .downcast_ref::<tonic::Status>()
        .expect("non-existent repo_id should propagate tonic::Status");
    assert_eq!(status.code(), tonic::Code::NotFound);
    assert!(
        status.message().contains("repo-missing"),
        "unexpected status message: {}",
        status.message()
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        reconcile_calls.load(Ordering::SeqCst),
        0,
        "NOT_FOUND export must never call ReconcileOpHeads"
    );
    assert_eq!(
        register_calls.load(Ordering::SeqCst),
        0,
        "NOT_FOUND export must not invoke RegisterRepository even when project_id is Some"
    );
    assert!(
        !dst.exists(),
        "NOT_FOUND export must fail before creating destination git dir"
    );
}

#[tokio::test]
async fn export_selects_deterministic_fallback_main_and_reports_unbookmarked_heads() {
    let make_commit = |change_byte: u8, committer_millis: i64, desc: &str| -> (Vec<u8>, Commit) {
        let mut commit = Commit {
            commit_id: Vec::new(),
            change_id: vec![change_byte; CHANGE_ID_LENGTH],
            parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
            description: format!("{desc}\n"),
            author: Some(Signature {
                name: "Test".to_string(),
                email: "test@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: committer_millis,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "Test".to_string(),
                email: "test@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: committer_millis,
                    tz_offset: 0,
                }),
            }),
            ..Default::default()
        };
        let raw = serialize_proto_commit_to_git(&commit, true).unwrap();
        let oid =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw).unwrap();
        let cid = oid.as_bytes().to_vec();
        commit.commit_id = cid.clone();
        (cid, commit)
    };

    // Case 1: Different committer timestamps — newest timestamp wins regardless of `view.head_ids`
    // order or lexicographic commit ID order.
    let (older_cid, older_commit) = make_commit(0x11, 1_730_000_000_000, "older head");
    let (newer_cid, newer_commit) = make_commit(0x22, 1_730_000_500_000, "newer head");
    let commits_ts = HashMap::from([
        (older_cid.clone(), older_commit.clone()),
        (newer_cid.clone(), newer_commit.clone()),
    ]);
    assert_eq!(
        select_fallback_main_head(&[older_cid.clone(), newer_cid.clone()], &commits_ts),
        Some(&newer_cid)
    );
    assert_eq!(
        select_fallback_main_head(&[newer_cid.clone(), older_cid.clone()], &commits_ts),
        Some(&newer_cid)
    );

    // Case 2: Identical committer timestamps — lexicographically largest commit ID wins
    // regardless of `view.head_ids` order.
    let (tie_a_cid, tie_a_commit) = make_commit(0x33, 1_730_001_000_000, "tie head A");
    let (tie_b_cid, tie_b_commit) = make_commit(0x44, 1_730_001_000_000, "tie head B");
    let expected_tie_winner = std::cmp::max(&tie_a_cid, &tie_b_cid).clone();
    let commits_tie = HashMap::from([
        (tie_a_cid.clone(), tie_a_commit.clone()),
        (tie_b_cid.clone(), tie_b_commit.clone()),
    ]);
    assert_eq!(
        select_fallback_main_head(&[tie_a_cid.clone(), tie_b_cid.clone()], &commits_tie),
        Some(&expected_tie_winner)
    );
    assert_eq!(
        select_fallback_main_head(&[tie_b_cid.clone(), tie_a_cid.clone()], &commits_tie),
        Some(&expected_tie_winner)
    );

    // Run full `GitExporter` for both insertion orders in `view.head_ids` on the timestamp case,
    // verifying deterministic `main` and `unbookmarked_heads_count == 1`.
    let dir = tempfile::tempdir().unwrap();
    for (idx, head_order) in [
        vec![older_cid.clone(), newer_cid.clone()],
        vec![newer_cid.clone(), older_cid.clone()],
    ]
    .into_iter()
    .enumerate()
    {
        let op_store = MockOpStoreService {
            initial_view: jj_server_common::op_store::View {
                head_ids: head_order,
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            },
            published_view: Arc::new(std::sync::Mutex::new(None)),
        };
        let backend = MockBackendService {
            commits: commits_ts.clone(),
            trees: HashMap::new(),
            files: HashMap::new(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(op_store))
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let dst = dir.path().join(format!("fallback_ts_{idx}.git"));
        let report = GitExporter::new(GitExportOptions {
            git_dir: dst.clone(),
            server_url: url,
            repo_id: "repo".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect("fallback export must succeed");
        assert_eq!(report.bookmarks_exported, 1);
        assert_eq!(report.unbookmarked_heads_count, 1);
        assert_eq!(report.skipped_remote_bookmarks_count, 0);

        let repo = gix::open_opts(&dst, gix::open::Options::isolated()).unwrap();
        assert_eq!(
            repo.find_reference("refs/heads/main")
                .unwrap()
                .id()
                .as_bytes(),
            newer_cid.as_slice()
        );
    }

    // Case 3: Local bookmark + extra unbookmarked visible head + present & absent remote bookmarks.
    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View {
            head_ids: vec![older_cid.clone(), newer_cid.clone()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::from([(
                "main".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: newer_cid.clone(),
                    }],
                },
            )]),
            remote_bookmarks: HashMap::from([
                (
                    "feature@origin".to_string(),
                    jj_server_common::op_store::RemoteRef {
                        target: Some(RefTarget {
                            removes: Vec::new(),
                            adds: vec![RefTargetTerm {
                                commit_id: older_cid.clone(),
                            }],
                        }),
                        is_tracked: false,
                    },
                ),
                (
                    "deleted@origin".to_string(),
                    jj_server_common::op_store::RemoteRef {
                        target: Some(RefTarget::default()),
                        is_tracked: true,
                    },
                ),
            ]),
        },
        published_view: Arc::new(std::sync::Mutex::new(None)),
    };
    let backend = MockBackendService {
        commits: commits_ts,
        trees: HashMap::new(),
        files: HashMap::new(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let dst = dir.path().join("unbookmarked_and_remote.git");
    let report = GitExporter::new(GitExportOptions {
        git_dir: dst,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("export with unbookmarked head and remote bookmarks must succeed");
    assert_eq!(report.bookmarks_exported, 1);
    assert_eq!(report.unbookmarked_heads_count, 1);
    assert_eq!(
        report.skipped_remote_bookmarks_count, 1,
        "only non-absent remote bookmarks should be counted"
    );
}

#[tokio::test]
async fn export_preflights_non_fast_forward_before_fetching_trees_or_writing_objects() {
    use std::collections::BTreeSet;
    use std::sync::atomic::AtomicUsize;

    fn snapshot_object_files(objects_dir: &Path) -> BTreeSet<std::path::PathBuf> {
        let mut files = BTreeSet::new();
        let mut stack = vec![objects_dir.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else {
                    files.insert(path.strip_prefix(objects_dir).unwrap().to_path_buf());
                }
            }
        }
        files
    }

    let make_blob_and_tree = |filename: &str, content: &[u8]| {
        let blob_oid =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content).unwrap();
        let tree_obj = gix::objs::Tree {
            entries: vec![gix::objs::tree::Entry {
                mode: gix::objs::tree::EntryKind::Blob.into(),
                filename: filename.into(),
                oid: blob_oid,
            }],
        };
        let mut tree_buf = Vec::new();
        tree_obj.write_to(&mut tree_buf).unwrap();
        let tree_oid =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &tree_buf)
                .unwrap();
        let entry = TreeEntry {
            name: filename.to_string(),
            value: Some(jj_server_common::backend::TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_oid.as_bytes().to_vec(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
        };
        (blob_oid, content.to_vec(), tree_oid, tree_buf, vec![entry])
    };

    let make_proto_commit =
        |change_byte: u8, parents: Vec<Vec<u8>>, tree_oid: gix::hash::ObjectId, msg: &str| {
            let mut commit = Commit {
                commit_id: Vec::new(),
                change_id: vec![change_byte; CHANGE_ID_LENGTH],
                parent_commit_ids: parents,
                root_tree_id: vec![tree_oid.as_bytes().to_vec()],
                description: format!("{msg}\n"),
                author: Some(Signature {
                    name: "Test".to_string(),
                    email: "test@example.com".to_string(),
                    timestamp: Some(Timestamp {
                        millis_since_epoch: 1_730_000_000_000,
                        tz_offset: 0,
                    }),
                }),
                committer: Some(Signature {
                    name: "Test".to_string(),
                    email: "test@example.com".to_string(),
                    timestamp: Some(Timestamp {
                        millis_since_epoch: 1_730_000_000_000,
                        tz_offset: 0,
                    }),
                }),
                ..Default::default()
            };
            let raw = serialize_proto_commit_to_git(&commit, true).unwrap();
            let oid = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw)
                .unwrap();
            commit.commit_id = oid.as_bytes().to_vec();
            (oid, raw, commit)
        };

    // Build commit graph:
    //   c1 (root) -> c2 (incoming main, with new tree/blob not in local repo)
    //   c1 -> c_side -> c_merge(parents: c2, c_side) (multi-parent fast-forward target)
    //   c1 -> c_local (diverged local-only commit, absent from JJ Server)
    let (b1_oid, b1_bytes, t1_oid, t1_buf, t1_entries) = make_blob_and_tree("a.txt", b"v1\n");
    let (b2_oid, b2_bytes, t2_oid, _t2_buf, t2_entries) = make_blob_and_tree("a.txt", b"v2\n");
    let (bs_oid, bs_bytes, ts_oid, ts_buf, ts_entries) = make_blob_and_tree("side.txt", b"side\n");

    let (c1_oid, c1_raw, c1_commit) =
        make_proto_commit(0x11, vec![ROOT_COMMIT_ID_BYTES.to_vec()], t1_oid, "c1");
    let (c2_oid, _c2_raw, c2_commit) =
        make_proto_commit(0x22, vec![c1_oid.as_bytes().to_vec()], t2_oid, "c2");
    let (c_side_oid, c_side_raw, c_side_commit) =
        make_proto_commit(0x33, vec![c1_oid.as_bytes().to_vec()], ts_oid, "side");
    let (c_merge_oid, _c_merge_raw, c_merge_commit) = make_proto_commit(
        0x44,
        vec![c2_oid.as_bytes().to_vec(), c_side_oid.as_bytes().to_vec()],
        t2_oid,
        "merge",
    );
    let (c_local_oid, c_local_raw, _c_local_commit) = make_proto_commit(
        0x55,
        vec![c1_oid.as_bytes().to_vec()],
        t1_oid,
        "local-diverged",
    );

    let trees = HashMap::from([
        (
            t1_oid.as_bytes().to_vec(),
            MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                tree_id: t1_oid.as_bytes().to_vec(),
                entries: t1_entries,
                next_page_token: String::new(),
            }]),
        ),
        (
            t2_oid.as_bytes().to_vec(),
            MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                tree_id: t2_oid.as_bytes().to_vec(),
                entries: t2_entries,
                next_page_token: String::new(),
            }]),
        ),
        (
            ts_oid.as_bytes().to_vec(),
            MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                tree_id: ts_oid.as_bytes().to_vec(),
                entries: ts_entries,
                next_page_token: String::new(),
            }]),
        ),
    ]);
    let files = HashMap::from([
        (b1_oid.as_bytes().to_vec(), b1_bytes.clone()),
        (b2_oid.as_bytes().to_vec(), b2_bytes),
        (bs_oid.as_bytes().to_vec(), bs_bytes.clone()),
    ]);
    let commits = HashMap::from([
        (c1_oid.as_bytes().to_vec(), c1_commit),
        (c2_oid.as_bytes().to_vec(), c2_commit),
        (c_side_oid.as_bytes().to_vec(), c_side_commit),
        (c_merge_oid.as_bytes().to_vec(), c_merge_commit),
    ]);

    let spawn_export_server = |bookmarks: HashMap<String, Vec<u8>>, head_ids: Vec<Vec<u8>>| {
        let commits = commits.clone();
        let trees = trees.clone();
        let files = files.clone();
        async move {
            let read_tree_calls = Arc::new(AtomicUsize::new(0));
            let read_file_calls = Arc::new(AtomicUsize::new(0));
            let backend = ValidationMockBackendService {
                commits,
                trees,
                files,
                chunked_files: HashMap::new(),
                symlinks: HashMap::new(),
                read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
                read_tree_calls: Arc::clone(&read_tree_calls),
                read_file_calls: Arc::clone(&read_file_calls),
            };
            let local_bookmarks = bookmarks
                .into_iter()
                .map(|(name, cid)| {
                    (
                        name,
                        RefTarget {
                            removes: Vec::new(),
                            adds: vec![RefTargetTerm { commit_id: cid }],
                        },
                    )
                })
                .collect();
            let op_store = MockOpStoreService {
                initial_view: jj_server_common::op_store::View {
                    head_ids,
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks,
                    remote_bookmarks: HashMap::new(),
                },
                published_view: Arc::new(std::sync::Mutex::new(None)),
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async move {
                Some((listener.accept().await.map(|(stream, _)| stream), listener))
            });
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(OpStoreServiceServer::new(op_store))
                    .add_service(
                        jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                            backend,
                        ),
                    )
                    .serve_with_incoming(incoming),
            );
            (url, read_tree_calls, read_file_calls)
        }
    };

    let dir = tempfile::tempdir().unwrap();

    // Case 1: Existing bare repo has a diverged `main` (`c_local`), a rewound `rewind` (`c_side`
    // in `commit_map`, incoming `c1`), a blob-backed ref, a missing-object ref, a symbolic ref,
    // and one valid fast-forward branch `ff-ok` (`c1 -> c2`). Without `--force`, preflight must
    // reject all non-ff branches BEFORE any `ReadTree`/`ReadFile` RPC or loose object write.
    let diverged_dst = dir.path().join("diverged_preflight.git");
    let diverged_repo = gix::init_bare(&diverged_dst).unwrap();
    diverged_repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &b1_bytes)
        .unwrap();
    diverged_repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &t1_buf)
        .unwrap();
    diverged_repo
        .objects
        .write_buf(gix::objs::Kind::Commit, &c1_raw)
        .unwrap();
    diverged_repo
        .objects
        .write_buf(gix::objs::Kind::Commit, &c_local_raw)
        .unwrap();
    diverged_repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &bs_bytes)
        .unwrap();
    diverged_repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &ts_buf)
        .unwrap();
    diverged_repo
        .objects
        .write_buf(gix::objs::Kind::Commit, &c_side_raw)
        .unwrap();
    let missing_oid =
        gix::hash::ObjectId::from_hex(b"deadbeefdeadbeefdeadbeefdeadbeefdeadbeef").unwrap();
    let main_ref = git_branch_ref_name("main").unwrap();
    write_test_git_refs(
        &diverged_repo,
        vec![
            (main_ref.clone(), gix::refs::Target::Object(c_local_oid)),
            (
                git_branch_ref_name("ff-ok").unwrap(),
                gix::refs::Target::Object(c1_oid),
            ),
            (
                git_branch_ref_name("rewind").unwrap(),
                gix::refs::Target::Object(c_side_oid),
            ),
            (
                git_branch_ref_name("blob-ref").unwrap(),
                gix::refs::Target::Object(b1_oid),
            ),
            (
                git_branch_ref_name("missing-ref").unwrap(),
                gix::refs::Target::Object(missing_oid),
            ),
            (
                git_branch_ref_name("sym-ref").unwrap(),
                gix::refs::Target::Symbolic(main_ref),
            ),
        ],
    )
    .unwrap();
    let objects_before = snapshot_object_files(&diverged_dst.join("objects"));

    let (url, read_tree_calls, read_file_calls) = spawn_export_server(
        HashMap::from([
            ("main".to_string(), c2_oid.as_bytes().to_vec()),
            ("ff-ok".to_string(), c2_oid.as_bytes().to_vec()),
            ("rewind".to_string(), c1_oid.as_bytes().to_vec()),
            ("blob-ref".to_string(), c2_oid.as_bytes().to_vec()),
            ("missing-ref".to_string(), c2_oid.as_bytes().to_vec()),
            ("sym-ref".to_string(), c2_oid.as_bytes().to_vec()),
        ]),
        vec![c_merge_oid.as_bytes().to_vec()],
    )
    .await;

    let err = GitExporter::new(GitExportOptions {
        git_dir: diverged_dst.clone(),
        server_url: url.clone(),
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect_err("non-fast-forward export without --force must fail in preflight");
    let msg = err.to_string();
    for expected in [
        "refs/heads/main",
        &c_local_oid.to_string(),
        &c2_oid.to_string(),
        "refs/heads/rewind",
        &c_side_oid.to_string(),
        "refs/heads/blob-ref",
        "non-commit",
        "refs/heads/missing-ref",
        "missing object",
        "refs/heads/sym-ref",
        "symbolic ref",
        "--force",
    ] {
        assert!(
            msg.contains(expected),
            "expected {expected:?} in preflight error:\n{msg}"
        );
    }
    assert!(
        !msg.contains("refs/heads/ff-ok"),
        "valid fast-forward branch must not be reported as non-ff:\n{msg}"
    );
    assert_eq!(
        read_tree_calls.load(Ordering::SeqCst),
        0,
        "preflight failure must occur before any ReadTree RPC"
    );
    assert_eq!(
        read_file_calls.load(Ordering::SeqCst),
        0,
        "preflight failure must occur before any ReadFile RPC"
    );
    assert_eq!(
        snapshot_object_files(&diverged_dst.join("objects")),
        objects_before,
        "preflight failure must write 0 new objects into .git/objects/"
    );
    assert_eq!(
        diverged_repo
            .find_reference("refs/heads/main")
            .unwrap()
            .id(),
        c_local_oid
    );
    assert_eq!(
        diverged_repo
            .find_reference("refs/heads/ff-ok")
            .unwrap()
            .id(),
        c1_oid
    );

    // Case 2: Re-running the same diverged export WITH `force: true` bypasses preflight, fetches
    // trees/blobs, and updates every branch.
    let forced_report = GitExporter::new(GitExportOptions {
        git_dir: diverged_dst.clone(),
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: true,
    })
    .run()
    .await
    .expect("forced export must overwrite diverged branches");
    assert_eq!(forced_report.bookmarks_exported, 6);
    assert!(read_tree_calls.load(Ordering::SeqCst) > 0);
    assert!(read_file_calls.load(Ordering::SeqCst) > 0);
    for (ref_name, expected_oid) in [
        ("refs/heads/main", c2_oid),
        ("refs/heads/ff-ok", c2_oid),
        ("refs/heads/rewind", c1_oid),
        ("refs/heads/blob-ref", c2_oid),
        ("refs/heads/missing-ref", c2_oid),
        ("refs/heads/sym-ref", c2_oid),
    ] {
        assert_eq!(
            diverged_repo
                .find_reference(ref_name)
                .unwrap()
                .detach()
                .target,
            gix::refs::Target::Object(expected_oid),
            "forced export must update {ref_name} directly to {expected_oid}"
        );
    }

    // Case 3: Valid fast-forwards without `--force` (linear `c1 -> c2`, multi-parent merge
    // `c_side -> c_merge` via second parent, and unchanged no-op `c1 -> c1`) pass preflight and
    // export cleanly.
    let ff_dst = dir.path().join("valid_ff.git");
    let ff_repo = gix::init_bare(&ff_dst).unwrap();
    ff_repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &b1_bytes)
        .unwrap();
    ff_repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &t1_buf)
        .unwrap();
    ff_repo
        .objects
        .write_buf(gix::objs::Kind::Commit, &c1_raw)
        .unwrap();
    ff_repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &bs_bytes)
        .unwrap();
    ff_repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &ts_buf)
        .unwrap();
    ff_repo
        .objects
        .write_buf(gix::objs::Kind::Commit, &c_side_raw)
        .unwrap();
    write_test_git_refs(
        &ff_repo,
        vec![
            (
                git_branch_ref_name("linear").unwrap(),
                gix::refs::Target::Object(c1_oid),
            ),
            (
                git_branch_ref_name("via-merge").unwrap(),
                gix::refs::Target::Object(c_side_oid),
            ),
            (
                git_branch_ref_name("unchanged").unwrap(),
                gix::refs::Target::Object(c1_oid),
            ),
        ],
    )
    .unwrap();
    let (ff_url, ff_tree_calls, ff_file_calls) = spawn_export_server(
        HashMap::from([
            ("linear".to_string(), c2_oid.as_bytes().to_vec()),
            ("via-merge".to_string(), c_merge_oid.as_bytes().to_vec()),
            ("unchanged".to_string(), c1_oid.as_bytes().to_vec()),
            ("brand-new".to_string(), c2_oid.as_bytes().to_vec()),
        ]),
        vec![c_merge_oid.as_bytes().to_vec()],
    )
    .await;
    let ff_report = GitExporter::new(GitExportOptions {
        git_dir: ff_dst,
        server_url: ff_url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("valid linear, merge-ancestor, unchanged, and new branch updates must pass preflight");
    assert_eq!(ff_report.bookmarks_exported, 4);
    assert!(ff_tree_calls.load(Ordering::SeqCst) > 0);
    assert!(ff_file_calls.load(Ordering::SeqCst) > 0);
    assert_eq!(
        ff_repo.find_reference("refs/heads/linear").unwrap().id(),
        c2_oid
    );
    assert_eq!(
        ff_repo.find_reference("refs/heads/via-merge").unwrap().id(),
        c_merge_oid
    );
    assert_eq!(
        ff_repo.find_reference("refs/heads/unchanged").unwrap().id(),
        c1_oid
    );
    assert_eq!(
        ff_repo.find_reference("refs/heads/brand-new").unwrap().id(),
        c2_oid
    );
}

#[tokio::test]
async fn export_rechecks_checked_out_branch_conflict_before_writing_refs() {
    use jj_server_common::backend::{
        ReadCommitResponse, ReadFileResponse, ReadSymlinkResponse, ReadTreeResponse,
        RegisterProjectRequest, RegisterProjectResponse, RegisterRepositoryResponse,
        WriteCommitResponse, WriteFileResponse, WriteSymlinkResponse, WriteTreeResponse,
    };

    struct CheckoutDuringDownloadBackend {
        commits: HashMap<Vec<u8>, Commit>,
        trees: HashMap<Vec<u8>, Vec<TreeEntry>>,
        files: HashMap<Vec<u8>, Vec<u8>>,
        head_file_to_checkout: std::path::PathBuf,
        triggered: Arc<AtomicBool>,
    }

    #[tonic::async_trait]
    impl jj_server_common::backend::backend_service_server::BackendService
        for CheckoutDuringDownloadBackend
    {
        type ReadFileStream =
            futures::stream::Iter<std::vec::IntoIter<Result<ReadFileResponse, Status>>>;

        async fn register_project(
            &self,
            _request: Request<RegisterProjectRequest>,
        ) -> Result<Response<RegisterProjectResponse>, Status> {
            Err(Status::unimplemented("register_project"))
        }

        async fn register_repository(
            &self,
            _request: Request<RegisterRepositoryRequest>,
        ) -> Result<Response<RegisterRepositoryResponse>, Status> {
            Err(Status::unimplemented("register_repository"))
        }

        async fn delete_repository(
            &self,
            _request: Request<jj_server_common::backend::DeleteRepositoryRequest>,
        ) -> Result<Response<jj_server_common::backend::DeleteRepositoryResponse>, Status> {
            Err(Status::unimplemented("delete_repository"))
        }

        async fn read_commit(
            &self,
            request: Request<ReadCommitRequest>,
        ) -> Result<Response<ReadCommitResponse>, Status> {
            let cid = request.into_inner().commit_id;
            let commit = self
                .commits
                .get(&cid)
                .cloned()
                .ok_or_else(|| Status::not_found("missing commit"))?;
            Ok(Response::new(ReadCommitResponse {
                commit: Some(commit),
            }))
        }

        async fn write_commit(
            &self,
            _request: Request<WriteCommitRequest>,
        ) -> Result<Response<WriteCommitResponse>, Status> {
            Err(Status::unimplemented("write_commit"))
        }

        async fn list_commits(
            &self,
            _request: Request<jj_server_common::backend::ListCommitsRequest>,
        ) -> Result<Response<jj_server_common::backend::ListCommitsResponse>, Status> {
            Err(Status::unimplemented("list_commits"))
        }

        async fn resolve_commit_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveCommitPrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveCommitPrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_commit_prefix"))
        }

        async fn resolve_change_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveChangePrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveChangePrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_change_prefix"))
        }

        async fn read_tree(
            &self,
            request: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            // Simulate a concurrent `git checkout main` occurring during object download.
            if !self.triggered.swap(true, Ordering::SeqCst) {
                fs::write(&self.head_file_to_checkout, "ref: refs/heads/main\n").unwrap();
            }
            let tid = request.into_inner().tree_id;
            let entries = self
                .trees
                .get(&tid)
                .cloned()
                .ok_or_else(|| Status::not_found("missing tree"))?;
            Ok(Response::new(ReadTreeResponse {
                tree_id: tid,
                entries,
                next_page_token: String::new(),
            }))
        }

        async fn write_tree(
            &self,
            _request: Request<WriteTreeRequest>,
        ) -> Result<Response<WriteTreeResponse>, Status> {
            Err(Status::unimplemented("write_tree"))
        }

        async fn read_file(
            &self,
            request: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            let fid = request.into_inner().file_id;
            let bytes = self
                .files
                .get(&fid)
                .cloned()
                .ok_or_else(|| Status::not_found("missing file"))?;
            Ok(Response::new(futures::stream::iter(vec![Ok(
                ReadFileResponse { chunk: bytes },
            )])))
        }

        async fn write_file(
            &self,
            _request: Request<WriteFileRequest>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file"))
        }

        async fn write_file_stream(
            &self,
            _request: Request<tonic::Streaming<WriteFileChunk>>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file_stream"))
        }

        async fn read_symlink(
            &self,
            _request: Request<ReadSymlinkRequest>,
        ) -> Result<Response<ReadSymlinkResponse>, Status> {
            Err(Status::unimplemented("read_symlink"))
        }

        async fn write_symlink(
            &self,
            _request: Request<WriteSymlinkRequest>,
        ) -> Result<Response<WriteSymlinkResponse>, Status> {
            Err(Status::unimplemented("write_symlink"))
        }

        async fn write_files(
            &self,
            _request: tonic::Request<jj_server_common::backend::WriteFilesRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::WriteFilesResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn batch_write(
            &self,
            _request: tonic::Request<jj_server_common::backend::BatchWriteRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::BatchWriteResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let dst = dir.path().join("concurrent_checkout");
    let repo = gix::init(&dst).unwrap();

    let b1 = b"v1\n".to_vec();
    let b1_oid = repo.objects.write_buf(gix::objs::Kind::Blob, &b1).unwrap();
    let t1_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "file.txt".into(),
            oid: b1_oid,
        }],
    };
    let mut t1_buf = Vec::new();
    t1_obj.write_to(&mut t1_buf).unwrap();
    let t1_oid = repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &t1_buf)
        .unwrap();

    let mut c1 = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x11; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![t1_oid.as_bytes().to_vec()],
        description: "c1\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let c1_raw = serialize_proto_commit_to_git(&c1, true).unwrap();
    let c1_oid = repo
        .objects
        .write_buf(gix::objs::Kind::Commit, &c1_raw)
        .unwrap();
    c1.commit_id = c1_oid.as_bytes().to_vec();

    // Point `refs/heads/main` at `c1`, and detach `HEAD` so the initial preflight passes.
    write_test_git_refs(
        &repo,
        vec![(
            git_branch_ref_name("main").unwrap(),
            gix::refs::Target::Object(c1_oid),
        )],
    )
    .unwrap();
    fs::write(dst.join(".git/HEAD"), format!("{c1_oid}\n")).unwrap();

    let b2 = b"v2\n".to_vec();
    let b2_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &b2).unwrap();
    let t2_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "file.txt".into(),
            oid: b2_oid,
        }],
    };
    let mut t2_buf = Vec::new();
    t2_obj.write_to(&mut t2_buf).unwrap();
    let t2_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &t2_buf).unwrap();
    let mut c2 = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x22; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![c1_oid.as_bytes().to_vec()],
        root_tree_id: vec![t2_oid.as_bytes().to_vec()],
        description: "c2\n".to_string(),
        author: c1.author.clone(),
        committer: c1.committer.clone(),
        ..Default::default()
    };
    let c2_raw = serialize_proto_commit_to_git(&c2, true).unwrap();
    let c2_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &c2_raw).unwrap();
    c2.commit_id = c2_oid.as_bytes().to_vec();

    let triggered = Arc::new(AtomicBool::new(false));
    let backend = CheckoutDuringDownloadBackend {
        commits: HashMap::from([
            (c1_oid.as_bytes().to_vec(), c1),
            (c2_oid.as_bytes().to_vec(), c2),
        ]),
        trees: HashMap::from([(
            t2_oid.as_bytes().to_vec(),
            vec![TreeEntry {
                name: "file.txt".to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: b2_oid.as_bytes().to_vec(),
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
            }],
        )]),
        files: HashMap::from([(b2_oid.as_bytes().to_vec(), b2)]),
        head_file_to_checkout: dst.join(".git/HEAD"),
        triggered: Arc::clone(&triggered),
    };
    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View {
            head_ids: vec![c2_oid.as_bytes().to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::from([(
                "main".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: c2_oid.as_bytes().to_vec(),
                    }],
                },
            )]),
            remote_bookmarks: HashMap::new(),
        },
        published_view: Arc::new(std::sync::Mutex::new(None)),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let err = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: false,
        force: false,
    })
    .run()
    .await
    .expect_err(
        "concurrent checkout of exported branch during download must fail before ref write",
    );

    assert!(triggered.load(Ordering::SeqCst));
    let msg = err.to_string();
    assert!(
        msg.contains("checked-out branch") && msg.contains("main"),
        "unexpected error: {msg}"
    );
    // `refs/heads/main` must NOT have been updated to `c2`.
    let reopened = gix::open_opts(&dst, gix::open::Options::isolated()).unwrap();
    assert_eq!(
        reopened.find_reference("refs/heads/main").unwrap().id(),
        c1_oid
    );
}

#[tokio::test]
async fn export_skips_existing_commits_trees_and_blobs_on_incremental_export() {
    use std::sync::atomic::AtomicUsize;

    let make_blob = |content: &[u8]| {
        let oid =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, content).unwrap();
        (oid, content.to_vec())
    };
    let make_tree = |entries: Vec<(
        &str,
        gix::objs::tree::EntryKind,
        gix::hash::ObjectId,
        tree_value::Value,
    )>| {
        let mut gix_entries: Vec<gix::objs::tree::Entry> = entries
            .iter()
            .map(|(name, kind, oid, _)| gix::objs::tree::Entry {
                mode: (*kind).into(),
                filename: (*name).into(),
                oid: *oid,
            })
            .collect();
        gix_entries.sort_unstable();
        let tree_obj = gix::objs::Tree {
            entries: gix_entries,
        };
        let mut buf = Vec::new();
        tree_obj.write_to(&mut buf).unwrap();
        let tree_oid =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &buf).unwrap();
        let proto_entries: Vec<TreeEntry> = entries
            .into_iter()
            .map(|(name, _, _, val)| TreeEntry {
                name: name.to_string(),
                value: Some(TreeValue { value: Some(val) }),
            })
            .collect();
        let behavior = MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
            tree_id: tree_oid.as_bytes().to_vec(),
            entries: proto_entries,
            next_page_token: String::new(),
        }]);
        (tree_oid, buf, behavior)
    };
    let make_commit =
        |change_byte: u8, parents: Vec<Vec<u8>>, tree_oid: gix::hash::ObjectId, msg: &str| {
            let mut commit = Commit {
                commit_id: Vec::new(),
                change_id: vec![change_byte; CHANGE_ID_LENGTH],
                parent_commit_ids: parents,
                root_tree_id: vec![tree_oid.as_bytes().to_vec()],
                description: format!("{msg}\n"),
                author: Some(Signature {
                    name: "Test".to_string(),
                    email: "test@example.com".to_string(),
                    timestamp: Some(Timestamp {
                        millis_since_epoch: 1_730_000_000_000 + i64::from(change_byte) * 1_000,
                        tz_offset: 0,
                    }),
                }),
                committer: Some(Signature {
                    name: "Test".to_string(),
                    email: "test@example.com".to_string(),
                    timestamp: Some(Timestamp {
                        millis_since_epoch: 1_730_000_000_000 + i64::from(change_byte) * 1_000,
                        tz_offset: 0,
                    }),
                }),
                ..Default::default()
            };
            let raw = serialize_proto_commit_to_git(&commit, true).unwrap();
            let oid = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &raw)
                .unwrap();
            commit.commit_id = oid.as_bytes().to_vec();
            (oid, commit)
        };

    let (b_unchanged_oid, b_unchanged) = make_blob(b"unchanged subtree file\n");
    let (b_v1_oid, b_v1) = make_blob(b"root v1\n");
    let (b_v2_oid, b_v2) = make_blob(b"root v2\n");
    let (b_v3_oid, b_v3) = make_blob(b"root v3\n");

    let (t_sub_oid, _t_sub_buf, t_sub_behavior) = make_tree(vec![(
        "nested.txt",
        gix::objs::tree::EntryKind::Blob,
        b_unchanged_oid,
        tree_value::Value::File(File {
            id: b_unchanged_oid.as_bytes().to_vec(),
            executable: false,
            copy_id: Vec::new(),
            size_bytes: None,
        }),
    )]);
    let (t1_oid, _t1_buf, t1_behavior) = make_tree(vec![
        (
            "root.txt",
            gix::objs::tree::EntryKind::Blob,
            b_v1_oid,
            tree_value::Value::File(File {
                id: b_v1_oid.as_bytes().to_vec(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            }),
        ),
        (
            "unchanged_dir",
            gix::objs::tree::EntryKind::Tree,
            t_sub_oid,
            tree_value::Value::TreeId(t_sub_oid.as_bytes().to_vec()),
        ),
    ]);
    let (t2_oid, _t2_buf, t2_behavior) = make_tree(vec![
        (
            "root.txt",
            gix::objs::tree::EntryKind::Blob,
            b_v2_oid,
            tree_value::Value::File(File {
                id: b_v2_oid.as_bytes().to_vec(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            }),
        ),
        (
            "unchanged_dir",
            gix::objs::tree::EntryKind::Tree,
            t_sub_oid,
            tree_value::Value::TreeId(t_sub_oid.as_bytes().to_vec()),
        ),
    ]);
    let (t3_oid, _t3_buf, t3_behavior) = make_tree(vec![
        (
            "root.txt",
            gix::objs::tree::EntryKind::Blob,
            b_v3_oid,
            tree_value::Value::File(File {
                id: b_v3_oid.as_bytes().to_vec(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            }),
        ),
        (
            "unchanged_dir",
            gix::objs::tree::EntryKind::Tree,
            t_sub_oid,
            tree_value::Value::TreeId(t_sub_oid.as_bytes().to_vec()),
        ),
    ]);

    let (c1_oid, c1_commit) = make_commit(1, vec![ROOT_COMMIT_ID_BYTES.to_vec()], t1_oid, "c1");
    let (c2_oid, c2_commit) = make_commit(2, vec![c1_oid.as_bytes().to_vec()], t2_oid, "c2");
    let (c3_oid, c3_commit) = make_commit(3, vec![c2_oid.as_bytes().to_vec()], t3_oid, "c3");

    let all_commits = HashMap::from([
        (c1_oid.as_bytes().to_vec(), c1_commit),
        (c2_oid.as_bytes().to_vec(), c2_commit),
        (c3_oid.as_bytes().to_vec(), c3_commit),
    ]);
    let all_trees = HashMap::from([
        (t_sub_oid.as_bytes().to_vec(), t_sub_behavior),
        (t1_oid.as_bytes().to_vec(), t1_behavior),
        (t2_oid.as_bytes().to_vec(), t2_behavior),
        (t3_oid.as_bytes().to_vec(), t3_behavior),
    ]);
    let all_files = HashMap::from([
        (b_unchanged_oid.as_bytes().to_vec(), b_unchanged),
        (b_v1_oid.as_bytes().to_vec(), b_v1),
        (b_v2_oid.as_bytes().to_vec(), b_v2),
        (b_v3_oid.as_bytes().to_vec(), b_v3),
    ]);

    let spawn_server = |bookmarks: HashMap<String, Vec<u8>>, head_ids: Vec<Vec<u8>>| {
        let commits = all_commits.clone();
        let trees = all_trees.clone();
        let files = all_files.clone();
        async move {
            let read_commit_calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
            let read_tree_calls = Arc::new(AtomicUsize::new(0));
            let read_file_calls = Arc::new(AtomicUsize::new(0));
            let backend = ValidationMockBackendService {
                commits,
                trees,
                files,
                chunked_files: HashMap::new(),
                symlinks: HashMap::new(),
                read_commit_calls: Arc::clone(&read_commit_calls),
                read_tree_calls: Arc::clone(&read_tree_calls),
                read_file_calls: Arc::clone(&read_file_calls),
            };
            let local_bookmarks = bookmarks
                .into_iter()
                .map(|(name, cid)| {
                    (
                        name,
                        RefTarget {
                            removes: Vec::new(),
                            adds: vec![RefTargetTerm { commit_id: cid }],
                        },
                    )
                })
                .collect();
            let op_store = MockOpStoreService {
                initial_view: jj_server_common::op_store::View {
                    head_ids,
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks,
                    remote_bookmarks: HashMap::new(),
                },
                published_view: Arc::new(std::sync::Mutex::new(None)),
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async move {
                Some((listener.accept().await.map(|(stream, _)| stream), listener))
            });
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(OpStoreServiceServer::new(op_store))
                    .add_service(
                        jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                            backend,
                        ),
                    )
                    .serve_with_incoming(incoming),
            );
            (url, read_commit_calls, read_tree_calls, read_file_calls)
        }
    };

    let dir = tempfile::tempdir().unwrap();
    let dst = dir.path().join("incremental.git");

    // Run 1: initial export fetches c1, t1 + t_sub, and both blobs.
    let (url1, rc1, rt1, rf1) = spawn_server(
        HashMap::from([("main".to_string(), c1_oid.as_bytes().to_vec())]),
        vec![c1_oid.as_bytes().to_vec()],
    )
    .await;
    let r1 = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url1,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("initial export must succeed");
    assert_eq!(r1.commits_exported, 1);
    assert_eq!(rc1.lock().unwrap().get(c1_oid.as_bytes()), Some(&1));
    assert_eq!(rt1.load(Ordering::SeqCst), 2);
    assert_eq!(rf1.load(Ordering::SeqCst), 2);

    // Run 2: repeated identical export into existing target repo issues 0 ReadCommit/ReadTree/ReadFile RPCs.
    let (url2, rc2, rt2, rf2) = spawn_server(
        HashMap::from([("main".to_string(), c1_oid.as_bytes().to_vec())]),
        vec![c1_oid.as_bytes().to_vec()],
    )
    .await;
    let r2 = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url2,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("repeat export into existing repo must succeed");
    assert_eq!(r2.commits_exported, 0);
    assert_eq!(r2.trees_exported, 0);
    assert_eq!(r2.blobs_exported, 0);
    assert_eq!(r2.bookmarks_exported, 1);
    assert!(
        rc2.lock().unwrap().is_empty(),
        "repeat export must issue 0 ReadCommit RPCs"
    );
    assert_eq!(
        rt2.load(Ordering::SeqCst),
        0,
        "repeat export must issue 0 ReadTree RPCs"
    );
    assert_eq!(
        rf2.load(Ordering::SeqCst),
        0,
        "repeat export must issue 0 ReadFile RPCs"
    );

    // Run 3: incremental export advancing main c1 -> c2 skips c1, t_sub, and b_unchanged.
    let (url3, rc3, rt3, rf3) = spawn_server(
        HashMap::from([("main".to_string(), c2_oid.as_bytes().to_vec())]),
        vec![c2_oid.as_bytes().to_vec()],
    )
    .await;
    let r3 = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url3,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("incremental fast-forward export must succeed");
    assert_eq!(r3.commits_exported, 1);
    assert_eq!(rc3.lock().unwrap().get(c2_oid.as_bytes()), Some(&1));
    assert_eq!(
        rc3.lock().unwrap().get(c1_oid.as_bytes()),
        None,
        "already-present parent c1 must not trigger ReadCommit"
    );
    assert_eq!(
        rt3.load(Ordering::SeqCst),
        1,
        "only changed root tree t2 must trigger ReadTree (unchanged subtree t_sub skipped)"
    );
    assert_eq!(
        rf3.load(Ordering::SeqCst),
        1,
        "only changed file b_v2 must trigger ReadFile (unchanged blob skipped)"
    );

    // Run 4: multi-hop fast-forward across local ODB (`older: c1 -> c3` while `c2` is already in
    // ODB and not in `commit_map`) passes preflight, and rewind (`main: c2 -> c1` where both
    // commits are already in local ODB) is rejected in preflight with 0 RPCs.
    {
        let repo = gix::open_opts(&dst, gix::open::Options::isolated()).unwrap();
        write_test_git_refs(
            &repo,
            vec![(
                git_branch_ref_name("older").unwrap(),
                gix::refs::Target::Object(c1_oid),
            )],
        )
        .unwrap();
    }
    let (url4_rewind, rc4r, rt4r, rf4r) = spawn_server(
        HashMap::from([("main".to_string(), c1_oid.as_bytes().to_vec())]),
        vec![c2_oid.as_bytes().to_vec()],
    )
    .await;
    let rewind_err = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url4_rewind,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect_err("rewind between two already-local commits must be rejected without --force");
    assert!(
        rewind_err.to_string().contains("non-fast-forward"),
        "unexpected rewind error: {rewind_err}"
    );
    assert!(rc4r.lock().unwrap().is_empty());
    assert_eq!(rt4r.load(Ordering::SeqCst), 0);
    assert_eq!(rf4r.load(Ordering::SeqCst), 0);

    let (url4_ff, rc4, rt4, rf4) = spawn_server(
        HashMap::from([
            ("main".to_string(), c3_oid.as_bytes().to_vec()),
            ("older".to_string(), c3_oid.as_bytes().to_vec()),
        ]),
        vec![c3_oid.as_bytes().to_vec()],
    )
    .await;
    let r4 = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url4_ff,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("multi-hop fast-forward across local ODB boundary must succeed");
    assert_eq!(r4.commits_exported, 1);
    assert_eq!(rc4.lock().unwrap().len(), 1);
    assert_eq!(rc4.lock().unwrap().get(c3_oid.as_bytes()), Some(&1));
    assert_eq!(rt4.load(Ordering::SeqCst), 1);
    assert_eq!(rf4.load(Ordering::SeqCst), 1);
    let reopened = gix::open_opts(&dst, gix::open::Options::isolated()).unwrap();
    assert_eq!(
        reopened.find_reference("refs/heads/older").unwrap().id(),
        c3_oid
    );
    assert_eq!(
        reopened.find_reference("refs/heads/main").unwrap().id(),
        c3_oid
    );

    // Run 5: wrong-kind object at a tree OID fails closed without `ReadTree`, and
    // `refs/replace/<missing_tree_oid>` is ignored so `ReadTree` still fetches the real tree.
    let edge_dir = dir.path().join("tree_odb_edge.git");
    let edge_repo = gix::init_bare(&edge_dir).unwrap();
    write_crafted_loose_object(&edge_dir, t_sub_oid, "blob", b"not a tree");
    let edge_ts = edge_repo.into_sync();
    let (url5, _rc5, rt5, rf5) = spawn_server(HashMap::new(), Vec::new()).await;
    let mut edge_client = connect_backend_client(url5).await.unwrap();
    let mut edge_state = ExportTreeState::default();
    let wrong_kind_tree_err = export_tree_recursive(
        &edge_ts,
        &mut edge_client,
        "repo",
        t_sub_oid.as_bytes(),
        &mut edge_state,
    )
    .await
    .expect_err("wrong-kind ODB object at tree OID must fail closed without ReadTree");
    assert!(
        wrong_kind_tree_err.to_string().contains("expected tree"),
        "unexpected error: {wrong_kind_tree_err}"
    );
    assert_eq!(rt5.load(Ordering::SeqCst), 0);
    assert_eq!(rf5.load(Ordering::SeqCst), 0);

    let rep_dir = dir.path().join("tree_replace.git");
    let rep_repo = gix::init_bare(&rep_dir).unwrap();
    let decoy_tree_oid = rep_repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &[])
        .unwrap();
    let rep_ref_path = rep_dir.join("refs/replace").join(t_sub_oid.to_string());
    fs::create_dir_all(rep_ref_path.parent().unwrap()).unwrap();
    fs::write(&rep_ref_path, format!("{decoy_tree_oid}\n")).unwrap();
    let rep_cfg_path = rep_dir.join("config");
    let mut rep_cfg = fs::read_to_string(&rep_cfg_path).unwrap();
    // In gix 0.85.0 (`open/repository.rs`), `core.useReplaceRefs = false` loads `refs/replace/*`
    // into the ODB replacement map; verify below that a default handle actually sees the
    // replacement so this test cannot become vacuous across gix upgrades.
    rep_cfg.push_str("\n[core]\n\tuseReplaceRefs = false\n");
    fs::write(&rep_cfg_path, rep_cfg).unwrap();
    drop(rep_repo);
    let rep_ts =
        gix::ThreadSafeRepository::open_opts(&rep_dir, gix::open::Options::isolated()).unwrap();
    {
        use gix::prelude::Header as _;
        let mut check_repo = rep_ts.to_thread_local();
        assert!(
            check_repo.objects.try_header(&t_sub_oid).unwrap().is_some(),
            "test precondition: default handle must resolve refs/replace/<missing_tree_oid>"
        );
        check_repo.objects.ignore_replacements = true;
        assert!(
            check_repo.objects.try_header(&t_sub_oid).unwrap().is_none(),
            "test precondition: t_sub_oid must be physically absent before export"
        );
    }
    let mut rep_state = ExportTreeState::default();
    export_tree_recursive(
        &rep_ts,
        &mut edge_client,
        "repo",
        t_sub_oid.as_bytes(),
        &mut rep_state,
    )
    .await
    .expect("refs/replace/<missing_tree_oid> must not bypass ReadTree");
    assert_eq!(rt5.load(Ordering::SeqCst), 1);
    assert_eq!(rf5.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn export_disables_commit_or_tree_skip_for_promisor_shallow_and_alternates_repos() {
    use std::sync::atomic::AtomicUsize;

    let b0 = b"base blob\n".to_vec();
    let b0_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &b0).unwrap();
    let t0_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "base.txt".into(),
            oid: b0_oid,
        }],
    };
    let mut t0_buf = Vec::new();
    t0_obj.write_to(&mut t0_buf).unwrap();
    let t0_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &t0_buf).unwrap();
    let t0_entries = vec![TreeEntry {
        name: "base.txt".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: b0_oid.as_bytes().to_vec(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    }];

    let b1 = b"child blob\n".to_vec();
    let b1_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &b1).unwrap();
    let t1_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "child.txt".into(),
            oid: b1_oid,
        }],
    };
    let mut t1_buf = Vec::new();
    t1_obj.write_to(&mut t1_buf).unwrap();
    let t1_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &t1_buf).unwrap();
    let t1_entries = vec![TreeEntry {
        name: "child.txt".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: b1_oid.as_bytes().to_vec(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    }];

    let mut c0 = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x10; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![t0_oid.as_bytes().to_vec()],
        description: "c0\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let c0_raw = serialize_proto_commit_to_git(&c0, true).unwrap();
    let c0_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &c0_raw).unwrap();
    c0.commit_id = c0_oid.as_bytes().to_vec();

    let mut c1 = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x20; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![c0_oid.as_bytes().to_vec()],
        root_tree_id: vec![t1_oid.as_bytes().to_vec()],
        description: "c1\n".to_string(),
        author: c0.author.clone(),
        committer: c0.committer.clone(),
        ..Default::default()
    };
    let c1_raw = serialize_proto_commit_to_git(&c1, true).unwrap();
    let c1_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &c1_raw).unwrap();
    c1.commit_id = c1_oid.as_bytes().to_vec();

    let spawn_server = || {
        let commits = HashMap::from([
            (c0_oid.as_bytes().to_vec(), c0.clone()),
            (c1_oid.as_bytes().to_vec(), c1.clone()),
        ]);
        let trees = HashMap::from([
            (
                t0_oid.as_bytes().to_vec(),
                MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                    tree_id: t0_oid.as_bytes().to_vec(),
                    entries: t0_entries.clone(),
                    next_page_token: String::new(),
                }]),
            ),
            (
                t1_oid.as_bytes().to_vec(),
                MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                    tree_id: t1_oid.as_bytes().to_vec(),
                    entries: t1_entries.clone(),
                    next_page_token: String::new(),
                }]),
            ),
        ]);
        let files = HashMap::from([
            (b0_oid.as_bytes().to_vec(), b0.clone()),
            (b1_oid.as_bytes().to_vec(), b1.clone()),
        ]);
        async move {
            let read_commit_calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
            let read_tree_calls = Arc::new(AtomicUsize::new(0));
            let read_file_calls = Arc::new(AtomicUsize::new(0));
            let backend = ValidationMockBackendService {
                commits,
                trees,
                files,
                chunked_files: HashMap::new(),
                symlinks: HashMap::new(),
                read_commit_calls: Arc::clone(&read_commit_calls),
                read_tree_calls: Arc::clone(&read_tree_calls),
                read_file_calls: Arc::clone(&read_file_calls),
            };
            let op_store = MockOpStoreService {
                initial_view: jj_server_common::op_store::View {
                    head_ids: vec![c1_oid.as_bytes().to_vec()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::from([(
                        "main".to_string(),
                        RefTarget {
                            removes: Vec::new(),
                            adds: vec![RefTargetTerm {
                                commit_id: c1_oid.as_bytes().to_vec(),
                            }],
                        },
                    )]),
                    remote_bookmarks: HashMap::new(),
                },
                published_view: Arc::new(std::sync::Mutex::new(None)),
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async move {
                Some((listener.accept().await.map(|(stream, _)| stream), listener))
            });
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(OpStoreServiceServer::new(op_store))
                    .add_service(
                        jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                            backend,
                        ),
                    )
                    .serve_with_incoming(incoming),
            );
            (url, read_commit_calls, read_tree_calls, read_file_calls)
        }
    };

    let seed_full_repo = |path: &Path| {
        let r = gix::init_bare(path).unwrap();
        r.objects.write_buf(gix::objs::Kind::Blob, &b0).unwrap();
        r.objects.write_buf(gix::objs::Kind::Tree, &t0_buf).unwrap();
        r.objects
            .write_buf(gix::objs::Kind::Commit, &c0_raw)
            .unwrap();
        r.objects.write_buf(gix::objs::Kind::Blob, &b1).unwrap();
        r.objects.write_buf(gix::objs::Kind::Tree, &t1_buf).unwrap();
        r.objects
            .write_buf(gix::objs::Kind::Commit, &c1_raw)
            .unwrap();
        write_test_git_refs(
            &r,
            vec![(
                git_branch_ref_name("main").unwrap(),
                gix::refs::Target::Object(c1_oid),
            )],
        )
        .unwrap();
    };

    let dir = tempfile::tempdir().unwrap();

    // Case 1: `[remote "origin"] promisor = true` disables commit and tree skipping.
    let promisor_cfg_dir = dir.path().join("promisor_cfg.git");
    seed_full_repo(&promisor_cfg_dir);
    let mut cfg = fs::read_to_string(promisor_cfg_dir.join("config")).unwrap();
    cfg.push_str(
        "\n[remote \"origin\"]\n\turl = https://example.com/repo.git\n\tpromisor = true\n",
    );
    fs::write(promisor_cfg_dir.join("config"), cfg).unwrap();
    let (url, rc, rt, _rf) = spawn_server().await;
    GitExporter::new(GitExportOptions {
        git_dir: promisor_cfg_dir,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("promisor config repo export must succeed");
    assert_eq!(
        rc.lock().unwrap().len(),
        2,
        "must fetch commits on promisor repo"
    );
    assert_eq!(
        rt.load(Ordering::SeqCst),
        2,
        "must walk trees on promisor repo"
    );

    // Case 2: `objects/pack/*.promisor` disables commit and tree skipping.
    let promisor_pack_dir = dir.path().join("promisor_pack.git");
    seed_full_repo(&promisor_pack_dir);
    let pack_dir = promisor_pack_dir.join("objects/pack");
    fs::create_dir_all(&pack_dir).unwrap();
    fs::write(
        pack_dir.join("pack-0000000000000000000000000000000000000000.promisor"),
        b"",
    )
    .unwrap();
    let (url, rc, rt, _rf) = spawn_server().await;
    GitExporter::new(GitExportOptions {
        git_dir: promisor_pack_dir,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("promisor pack repo export must succeed");
    assert_eq!(
        rc.lock().unwrap().len(),
        2,
        "must fetch commits when *.promisor exists"
    );
    assert_eq!(
        rt.load(Ordering::SeqCst),
        2,
        "must walk trees when *.promisor exists"
    );

    // Case 3: shallow repo (`shallow` file present, `c0` missing) disables commit skipping and
    // backfills `c0` + `t0` + `b0`, while still reusing already-present `t1`.
    let shallow_dir = dir.path().join("shallow.git");
    {
        let r = gix::init_bare(&shallow_dir).unwrap();
        r.objects.write_buf(gix::objs::Kind::Blob, &b1).unwrap();
        r.objects.write_buf(gix::objs::Kind::Tree, &t1_buf).unwrap();
        r.objects
            .write_buf(gix::objs::Kind::Commit, &c1_raw)
            .unwrap();
        write_test_git_refs(
            &r,
            vec![(
                git_branch_ref_name("main").unwrap(),
                gix::refs::Target::Object(c1_oid),
            )],
        )
        .unwrap();
        fs::write(shallow_dir.join("shallow"), format!("{c1_oid}\n")).unwrap();
    }
    let (url, rc, rt, rf) = spawn_server().await;
    GitExporter::new(GitExportOptions {
        git_dir: shallow_dir.clone(),
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("shallow repo export must succeed");
    assert_eq!(
        rc.lock().unwrap().len(),
        2,
        "shallow repo must fetch c1 and missing ancestor c0"
    );
    assert_eq!(
        rt.load(Ordering::SeqCst),
        1,
        "shallow repo must fetch missing t0 and skip existing t1"
    );
    assert_eq!(
        rf.load(Ordering::SeqCst),
        1,
        "shallow repo must fetch missing b0 and skip existing b1"
    );
    let shallow_reopened = gix::open_opts(&shallow_dir, gix::open::Options::isolated()).unwrap();
    assert!(shallow_reopened.find_commit(c0_oid).is_ok());

    // Case 4: `objects/info/alternates` disables commit and tree skipping.
    let alt_source_dir = dir.path().join("alt_source.git");
    seed_full_repo(&alt_source_dir);
    let alt_target_dir = dir.path().join("alt_target.git");
    {
        let r = gix::init_bare(&alt_target_dir).unwrap();
        let alt_info = alt_target_dir.join("objects/info");
        fs::create_dir_all(&alt_info).unwrap();
        fs::write(
            alt_info.join("alternates"),
            format!("{}\n", alt_source_dir.join("objects").display()),
        )
        .unwrap();
        write_test_git_refs(
            &r,
            vec![(
                git_branch_ref_name("main").unwrap(),
                gix::refs::Target::Object(c1_oid),
            )],
        )
        .unwrap();
    }
    let (url, rc, rt, _rf) = spawn_server().await;
    GitExporter::new(GitExportOptions {
        git_dir: alt_target_dir,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("alternates repo export must succeed");
    assert_eq!(
        rc.lock().unwrap().len(),
        2,
        "alternates repo must not skip commits"
    );
    assert_eq!(
        rt.load(Ordering::SeqCst),
        2,
        "alternates repo must not skip trees"
    );

    // Case 5: `extensions.partialclone = origin` disables commit and tree skipping.
    let partial_ext_dir = dir.path().join("partial_ext.git");
    seed_full_repo(&partial_ext_dir);
    let mut ext_cfg = fs::read_to_string(partial_ext_dir.join("config"))
        .unwrap()
        .replace("repositoryformatversion = 0", "repositoryformatversion = 1");
    ext_cfg.push_str("\n[extensions]\n\tpartialclone = origin\n");
    fs::write(partial_ext_dir.join("config"), ext_cfg).unwrap();
    let (url, rc, rt, _rf) = spawn_server().await;
    GitExporter::new(GitExportOptions {
        git_dir: partial_ext_dir,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("extensions.partialclone repo export must succeed");
    assert_eq!(
        rc.lock().unwrap().len(),
        2,
        "extensions.partialclone repo must not skip commits"
    );
    assert_eq!(
        rt.load(Ordering::SeqCst),
        2,
        "extensions.partialclone repo must not skip trees"
    );
}

#[tokio::test]
async fn export_heals_existing_local_commit_missing_jj_trees() {
    use std::sync::atomic::AtomicUsize;

    let b1 = b"side one\n".to_vec();
    let b1_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &b1).unwrap();
    let t1_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "a.txt".into(),
            oid: b1_oid,
        }],
    };
    let mut t1_buf = Vec::new();
    t1_obj.write_to(&mut t1_buf).unwrap();
    let t1_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &t1_buf).unwrap();

    let b2 = b"side two\n".to_vec();
    let b2_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &b2).unwrap();
    let t2_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "a.txt".into(),
            oid: b2_oid,
        }],
    };
    let mut t2_buf = Vec::new();
    t2_obj.write_to(&mut t2_buf).unwrap();
    let t2_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &t2_buf).unwrap();

    let mut c_conf = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x77; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![
            t1_oid.as_bytes().to_vec(),
            EMPTY_TREE_ID_BYTES.to_vec(),
            t2_oid.as_bytes().to_vec(),
        ],
        description: "conflicted commit\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let c_conf_raw = serialize_proto_commit_to_git(&c_conf, true).unwrap();
    let c_conf_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &c_conf_raw)
            .unwrap();
    c_conf.commit_id = c_conf_oid.as_bytes().to_vec();

    // Plant `c_conf`, `t1`, `b1`, and empty tree into the target repo, deliberately omitting
    // `t2` / `b2` (as if `git gc` or `git fetch` did not retain unreferenced `jj:trees` terms).
    let dir = tempfile::tempdir().unwrap();
    let dst = dir.path().join("heal_jj_trees.git");
    {
        let r = gix::init_bare(&dst).unwrap();
        r.objects.write_buf(gix::objs::Kind::Blob, &b1).unwrap();
        r.objects.write_buf(gix::objs::Kind::Tree, &t1_buf).unwrap();
        r.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
        r.objects
            .write_buf(gix::objs::Kind::Commit, &c_conf_raw)
            .unwrap();
        write_test_git_refs(
            &r,
            vec![(
                git_branch_ref_name("main").unwrap(),
                gix::refs::Target::Object(c_conf_oid),
            )],
        )
        .unwrap();
    }

    let read_commit_calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
    let read_tree_calls = Arc::new(AtomicUsize::new(0));
    let read_file_calls = Arc::new(AtomicUsize::new(0));
    let backend = ValidationMockBackendService {
        commits: HashMap::from([(c_conf_oid.as_bytes().to_vec(), c_conf)]),
        trees: HashMap::from([
            (
                t1_oid.as_bytes().to_vec(),
                MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                    tree_id: t1_oid.as_bytes().to_vec(),
                    entries: vec![TreeEntry {
                        name: "a.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: b1_oid.as_bytes().to_vec(),
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    }],
                    next_page_token: String::new(),
                }]),
            ),
            (
                t2_oid.as_bytes().to_vec(),
                MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                    tree_id: t2_oid.as_bytes().to_vec(),
                    entries: vec![TreeEntry {
                        name: "a.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: b2_oid.as_bytes().to_vec(),
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    }],
                    next_page_token: String::new(),
                }]),
            ),
        ]),
        files: HashMap::from([
            (b1_oid.as_bytes().to_vec(), b1),
            (b2_oid.as_bytes().to_vec(), b2),
        ]),
        chunked_files: HashMap::new(),
        symlinks: HashMap::new(),
        read_commit_calls: Arc::clone(&read_commit_calls),
        read_tree_calls: Arc::clone(&read_tree_calls),
        read_file_calls: Arc::clone(&read_file_calls),
    };
    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View {
            head_ids: vec![c_conf_oid.as_bytes().to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::from([(
                "main".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: c_conf_oid.as_bytes().to_vec(),
                    }],
                },
            )]),
            remote_bookmarks: HashMap::new(),
        },
        published_view: Arc::new(std::sync::Mutex::new(None)),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    // First export detects missing `t2` in `jj:trees`, fetches `c_conf` and ONLY `t2` + `b2`.
    let report = GitExporter::new(GitExportOptions {
        git_dir: dst.clone(),
        server_url: url.clone(),
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("export must heal missing jj:trees term");
    assert_eq!(report.commits_exported, 1);
    assert_eq!(
        read_commit_calls.lock().unwrap().get(c_conf_oid.as_bytes()),
        Some(&1)
    );
    assert_eq!(
        read_tree_calls.load(Ordering::SeqCst),
        1,
        "must fetch only missing t2"
    );
    assert_eq!(
        read_file_calls.load(Ordering::SeqCst),
        1,
        "must fetch only missing b2"
    );

    let reopened = gix::open_opts(&dst, gix::open::Options::isolated()).unwrap();
    assert!(reopened.find_object(t2_oid).is_ok());
    assert!(reopened.find_object(b2_oid).is_ok());

    // Second export now sees all `jj:trees` present locally and issues 0 RPCs.
    read_commit_calls.lock().unwrap().clear();
    read_tree_calls.store(0, Ordering::SeqCst);
    read_file_calls.store(0, Ordering::SeqCst);
    let report2 = GitExporter::new(GitExportOptions {
        git_dir: dst,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("subsequent export after healing must succeed");
    assert_eq!(report2.commits_exported, 0);
    assert!(read_commit_calls.lock().unwrap().is_empty());
    assert_eq!(read_tree_calls.load(Ordering::SeqCst), 0);
    assert_eq!(read_file_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn export_prunes_healed_local_ancestor_from_leaf_heads() {
    use std::sync::atomic::AtomicUsize;

    let b1 = b"side one\n".to_vec();
    let b1_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &b1).unwrap();
    let t1_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "a.txt".into(),
            oid: b1_oid,
        }],
    };
    let mut t1_buf = Vec::new();
    t1_obj.write_to(&mut t1_buf).unwrap();
    let t1_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &t1_buf).unwrap();

    let b2 = b"side two\n".to_vec();
    let b2_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &b2).unwrap();
    let t2_obj = gix::objs::Tree {
        entries: vec![gix::objs::tree::Entry {
            mode: gix::objs::tree::EntryKind::Blob.into(),
            filename: "a.txt".into(),
            oid: b2_oid,
        }],
    };
    let mut t2_buf = Vec::new();
    t2_obj.write_to(&mut t2_buf).unwrap();
    let t2_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &t2_buf).unwrap();

    // `commit_a` has a NEWER committer timestamp than its child `commit_b`, and is missing `t2`
    // locally so `commit_a` enters `commit_map` for healing while `commit_b` stays in
    // `existing_odb_commits`. If `commit_a` leaked into `leaf_heads`, fallback `main` would
    // wrongly select `commit_a` instead of `commit_b`, and bookmarked `main -> commit_b` would
    // falsely report `unbookmarked_heads_count == 1`.
    let mut commit_a = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x81; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![
            t1_oid.as_bytes().to_vec(),
            EMPTY_TREE_ID_BYTES.to_vec(),
            t2_oid.as_bytes().to_vec(),
        ],
        description: "ancestor A (missing jj:trees locally, newer timestamp)\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_500_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_500_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let a_raw = serialize_proto_commit_to_git(&commit_a, true).unwrap();
    let a_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &a_raw).unwrap();
    commit_a.commit_id = a_oid.as_bytes().to_vec();

    let mut commit_b = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x82; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![a_oid.as_bytes().to_vec()],
        root_tree_id: vec![t1_oid.as_bytes().to_vec()],
        description: "descendant B (complete locally, older timestamp)\n".to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };
    let b_raw = serialize_proto_commit_to_git(&commit_b, true).unwrap();
    let b_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Commit, &b_raw).unwrap();
    commit_b.commit_id = b_oid.as_bytes().to_vec();

    let seed_repo = |path: &Path| {
        let r = gix::init_bare(path).unwrap();
        r.objects.write_buf(gix::objs::Kind::Blob, &b1).unwrap();
        r.objects.write_buf(gix::objs::Kind::Tree, &t1_buf).unwrap();
        r.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
        r.objects
            .write_buf(gix::objs::Kind::Commit, &a_raw)
            .unwrap();
        r.objects
            .write_buf(gix::objs::Kind::Commit, &b_raw)
            .unwrap();
    };

    let spawn_server = |local_bookmarks: HashMap<String, RefTarget>| {
        let commits = HashMap::from([
            (a_oid.as_bytes().to_vec(), commit_a.clone()),
            (b_oid.as_bytes().to_vec(), commit_b.clone()),
        ]);
        let trees = HashMap::from([
            (
                t1_oid.as_bytes().to_vec(),
                MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                    tree_id: t1_oid.as_bytes().to_vec(),
                    entries: vec![TreeEntry {
                        name: "a.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: b1_oid.as_bytes().to_vec(),
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    }],
                    next_page_token: String::new(),
                }]),
            ),
            (
                t2_oid.as_bytes().to_vec(),
                MockTreeBehavior::Pages(vec![jj_server_common::backend::ReadTreeResponse {
                    tree_id: t2_oid.as_bytes().to_vec(),
                    entries: vec![TreeEntry {
                        name: "a.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: b2_oid.as_bytes().to_vec(),
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    }],
                    next_page_token: String::new(),
                }]),
            ),
        ]);
        let files = HashMap::from([
            (b1_oid.as_bytes().to_vec(), b1.clone()),
            (b2_oid.as_bytes().to_vec(), b2.clone()),
        ]);
        async move {
            let backend = ValidationMockBackendService {
                commits,
                trees,
                files,
                chunked_files: HashMap::new(),
                symlinks: HashMap::new(),
                read_commit_calls: Arc::new(std::sync::Mutex::new(HashMap::new())),
                read_tree_calls: Arc::new(AtomicUsize::new(0)),
                read_file_calls: Arc::new(AtomicUsize::new(0)),
            };
            let op_store = MockOpStoreService {
                initial_view: jj_server_common::op_store::View {
                    head_ids: vec![a_oid.as_bytes().to_vec(), b_oid.as_bytes().to_vec()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks,
                    remote_bookmarks: HashMap::new(),
                },
                published_view: Arc::new(std::sync::Mutex::new(None)),
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let incoming = futures::stream::unfold(listener, |listener| async move {
                Some((listener.accept().await.map(|(stream, _)| stream), listener))
            });
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(OpStoreServiceServer::new(op_store))
                    .add_service(
                        jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                            backend,
                        ),
                    )
                    .serve_with_incoming(incoming),
            );
            url
        }
    };

    let dir = tempfile::tempdir().unwrap();

    // Case 1: With `main -> B`, healed ancestor `A` is pruned from `leaf_heads` so
    // `unbookmarked_heads_count == 0`.
    let bookmarked_dst = dir.path().join("bookmarked.git");
    seed_repo(&bookmarked_dst);
    let url1 = spawn_server(HashMap::from([(
        "main".to_string(),
        RefTarget {
            removes: Vec::new(),
            adds: vec![RefTargetTerm {
                commit_id: b_oid.as_bytes().to_vec(),
            }],
        },
    )]))
    .await;
    let r1 = GitExporter::new(GitExportOptions {
        git_dir: bookmarked_dst.clone(),
        server_url: url1,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("bookmarked export with healed local ancestor must succeed");
    assert_eq!(r1.unbookmarked_heads_count, 0);
    assert_eq!(r1.commits_exported, 1, "only ancestor A healed");
    let reopened1 = gix::open_opts(&bookmarked_dst, gix::open::Options::isolated()).unwrap();
    assert!(reopened1.find_object(t2_oid).is_ok());

    // Case 2: With zero bookmarks, fallback `main` must select `B` (not newer ancestor `A`).
    let fallback_dst = dir.path().join("fallback.git");
    seed_repo(&fallback_dst);
    let url2 = spawn_server(HashMap::new()).await;
    let r2 = GitExporter::new(GitExportOptions {
        git_dir: fallback_dst.clone(),
        server_url: url2,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("unbookmarked export with healed local ancestor must succeed");
    assert_eq!(r2.unbookmarked_heads_count, 0);
    assert_eq!(r2.bookmarks_exported, 1);
    let reopened2 = gix::open_opts(&fallback_dst, gix::open::Options::isolated()).unwrap();
    assert_eq!(
        reopened2.find_reference("refs/heads/main").unwrap().id(),
        b_oid,
        "fallback main must select leaf descendant B, not healed ancestor A"
    );
}

#[test]
fn serialize_proto_commit_to_git_matches_jj_server_backend_canonical_bytes() {
    let commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x3a; CHANGE_ID_LENGTH],
        parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![
            vec![0x11; TREE_ID_LENGTH],
            vec![0x22; TREE_ID_LENGTH],
            vec![0x33; TREE_ID_LENGTH],
        ],
        conflict_labels: vec!["left".to_string(), "base".to_string(), "right".to_string()],
        description: "deduplicated canonical commit\n".to_string(),
        author: Some(Signature {
            name: "Alice".to_string(),
            email: "alice@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: -420,
            }),
        }),
        committer: Some(Signature {
            name: String::new(),
            email: "bot@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_100_000,
                tz_offset: 330,
            }),
        }),
        secure_sig: Some(jj_server_common::backend::SecureSig {
            data: Vec::new(),
            sig: b"-----BEGIN SSH SIGNATURE-----\nfake\n-----END SSH SIGNATURE-----\n".to_vec(),
        }),
        ..Default::default()
    };

    let sig_bytes = commit.secure_sig.as_ref().map(|s| s.sig.as_slice());
    let via_bridge = serialize_proto_commit_to_git(&commit, true).unwrap();
    let via_codec =
        crate::backend::codec::canonical_git_commit_bytes(&commit, sig_bytes, true).unwrap();
    assert_eq!(via_bridge, via_codec);

    let without_change_id = serialize_proto_commit_to_git(&commit, false).unwrap();
    let parsed =
        gix::objs::CommitRef::from_bytes(&without_change_id, gix::hash::Kind::Sha1).unwrap();
    assert!(parsed.extra_headers().find("change-id").is_none());
    assert!(parsed.extra_headers().find("jj:trees").is_some());
    assert!(parsed.extra_headers().find("jj:conflict-labels").is_some());
    assert!(parsed.extra_headers().find("gpgsig").is_some());
}
