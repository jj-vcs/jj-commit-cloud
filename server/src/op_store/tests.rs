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

use tonic::{Code, Request};

use super::*;

fn make_service_with_store() -> (Arc<CompositeStore>, JjServerOpStoreService) {
    let store = Arc::new(CompositeStore::in_memory());
    let svc = JjServerOpStoreService::new(store.clone());
    (store, svc)
}

#[tokio::test]
async fn test_op_store_validates_identifiers_digests_views_and_operations() {
    let (store, svc) = make_service_with_store();
    store
        .register_repo_in_project("op-repo", Some("op-proj"), None)
        .await
        .unwrap();

    // Malformed identifiers and digest lengths return INVALID_ARGUMENT.
    let bad_id = svc
        .get_op_heads(Request::new(GetOpHeadsRequest {
            repo_id: "../bad".to_string(),
        }))
        .await
        .unwrap_err();
    assert_eq!(bad_id.code(), Code::InvalidArgument);

    let bad_op_len = svc
        .read_operation(Request::new(ReadOperationRequest {
            repo_id: "op-repo".to_string(),
            operation_id: vec![0x01; 4],
        }))
        .await
        .unwrap_err();
    assert_eq!(bad_op_len.code(), Code::InvalidArgument);

    let bad_old_head = svc
        .update_op_heads(Request::new(UpdateOpHeadsRequest {
            repo_id: "op-repo".to_string(),
            old_op_head_ids: vec![vec![0x01; 3]],
            new_op_head_id: vec![0x11; jj_server_common::OPERATION_ID_LENGTH],
        }))
        .await
        .unwrap_err();
    assert_eq!(bad_old_head.code(), Code::InvalidArgument);

    // Absent local RefTarget is rejected, while tracked-absent remote bookmark is accepted
    // when the matching local bookmark is present.
    let mut absent_local = HashMap::new();
    absent_local.insert(
        "main".to_string(),
        RefTarget {
            adds: vec![],
            removes: vec![],
        },
    );
    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "op-repo".to_string(),
            view: Some(View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: absent_local,
                remote_bookmarks: HashMap::new(),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let mut present_local = HashMap::new();
    present_local.insert(
        "feat@v1".to_string(),
        RefTarget {
            adds: vec![RefTargetTerm {
                commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            }],
            removes: vec![],
        },
    );
    let mut tracked_absent_remote = HashMap::new();
    tracked_absent_remote.insert(
        "feat@v1@origin".to_string(),
        RemoteRef {
            target: Some(RefTarget {
                adds: vec![],
                removes: vec![],
            }),
            is_tracked: true,
        },
    );
    let view_id = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "op-repo".to_string(),
            view: Some(View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: present_local,
                remote_bookmarks: tracked_absent_remote,
            }),
        }))
        .await
        .expect("tracked-absent remote bookmark with matching local bookmark must succeed")
        .into_inner()
        .view_id;

    // Tracked-absent remote bookmark without a matching local bookmark succeeds
    // (for example, partial restores like `jj op restore --what=repo` or
    // `--what=remote-tracking`).
    let mut tracked_absent_without_local = HashMap::new();
    tracked_absent_without_local.insert(
        "orphan@origin".to_string(),
        RemoteRef {
            target: Some(RefTarget {
                adds: vec![],
                removes: vec![],
            }),
            is_tracked: true,
        },
    );
    svc.write_view(Request::new(WriteViewRequest {
        repo_id: "op-repo".to_string(),
        view: Some(View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: tracked_absent_without_local,
        }),
    }))
    .await
    .expect("tracked-absent remote bookmark without matching local bookmark must succeed");

    // Untracked-absent remote bookmark without a matching local bookmark is rejected.
    let mut untracked_absent_without_local = HashMap::new();
    untracked_absent_without_local.insert(
        "orphan@origin".to_string(),
        RemoteRef {
            target: Some(RefTarget {
                adds: vec![],
                removes: vec![],
            }),
            is_tracked: false,
        },
    );
    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "op-repo".to_string(),
            view: Some(View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: untracked_absent_without_local,
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // Self-canceling RefTarget (`removes: [C], adds: [C]`) simplifies to absent and must be
    // rejected on local bookmarks and untracked remote bookmarks, while accepted on tracked
    // remote bookmarks.
    let canceling_target = RefTarget {
        removes: vec![RefTargetTerm {
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
        }],
        adds: vec![RefTargetTerm {
            commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
        }],
    };
    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "op-repo".to_string(),
            view: Some(View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::from([("main".to_string(), canceling_target.clone())]),
                remote_bookmarks: HashMap::new(),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "op-repo".to_string(),
            view: Some(View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::from([(
                    "feat@origin".to_string(),
                    RemoteRef {
                        target: Some(canceling_target.clone()),
                        is_tracked: false,
                    },
                )]),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    svc.write_view(Request::new(WriteViewRequest {
        repo_id: "op-repo".to_string(),
        view: Some(View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::from([(
                "feat@origin".to_string(),
                RemoteRef {
                    target: Some(canceling_target),
                    is_tracked: true,
                },
            )]),
        }),
    }))
    .await
    .expect("tracked self-canceling remote bookmark must succeed");

    // Empty commit_id term inside RefTarget is rejected.
    let empty_term_err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "op-repo".to_string(),
            view: Some(View {
                head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::from([(
                    "main".to_string(),
                    RefTarget {
                        removes: Vec::new(),
                        adds: vec![RefTargetTerm {
                            commit_id: Vec::new(),
                        }],
                    },
                )]),
                remote_bookmarks: HashMap::new(),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(empty_term_err.code(), Code::InvalidArgument);

    // Malformed remote bookmark keys are rejected.
    for bad_key in ["no-at-sign", "@origin", "main@"] {
        let bad_remote_err = svc
            .write_view(Request::new(WriteViewRequest {
                repo_id: "op-repo".to_string(),
                view: Some(View {
                    head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::new(),
                    remote_bookmarks: HashMap::from([(
                        bad_key.to_string(),
                        RemoteRef {
                            target: Some(RefTarget {
                                removes: Vec::new(),
                                adds: vec![RefTargetTerm {
                                    commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                                }],
                            }),
                            is_tracked: true,
                        },
                    )]),
                }),
            }))
            .await
            .unwrap_err();
        assert_eq!(
            bad_remote_err.code(),
            Code::InvalidArgument,
            "bad remote bookmark key: {bad_key}"
        );
    }

    // Non-empty commit_predecessors with commit_predecessors_set = false is rejected.
    let unset_preds_err = svc
        .write_operation(Request::new(WriteOperationRequest {
            repo_id: "op-repo".to_string(),
            operation: Some(Operation {
                view_id: view_id.clone(),
                parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                metadata: Some(OperationMetadata::default()),
                commit_predecessors: vec![CommitPredecessors {
                    commit_id: vec![0xAA; 20],
                    predecessor_ids: vec![],
                }],
                commit_predecessors_set: false,
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(unset_preds_err.code(), Code::InvalidArgument);

    // Duplicate commit_predecessors.commit_id is rejected.
    let dup_err = svc
        .write_operation(Request::new(WriteOperationRequest {
            repo_id: "op-repo".to_string(),
            operation: Some(Operation {
                view_id,
                parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                metadata: Some(OperationMetadata::default()),
                commit_predecessors: vec![
                    CommitPredecessors {
                        commit_id: vec![0xAA; 20],
                        predecessor_ids: vec![],
                    },
                    CommitPredecessors {
                        commit_id: vec![0xAA; 20],
                        predecessor_ids: vec![],
                    },
                ],
                commit_predecessors_set: true,
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(dup_err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn test_op_store_dependency_checks_reject_missing_commits_parents_and_views() {
    let (store, svc) = make_service_with_store();
    store
        .register_repo_in_project("dep-repo", Some("dep-proj"), None)
        .await
        .unwrap();

    let missing_commit = vec![0xab; jj_server_common::COMMIT_ID_LENGTH];
    let existing_commit = vec![0x11; jj_server_common::COMMIT_ID_LENGTH];
    store
        .put_commit(
            "dep-proj",
            &existing_commit,
            &jj_server_common::backend::Commit {
                commit_id: existing_commit.clone(),
                change_id: vec![0x22; jj_server_common::CHANGE_ID_LENGTH],
                parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                description: "existing\n".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Missing commit in View.head_ids -> FAILED_PRECONDITION.
    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "dep-repo".to_string(),
            view: Some(View {
                head_ids: vec![missing_commit.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Missing commit in View.wc_commit_ids -> FAILED_PRECONDITION.
    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "dep-repo".to_string(),
            view: Some(View {
                head_ids: vec![existing_commit.clone()],
                wc_commit_ids: HashMap::from([("default".to_string(), missing_commit.clone())]),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Missing commit in View.local_bookmarks -> FAILED_PRECONDITION.
    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "dep-repo".to_string(),
            view: Some(View {
                head_ids: vec![existing_commit.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::from([(
                    "main".to_string(),
                    RefTarget {
                        adds: vec![RefTargetTerm {
                            commit_id: missing_commit.clone(),
                        }],
                        removes: Vec::new(),
                    },
                )]),
                remote_bookmarks: HashMap::new(),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Missing commit in View.remote_bookmarks -> FAILED_PRECONDITION.
    let err = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "dep-repo".to_string(),
            view: Some(View {
                head_ids: vec![existing_commit.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::from([(
                    "main@origin".to_string(),
                    RemoteRef {
                        target: Some(RefTarget {
                            adds: vec![RefTargetTerm {
                                commit_id: missing_commit.clone(),
                            }],
                            removes: Vec::new(),
                        }),
                        is_tracked: true,
                    },
                )]),
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Valid view with existing_commit succeeds.
    let valid_view = View {
        head_ids: vec![existing_commit.clone()],
        wc_commit_ids: HashMap::from([("default".to_string(), existing_commit.clone())]),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let valid_view_id = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "dep-repo".to_string(),
            view: Some(valid_view.clone()),
        }))
        .await
        .unwrap()
        .into_inner()
        .view_id;

    // WriteOperation with missing view_id -> FAILED_PRECONDITION.
    let err = svc
        .write_operation(Request::new(WriteOperationRequest {
            repo_id: "dep-repo".to_string(),
            operation: Some(Operation {
                view_id: vec![0x99; jj_server_common::VIEW_ID_LENGTH],
                parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                metadata: Some(OperationMetadata::default()),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // WriteOperation with missing parent operation -> FAILED_PRECONDITION.
    let err = svc
        .write_operation(Request::new(WriteOperationRequest {
            repo_id: "dep-repo".to_string(),
            operation: Some(Operation {
                view_id: valid_view_id.clone(),
                parents: vec![vec![0x88; jj_server_common::OPERATION_ID_LENGTH]],
                metadata: Some(OperationMetadata::default()),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // WriteOperation with missing commit in commit_predecessors (key or predecessor) -> FAILED_PRECONDITION.
    for bad_preds in [
        vec![CommitPredecessors {
            commit_id: missing_commit.clone(),
            predecessor_ids: Vec::new(),
        }],
        vec![CommitPredecessors {
            commit_id: existing_commit.clone(),
            predecessor_ids: vec![missing_commit.clone()],
        }],
    ] {
        let err = svc
            .write_operation(Request::new(WriteOperationRequest {
                repo_id: "dep-repo".to_string(),
                operation: Some(Operation {
                    view_id: valid_view_id.clone(),
                    parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                    metadata: Some(OperationMetadata::default()),
                    commit_predecessors: bad_preds,
                    commit_predecessors_set: true,
                }),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
    }

    // PublishOperation enforces both view commits and operation parents/predecessors.
    let err = svc
        .publish_operation(Request::new(PublishOperationRequest {
            repo_id: "dep-repo".to_string(),
            view: Some(View {
                head_ids: vec![missing_commit.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            }),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                metadata: Some(OperationMetadata::default()),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
            old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    let err = svc
        .publish_operation(Request::new(PublishOperationRequest {
            repo_id: "dep-repo".to_string(),
            view: Some(valid_view),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![vec![0x77; jj_server_common::OPERATION_ID_LENGTH]],
                metadata: Some(OperationMetadata::default()),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
            old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn test_publish_operation_superseded_retry_does_not_resurrect_old_head() {
    let mem_store = Arc::new(CompositeStore::in_memory());
    let dir = tempfile::tempdir().unwrap();
    let sqlite_store = Arc::new(CompositeStore::new(
        Arc::new(crate::store::SqliteMetadataStore::open(&dir.path().join("pub.db")).unwrap()),
        Arc::new(crate::store::MemoryBlobStore::new()),
    ));

    for store in [mem_store, sqlite_store] {
        store
            .register_repo_in_project("pub-repo", Some("pub-proj"), None)
            .await
            .unwrap();
        let svc = JjServerOpStoreService::new(store);
        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let root_view = View {
            head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::new(),
        };

        let req1 = PublishOperationRequest {
            repo_id: "pub-repo".to_string(),
            view: Some(root_view.clone()),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![root_op.clone()],
                metadata: Some(OperationMetadata {
                    description: "op1".to_string(),
                    ..Default::default()
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
            old_op_head_ids: vec![root_op.clone()],
        };
        let resp1 = svc
            .publish_operation(Request::new(req1.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp1.current_op_head_ids, vec![resp1.operation_id.clone()]);

        // Advance op1 -> op2.
        let req2 = PublishOperationRequest {
            repo_id: "pub-repo".to_string(),
            view: Some(root_view),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![resp1.operation_id.clone()],
                metadata: Some(OperationMetadata {
                    description: "op2".to_string(),
                    ..Default::default()
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
            old_op_head_ids: vec![resp1.operation_id.clone()],
        };
        let resp2 = svc
            .publish_operation(Request::new(req2.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp2.current_op_head_ids, vec![resp2.operation_id.clone()]);

        // Retrying superseded PublishOperation(op1, old=[root]) must NOT resurrect op1.
        let retry1 = svc
            .publish_operation(Request::new(req1))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(retry1.operation_id, resp1.operation_id);
        assert_eq!(
            retry1.current_op_head_ids,
            vec![resp2.operation_id.clone()],
            "superseded PublishOperation retry must not resurrect op1"
        );

        // Retrying still-active PublishOperation(op2, old=[op1]) is also idempotent.
        let retry2 = svc
            .publish_operation(Request::new(req2))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(retry2.current_op_head_ids, vec![resp2.operation_id.clone()]);

        let live_heads = svc
            .get_op_heads(Request::new(GetOpHeadsRequest {
                repo_id: "pub-repo".to_string(),
            }))
            .await
            .unwrap()
            .into_inner()
            .op_head_ids;
        assert_eq!(live_heads, vec![resp2.operation_id]);
    }
}

#[tokio::test]
async fn test_write_view_and_publish_operation_store_the_same_canonical_view() {
    let (store, svc) = make_service_with_store();
    for repo_id in ["view-repo", "publish-repo"] {
        store
            .register_repo_in_project(repo_id, Some("heads-proj"), None)
            .await
            .unwrap();
    }
    let c1 = vec![0x31; jj_server_common::COMMIT_ID_LENGTH];
    let c2 = vec![0x32; jj_server_common::COMMIT_ID_LENGTH];
    for (cid, change_byte) in [(&c1, 0x41), (&c2, 0x42)] {
        store
            .put_commit(
                "heads-proj",
                cid,
                &jj_server_common::backend::Commit {
                    commit_id: cid.clone(),
                    change_id: vec![change_byte; jj_server_common::CHANGE_ID_LENGTH],
                    parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                    root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                    description: format!("commit {change_byte}\n"),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    let view_with_heads = |head_ids: Vec<Vec<u8>>| View {
        head_ids,
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };

    // The same heads, in a different order and with duplicates, through each RPC in its own
    // repository, so neither write sees the other's stored view.
    let written = svc
        .write_view(Request::new(WriteViewRequest {
            repo_id: "view-repo".to_string(),
            view: Some(view_with_heads(vec![c2.clone(), c1.clone(), c2.clone()])),
        }))
        .await
        .unwrap()
        .into_inner();
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let published = svc
        .publish_operation(Request::new(PublishOperationRequest {
            repo_id: "publish-repo".to_string(),
            view: Some(view_with_heads(vec![c1.clone(), c2.clone(), c1.clone()])),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![root_op.clone()],
                metadata: Some(OperationMetadata {
                    description: "publish".to_string(),
                    ..Default::default()
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
            old_op_head_ids: vec![root_op],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(written.view_id, published.view_id);

    let mut stored = Vec::new();
    for repo_id in ["view-repo", "publish-repo"] {
        let view = svc
            .read_view(Request::new(ReadViewRequest {
                repo_id: repo_id.to_string(),
                view_id: written.view_id.clone(),
            }))
            .await
            .unwrap()
            .into_inner()
            .view
            .unwrap_or_else(|| panic!("{repo_id}: view was just written"));
        assert_eq!(view.head_ids, vec![c1.clone(), c2.clone()], "{repo_id}");
        stored.push(view);
    }
    assert_eq!(stored[0], stored[1]);
}

#[tokio::test]
async fn test_resolve_operation_prefix_rpc_outcomes_and_validation() {
    let (store, svc) = make_service_with_store();
    store
        .register_repo_in_project("op-prefix-repo", Some("op-prefix-proj"), None)
        .await
        .unwrap();

    let make_op = |desc: &str| Operation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata {
            description: desc.to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let mut op_a = vec![0x00; jj_server_common::OPERATION_ID_LENGTH];
    op_a[0] = 0xab;
    op_a[1] = 0x10;
    let mut op_b = vec![0x00; jj_server_common::OPERATION_ID_LENGTH];
    op_b[0] = 0xab;
    op_b[1] = 0x20;
    store
        .put_operation("op-prefix-repo", &op_a, &make_op("op-a"))
        .await
        .unwrap();
    store
        .put_operation("op-prefix-repo", &op_b, &make_op("op-b"))
        .await
        .unwrap();

    // NO_MATCH
    let no_match = svc
        .resolve_operation_prefix(Request::new(ResolveOperationPrefixRequest {
            repo_id: "op-prefix-repo".to_string(),
            hex_prefix: "ff00".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        no_match.status,
        PrefixResolutionStatus::PrefixResolutionNoMatch as i32
    );
    assert!(no_match.matched_operation_id.is_empty());

    // SINGLE_MATCH (including odd-length uppercase prefix)
    let single = svc
        .resolve_operation_prefix(Request::new(ResolveOperationPrefixRequest {
            repo_id: "op-prefix-repo".to_string(),
            hex_prefix: "AB1".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        single.status,
        PrefixResolutionStatus::PrefixResolutionSingleMatch as i32
    );
    assert_eq!(single.matched_operation_id, op_a);

    // AMBIGUOUS_MATCH
    let ambiguous = svc
        .resolve_operation_prefix(Request::new(ResolveOperationPrefixRequest {
            repo_id: "op-prefix-repo".to_string(),
            hex_prefix: "ab".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        ambiguous.status,
        PrefixResolutionStatus::PrefixResolutionAmbiguousMatch as i32
    );
    assert!(ambiguous.matched_operation_id.is_empty());

    // Virtual root operation match without a persisted root row
    let root_match = svc
        .resolve_operation_prefix(Request::new(ResolveOperationPrefixRequest {
            repo_id: "op-prefix-repo".to_string(),
            hex_prefix: "0000".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        root_match.status,
        PrefixResolutionStatus::PrefixResolutionSingleMatch as i32
    );
    assert_eq!(
        root_match.matched_operation_id,
        jj_server_common::ROOT_OPERATION_ID_BYTES
    );

    // Malformed hex -> INVALID_ARGUMENT
    let bad_hex = svc
        .resolve_operation_prefix(Request::new(ResolveOperationPrefixRequest {
            repo_id: "op-prefix-repo".to_string(),
            hex_prefix: "not-hex!".to_string(),
        }))
        .await
        .unwrap_err();
    assert_eq!(bad_hex.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn test_update_op_heads_rejects_root_operation_id_as_new_head() {
    let (store, svc) = make_service_with_store();
    store
        .register_repo_in_project("root-guard-repo", Some("root-guard-proj"), None)
        .await
        .unwrap();

    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();

    // Reject virtual ROOT_OPERATION_ID before any non-root operation exists,
    // both on empty and root-parented updates.
    for old_heads in [Vec::new(), vec![root_op.clone()]] {
        let err = svc
            .update_op_heads(Request::new(UpdateOpHeadsRequest {
                repo_id: "root-guard-repo".to_string(),
                old_op_head_ids: old_heads,
                new_op_head_id: root_op.clone(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }
    let initial_heads = svc
        .get_op_heads(Request::new(GetOpHeadsRequest {
            repo_id: "root-guard-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner()
        .op_head_ids;
    assert_eq!(initial_heads, vec![root_op.clone()]);

    let op_id = svc
        .write_operation(Request::new(WriteOperationRequest {
            repo_id: "root-guard-repo".to_string(),
            operation: Some(Operation {
                view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
                parents: vec![root_op.clone()],
                metadata: Some(OperationMetadata {
                    description: "initial op".to_string(),
                    ..Default::default()
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            }),
        }))
        .await
        .unwrap()
        .into_inner()
        .operation_id;
    let heads = svc
        .update_op_heads(Request::new(UpdateOpHeadsRequest {
            repo_id: "root-guard-repo".to_string(),
            old_op_head_ids: vec![root_op.clone()],
            new_op_head_id: op_id.clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .current_op_head_ids;
    assert_eq!(heads, vec![op_id.clone()]);

    // Rewinding to ROOT_OPERATION_ID or resurrecting it alongside existing heads must fail.
    for old_heads in [vec![op_id.clone()], Vec::new()] {
        let err = svc
            .update_op_heads(Request::new(UpdateOpHeadsRequest {
                repo_id: "root-guard-repo".to_string(),
                old_op_head_ids: old_heads,
                new_op_head_id: root_op.clone(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    let live_heads = svc
        .get_op_heads(Request::new(GetOpHeadsRequest {
            repo_id: "root-guard-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner()
        .op_head_ids;
    assert_eq!(live_heads, vec![op_id]);
}

#[tokio::test]
async fn test_op_store_reconcile_kill_switch_and_pure_get_op_heads() {
    async fn seed_divergent_via_service(
        store: &CompositeStore,
        svc: &JjServerOpStoreService,
        repo_id: &str,
        c1_byte: u8,
        c2_byte: u8,
    ) -> (Vec<u8>, Vec<u8>) {
        store.register_repo(repo_id, None).await.unwrap();
        let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
        let c1 = vec![c1_byte; jj_server_common::COMMIT_ID_LENGTH];
        let c2 = vec![c2_byte; jj_server_common::COMMIT_ID_LENGTH];
        for (cid, change_byte) in [(&c1, c1_byte), (&c2, c2_byte)] {
            store
                .put_commit(
                    repo_id,
                    cid,
                    &jj_server_common::backend::Commit {
                        commit_id: cid.clone(),
                        change_id: vec![change_byte; jj_server_common::CHANGE_ID_LENGTH],
                        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                        description: format!("commit {change_byte}\n"),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }

        let op_a = svc
            .publish_operation(Request::new(PublishOperationRequest {
                repo_id: repo_id.to_string(),
                view: Some(View {
                    head_ids: vec![c1.clone()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::new(),
                    remote_bookmarks: HashMap::new(),
                }),
                operation: Some(Operation {
                    view_id: Vec::new(),
                    parents: vec![root_op.clone()],
                    metadata: Some(OperationMetadata {
                        description: "branch a".to_string(),
                        ..Default::default()
                    }),
                    commit_predecessors: vec![CommitPredecessors {
                        commit_id: c1,
                        predecessor_ids: Vec::new(),
                    }],
                    commit_predecessors_set: true,
                }),
                old_op_head_ids: vec![root_op.clone()],
            }))
            .await
            .unwrap()
            .into_inner()
            .operation_id;

        let op_b = svc
            .publish_operation(Request::new(PublishOperationRequest {
                repo_id: repo_id.to_string(),
                view: Some(View {
                    head_ids: vec![c2.clone()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::new(),
                    remote_bookmarks: HashMap::new(),
                }),
                operation: Some(Operation {
                    view_id: Vec::new(),
                    parents: vec![root_op],
                    metadata: Some(OperationMetadata {
                        description: "branch b".to_string(),
                        ..Default::default()
                    }),
                    commit_predecessors: vec![CommitPredecessors {
                        commit_id: c2,
                        predecessor_ids: Vec::new(),
                    }],
                    commit_predecessors_set: true,
                }),
                old_op_head_ids: Vec::new(),
            }))
            .await
            .unwrap()
            .into_inner()
            .operation_id;

        (op_a, op_b)
    }

    let store = Arc::new(CompositeStore::in_memory());
    // Seed `"quarantine-repo"` before enabling Quarantine because Quarantine also gates
    // `PublishOperation` and `UpdateOpHeads`.
    let seed_svc = JjServerOpStoreService::new(store.clone());
    let (quar_a, quar_b) =
        seed_divergent_via_service(&store, &seed_svc, "quarantine-repo", 0x21, 0x22).await;

    let metrics = ServerMetrics::new();
    let kill_switch =
        ReconcileKillSwitch::try_from_repo_lists(["bypass-repo"], ["quarantine-repo"]).unwrap();
    let svc = JjServerOpStoreService::with_metrics(store.clone(), metrics.clone())
        .with_reconcile_kill_switch(kill_switch.clone());
    let cloned = svc.clone();

    let init_snap = metrics.snapshot();
    assert_eq!(init_snap.reconcile_kill_switch_bypass_repos, 1);
    assert_eq!(init_snap.reconcile_kill_switch_quarantine_repos, 1);

    let (bypass_a, bypass_b) =
        seed_divergent_via_service(&store, &svc, "bypass-repo", 0x11, 0x12).await;
    let (_norm_a, _norm_b) =
        seed_divergent_via_service(&store, &svc, "normal-repo", 0x31, 0x32).await;

    // Bypass repo returns client_resolution_required = true with active heads intact.
    let bypass_resp = svc
        .reconcile_op_heads(Request::new(ReconcileOpHeadsRequest {
            repo_id: "bypass-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(bypass_resp.client_resolution_required);
    assert!(bypass_resp.op_head.is_empty());
    let expected_bypass: std::collections::HashSet<Vec<u8>> =
        std::collections::HashSet::from([bypass_a, bypass_b]);
    assert_eq!(
        std::collections::HashSet::from_iter(bypass_resp.current_op_head_ids),
        expected_bypass
    );

    // Quarantined repo fails ReconcileOpHeads with FAILED_PRECONDITION, while GetOpHeads
    // remains pure and unaffected.
    let quar_err = svc
        .reconcile_op_heads(Request::new(ReconcileOpHeadsRequest {
            repo_id: "quarantine-repo".to_string(),
        }))
        .await
        .expect_err("quarantined repo must fail ReconcileOpHeads");
    assert_eq!(quar_err.code(), Code::FailedPrecondition);

    let quar_heads = svc
        .get_op_heads(Request::new(GetOpHeadsRequest {
            repo_id: "quarantine-repo".to_string(),
        }))
        .await
        .expect("GetOpHeads must remain pure and succeed on quarantined repos")
        .into_inner()
        .op_head_ids;
    assert_eq!(
        std::collections::HashSet::from_iter(quar_heads),
        std::collections::HashSet::from([quar_a, quar_b])
    );

    // Unaffected sibling repo reconciles normally to a single merged head.
    let normal_resp = svc
        .reconcile_op_heads(Request::new(ReconcileOpHeadsRequest {
            repo_id: "normal-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!normal_resp.client_resolution_required);
    assert_eq!(
        normal_resp.op_head.len(),
        jj_server_common::OPERATION_ID_LENGTH
    );
    let normal_heads = svc
        .get_op_heads(Request::new(GetOpHeadsRequest {
            repo_id: "normal-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner()
        .op_head_ids;
    assert_eq!(normal_heads, vec![normal_resp.op_head]);

    // Cloned service instances share runtime ReconcileKillSwitch updates immediately.
    kill_switch
        .set_mode(
            "bypass-repo",
            crate::reconcile_op_heads::ReconcileRepoMode::Quarantine,
        )
        .unwrap();
    let mid_snap = metrics.snapshot();
    assert_eq!(mid_snap.reconcile_kill_switch_bypass_repos, 0);
    assert_eq!(mid_snap.reconcile_kill_switch_quarantine_repos, 2);
    let cloned_quar_err = cloned
        .reconcile_op_heads(Request::new(ReconcileOpHeadsRequest {
            repo_id: "bypass-repo".to_string(),
        }))
        .await
        .expect_err("cloned service must observe runtime Quarantine toggle immediately");
    assert_eq!(cloned_quar_err.code(), Code::FailedPrecondition);

    kill_switch
        .set_mode(
            "bypass-repo",
            crate::reconcile_op_heads::ReconcileRepoMode::Normal,
        )
        .unwrap();
    let cloned_merged = cloned
        .reconcile_op_heads(Request::new(ReconcileOpHeadsRequest {
            repo_id: "bypass-repo".to_string(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!cloned_merged.client_resolution_required);
    assert_eq!(
        cloned_merged.op_head.len(),
        jj_server_common::OPERATION_ID_LENGTH
    );

    let snap = metrics.snapshot();
    assert_eq!(snap.reconcile_client_fallback_total, 1);
    assert_eq!(snap.reconcile_op_heads_total, 3);
    assert_eq!(snap.reconcile_kill_switch_bypass_total, 1);
    assert_eq!(snap.reconcile_kill_switch_quarantine_total, 2);
    assert_eq!(snap.reconcile_kill_switch_bypass_repos, 0);
    assert_eq!(snap.reconcile_kill_switch_quarantine_repos, 1);
}

#[tokio::test]
async fn test_op_store_quarantine_gates_op_head_writes_while_bypass_allows_them() {
    use crate::auth::{CallerIdentity, CallerKind};
    use crate::reconcile_op_heads::ReconcileRepoMode;

    async fn seed_repo_with_commits(
        store: &CompositeStore,
        repo_id: &str,
        bytes: &[u8],
    ) -> Vec<Vec<u8>> {
        store.register_repo(repo_id, None).await.unwrap();
        let mut commit_ids = Vec::with_capacity(bytes.len());
        for &b in bytes {
            let cid = vec![b; jj_server_common::COMMIT_ID_LENGTH];
            store
                .put_commit(
                    repo_id,
                    &cid,
                    &jj_server_common::backend::Commit {
                        commit_id: cid.clone(),
                        change_id: vec![b; jj_server_common::CHANGE_ID_LENGTH],
                        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                        description: format!("commit {b:#x}\n"),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            commit_ids.push(cid);
        }
        commit_ids
    }

    async fn persist_unreferenced_op(
        svc: &JjServerOpStoreService,
        repo_id: &str,
        commit_id: Vec<u8>,
        parent_op: Vec<u8>,
        desc: &str,
    ) -> Vec<u8> {
        let view_id = svc
            .write_view(Request::new(WriteViewRequest {
                repo_id: repo_id.to_string(),
                view: Some(View {
                    head_ids: vec![commit_id.clone()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::new(),
                    remote_bookmarks: HashMap::new(),
                }),
            }))
            .await
            .unwrap()
            .into_inner()
            .view_id;
        svc.write_operation(Request::new(WriteOperationRequest {
            repo_id: repo_id.to_string(),
            operation: Some(Operation {
                view_id,
                parents: vec![parent_op],
                metadata: Some(OperationMetadata {
                    description: desc.to_string(),
                    ..Default::default()
                }),
                commit_predecessors: vec![CommitPredecessors {
                    commit_id,
                    predecessor_ids: Vec::new(),
                }],
                commit_predecessors_set: true,
            }),
        }))
        .await
        .unwrap()
        .into_inner()
        .operation_id
    }

    let make_publish_req = |repo_id: &str, commit_id: Vec<u8>, parent_op: Vec<u8>, desc: &str| {
        PublishOperationRequest {
            repo_id: repo_id.to_string(),
            view: Some(View {
                head_ids: vec![commit_id.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            }),
            operation: Some(Operation {
                view_id: Vec::new(),
                parents: vec![parent_op.clone()],
                metadata: Some(OperationMetadata {
                    description: desc.to_string(),
                    ..Default::default()
                }),
                commit_predecessors: vec![CommitPredecessors {
                    commit_id,
                    predecessor_ids: Vec::new(),
                }],
                commit_predecessors_set: true,
            }),
            old_op_head_ids: vec![parent_op],
        }
    };

    let store = Arc::new(CompositeStore::in_memory());
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let quar_commits = seed_repo_with_commits(&store, "quar-writes", &[0x41, 0x42, 0x43]).await;
    let bypass_commits = seed_repo_with_commits(&store, "bypass-writes", &[0x51, 0x52, 0x53]).await;

    // Seed an initial published head and a persisted-but-unpublished op on `"quar-writes"`
    // before enabling Quarantine so both UpdateOpHeads and PublishOperation have valid inputs.
    let seed_svc = JjServerOpStoreService::new(store.clone());
    let quar_initial_head = seed_svc
        .publish_operation(Request::new(make_publish_req(
            "quar-writes",
            quar_commits[0].clone(),
            root_op.clone(),
            "quar initial",
        )))
        .await
        .unwrap()
        .into_inner()
        .operation_id;
    let quar_staged_op = persist_unreferenced_op(
        &seed_svc,
        "quar-writes",
        quar_commits[1].clone(),
        quar_initial_head.clone(),
        "quar staged update",
    )
    .await;

    let metrics = ServerMetrics::new();
    let kill_switch =
        ReconcileKillSwitch::try_from_repo_lists(["bypass-writes"], ["quar-writes"]).unwrap();
    let svc = JjServerOpStoreService::with_metrics(store.clone(), metrics.clone())
        .with_reconcile_kill_switch(kill_switch.clone());
    let cloned = svc.clone();

    // Quarantine rejects both UpdateOpHeads and PublishOperation with FAILED_PRECONDITION,
    // preserves existing op heads untouched, and increments reconcile_kill_switch_quarantine_total.
    let update_err = svc
        .update_op_heads(Request::new(UpdateOpHeadsRequest {
            repo_id: "quar-writes".to_string(),
            old_op_head_ids: vec![quar_initial_head.clone()],
            new_op_head_id: quar_staged_op.clone(),
        }))
        .await
        .expect_err("quarantined repo must reject UpdateOpHeads");
    assert_eq!(update_err.code(), Code::FailedPrecondition);
    assert!(
        update_err.message().contains("quarantined"),
        "unexpected UpdateOpHeads quarantine error: {}",
        update_err.message()
    );

    let publish_err = svc
        .publish_operation(Request::new(make_publish_req(
            "quar-writes",
            quar_commits[2].clone(),
            quar_initial_head.clone(),
            "quar blocked publish",
        )))
        .await
        .expect_err("quarantined repo must reject PublishOperation");
    assert_eq!(publish_err.code(), Code::FailedPrecondition);
    assert!(
        publish_err.message().contains("quarantined"),
        "unexpected PublishOperation quarantine error: {}",
        publish_err.message()
    );

    assert_eq!(
        store.get_op_heads("quar-writes").await.unwrap(),
        vec![quar_initial_head.clone()],
        "quarantined rejections must not mutate active op heads"
    );
    let snap_after_quar = metrics.snapshot();
    assert_eq!(snap_after_quar.reconcile_kill_switch_quarantine_total, 2);
    assert_eq!(snap_after_quar.reconcile_op_heads_total, 0);

    // Bypass continues to allow both PublishOperation and UpdateOpHeads for CLI recovery.
    let bypass_pub = svc
        .publish_operation(Request::new(make_publish_req(
            "bypass-writes",
            bypass_commits[0].clone(),
            root_op.clone(),
            "bypass publish",
        )))
        .await
        .expect("Bypass mode must allow PublishOperation")
        .into_inner();
    assert_eq!(
        bypass_pub.current_op_head_ids,
        vec![bypass_pub.operation_id.clone()]
    );

    let bypass_staged_op = persist_unreferenced_op(
        &svc,
        "bypass-writes",
        bypass_commits[1].clone(),
        bypass_pub.operation_id.clone(),
        "bypass update",
    )
    .await;
    let bypass_upd = svc
        .update_op_heads(Request::new(UpdateOpHeadsRequest {
            repo_id: "bypass-writes".to_string(),
            old_op_head_ids: vec![bypass_pub.operation_id.clone()],
            new_op_head_id: bypass_staged_op.clone(),
        }))
        .await
        .expect("Bypass mode must allow UpdateOpHeads")
        .into_inner();
    assert_eq!(
        bypass_upd.current_op_head_ids,
        vec![bypass_staged_op.clone()]
    );
    assert_eq!(
        metrics.snapshot().reconcile_kill_switch_quarantine_total,
        2,
        "Bypass writes must not increment quarantine rejections"
    );

    // Runtime toggle from Quarantine -> Bypass unblocks both UpdateOpHeads and PublishOperation
    // on cloned services immediately; toggling Bypass -> Quarantine blocks both immediately.
    kill_switch
        .set_mode("quar-writes", ReconcileRepoMode::Bypass)
        .unwrap();
    let unblocked_upd = cloned
        .update_op_heads(Request::new(UpdateOpHeadsRequest {
            repo_id: "quar-writes".to_string(),
            old_op_head_ids: vec![quar_initial_head],
            new_op_head_id: quar_staged_op.clone(),
        }))
        .await
        .expect("toggling Quarantine -> Bypass must allow UpdateOpHeads")
        .into_inner();
    assert_eq!(
        unblocked_upd.current_op_head_ids,
        vec![quar_staged_op.clone()]
    );
    let unblocked_pub = cloned
        .publish_operation(Request::new(make_publish_req(
            "quar-writes",
            quar_commits[2].clone(),
            quar_staged_op,
            "unblocked publish",
        )))
        .await
        .expect("toggling Quarantine -> Bypass must allow PublishOperation")
        .into_inner();
    assert_eq!(
        unblocked_pub.current_op_head_ids,
        vec![unblocked_pub.operation_id]
    );

    kill_switch
        .set_mode("bypass-writes", ReconcileRepoMode::Quarantine)
        .unwrap();
    let cloned_upd_err = cloned
        .update_op_heads(Request::new(UpdateOpHeadsRequest {
            repo_id: "bypass-writes".to_string(),
            old_op_head_ids: vec![bypass_staged_op.clone()],
            new_op_head_id: bypass_staged_op.clone(),
        }))
        .await
        .expect_err("cloned service must reject UpdateOpHeads after Quarantine toggle");
    assert_eq!(cloned_upd_err.code(), Code::FailedPrecondition);

    let cloned_pub_err = cloned
        .publish_operation(Request::new(make_publish_req(
            "bypass-writes",
            bypass_commits[2].clone(),
            bypass_staged_op,
            "blocked after toggle",
        )))
        .await
        .expect_err("cloned service must reject PublishOperation after Quarantine toggle");
    assert_eq!(cloned_pub_err.code(), Code::FailedPrecondition);
    assert_eq!(metrics.snapshot().reconcile_kill_switch_quarantine_total, 4);

    // Authorization (actor repo-suffix policy) runs BEFORE quarantine gating on both
    // UpdateOpHeads and PublishOperation so unauthorized callers get PERMISSION_DENIED and
    // do not increment quarantine metrics.
    let auth_metrics = ServerMetrics::new();
    let foreign_repo = "proj_space-a_other";
    let own_repo = "proj_space-a_alice";
    let auth_ks =
        ReconcileKillSwitch::try_from_repo_lists(Vec::<&str>::new(), [foreign_repo, own_repo])
            .unwrap();
    let auth_svc = JjServerOpStoreService::with_metrics(store.clone(), auth_metrics.clone())
        .with_actor_repo_suffix_enforcement(true)
        .with_reconcile_kill_switch(auth_ks);
    let actor = CallerIdentity {
        subject: "alice".to_string(),
        actor_uid: Some("uid-alice".to_string()),
        actor_name: Some("alice".to_string()),
        atespace: Some("space-a".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };

    let mut foreign_upd = Request::new(UpdateOpHeadsRequest {
        repo_id: foreign_repo.to_string(),
        old_op_head_ids: Vec::new(),
        new_op_head_id: vec![0x99; jj_server_common::OPERATION_ID_LENGTH],
    });
    foreign_upd.extensions_mut().insert(actor.clone());
    assert_eq!(
        auth_svc
            .update_op_heads(foreign_upd)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    let mut foreign_pub = Request::new(make_publish_req(
        foreign_repo,
        vec![0x99; jj_server_common::COMMIT_ID_LENGTH],
        root_op.clone(),
        "foreign publish",
    ));
    foreign_pub.extensions_mut().insert(actor.clone());
    assert_eq!(
        auth_svc
            .publish_operation(foreign_pub)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        auth_metrics
            .snapshot()
            .reconcile_kill_switch_quarantine_total,
        0,
        "authorization must reject foreign repos before quarantine gating"
    );

    let mut own_upd = Request::new(UpdateOpHeadsRequest {
        repo_id: own_repo.to_string(),
        old_op_head_ids: Vec::new(),
        new_op_head_id: vec![0x99; jj_server_common::OPERATION_ID_LENGTH],
    });
    own_upd.extensions_mut().insert(actor.clone());
    assert_eq!(
        auth_svc.update_op_heads(own_upd).await.unwrap_err().code(),
        Code::FailedPrecondition
    );

    let mut own_pub = Request::new(make_publish_req(
        own_repo,
        vec![0x99; jj_server_common::COMMIT_ID_LENGTH],
        root_op,
        "own publish",
    ));
    own_pub.extensions_mut().insert(actor);
    assert_eq!(
        auth_svc
            .publish_operation(own_pub)
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        auth_metrics
            .snapshot()
            .reconcile_kill_switch_quarantine_total,
        2
    );
}
