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

use jj_server_common::op_store::op_store_service_server::{OpStoreService, OpStoreServiceServer};
use tonic::{Request, Response, Status};

use super::*;
use crate::util::run_async;

struct MockOpStoreServer {
    read_view_response_id: Option<Vec<u8>>,
    read_op_response: Option<jj_server_common::op_store::Operation>,
    prefix_match_id: Option<Vec<u8>>,
}

#[tonic::async_trait]
impl OpStoreService for MockOpStoreServer {
    async fn read_operation(
        &self,
        _: Request<ReadOperationRequest>,
    ) -> Result<Response<ReadOperationResponse>, Status> {
        match &self.read_op_response {
            Some(op) => Ok(Response::new(ReadOperationResponse {
                operation: Some(op.clone()),
            })),
            None => Err(Status::not_found("missing op")),
        }
    }
    async fn write_operation(
        &self,
        _: Request<WriteOperationRequest>,
    ) -> Result<Response<WriteOperationResponse>, Status> {
        Ok(Response::new(WriteOperationResponse {
            operation_id: vec![0x11; 3],
        }))
    }
    async fn read_view(
        &self,
        _: Request<ReadViewRequest>,
    ) -> Result<Response<ReadViewResponse>, Status> {
        match &self.read_view_response_id {
            Some(view_id) => Ok(Response::new(ReadViewResponse {
                view_id: view_id.clone(),
                view: Some(jj_server_common::op_store::View {
                    head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::new(),
                    remote_bookmarks: HashMap::new(),
                }),
            })),
            None => Err(Status::not_found("missing view")),
        }
    }
    async fn write_view(
        &self,
        _: Request<WriteViewRequest>,
    ) -> Result<Response<WriteViewResponse>, Status> {
        Ok(Response::new(WriteViewResponse {
            view_id: vec![0x22; 4],
        }))
    }
    async fn get_op_heads(
        &self,
        _: Request<GetOpHeadsRequest>,
    ) -> Result<Response<GetOpHeadsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn update_op_heads(
        &self,
        _: Request<UpdateOpHeadsRequest>,
    ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn reconcile_op_heads(
        &self,
        _: Request<ReconcileOpHeadsRequest>,
    ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn resolve_operation_prefix(
        &self,
        _: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
        match &self.prefix_match_id {
            Some(id) => Ok(Response::new(ResolveOperationPrefixResponse {
                status: PrefixResolutionStatus::PrefixResolutionSingleMatch as i32,
                matched_operation_id: id.clone(),
            })),
            None => Err(Status::unimplemented("unused")),
        }
    }
    async fn publish_operation(
        &self,
        _: Request<PublishOperationRequest>,
    ) -> Result<Response<PublishOperationResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

fn spawn_mock_op_store(svc: MockOpStoreServer) -> String {
    run_async(|| async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
            .map_err(|e| format!("incoming error: {e}"))?;
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(svc))
                .serve_with_incoming(incoming),
        );
        Ok(format!("http://{addr}"))
    })
    .unwrap()
}

#[test]
fn operation_and_view_from_proto_reject_malformed_ids_and_empty_heads() {
    let valid_op = jj_server_common::op_store::Operation {
        view_id: vec![0xaa; jj_server_common::VIEW_ID_LENGTH],
        parents: vec![vec![0xbb; jj_server_common::OPERATION_ID_LENGTH]],
        metadata: None,
        commit_predecessors: vec![jj_server_common::op_store::CommitPredecessors {
            commit_id: vec![0xcc; jj_server_common::COMMIT_ID_LENGTH],
            predecessor_ids: vec![vec![0xdd; jj_server_common::COMMIT_ID_LENGTH]],
        }],
        commit_predecessors_set: true,
    };
    assert!(operation_from_proto(valid_op.clone()).is_ok());

    let mut bad_view_id = valid_op.clone();
    bad_view_id.view_id = vec![0xaa; 5];
    assert!(operation_from_proto(bad_view_id).is_err());

    let mut bad_parent = valid_op.clone();
    bad_parent.parents = vec![vec![0xbb; 15]];
    assert!(operation_from_proto(bad_parent).is_err());

    let mut empty_parents_non_root = valid_op.clone();
    empty_parents_non_root.parents.clear();
    assert!(operation_from_proto(empty_parents_non_root).is_err());

    let mut dup_parents = valid_op.clone();
    dup_parents
        .parents
        .push(vec![0xbb; jj_server_common::OPERATION_ID_LENGTH]);
    assert!(operation_from_proto(dup_parents).is_err());

    let mut mixed_root_parent = valid_op.clone();
    mixed_root_parent
        .parents
        .push(jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec());
    assert!(operation_from_proto(mixed_root_parent).is_err());

    let mut dup_pred_keys = valid_op.clone();
    dup_pred_keys
        .commit_predecessors
        .push(jj_server_common::op_store::CommitPredecessors {
            commit_id: vec![0xcc; jj_server_common::COMMIT_ID_LENGTH],
            predecessor_ids: vec![],
        });
    assert!(operation_from_proto(dup_pred_keys).is_err());

    let mut unset_with_preds = valid_op.clone();
    unset_with_preds.commit_predecessors_set = false;
    assert!(operation_from_proto(unset_with_preds).is_err());

    let mut bad_pred = valid_op;
    bad_pred.commit_predecessors[0].predecessor_ids = vec![vec![0xdd; 19]];
    assert!(operation_from_proto(bad_pred).is_err());

    let valid_view = jj_server_common::op_store::View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::from([(
            "default".to_string(),
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
        )]),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    assert!(view_from_proto(valid_view.clone()).is_ok());

    let mut empty_heads = valid_view.clone();
    empty_heads.head_ids.clear();
    assert!(view_from_proto(empty_heads).is_err());

    let mut bad_head = valid_view.clone();
    bad_head.head_ids = vec![vec![0x11; 10]];
    assert!(view_from_proto(bad_head).is_err());

    let mut bad_wc = valid_view.clone();
    bad_wc
        .wc_commit_ids
        .insert("default".to_string(), vec![0x22; 12]);
    assert!(view_from_proto(bad_wc).is_err());

    let mut empty_ws_name = valid_view.clone();
    empty_ws_name.wc_commit_ids.insert(
        String::new(),
        jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
    );
    assert!(view_from_proto(empty_ws_name).is_err());

    let mut empty_local_bm_name = valid_view.clone();
    empty_local_bm_name.local_bookmarks.insert(
        String::new(),
        jj_server_common::op_store::RefTarget {
            removes: vec![],
            adds: vec![jj_server_common::op_store::RefTargetTerm {
                commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            }],
        },
    );
    assert!(view_from_proto(empty_local_bm_name).is_err());

    let mut absent_local_bm = valid_view.clone();
    absent_local_bm.local_bookmarks.insert(
        "main".to_string(),
        jj_server_common::op_store::RefTarget {
            removes: vec![],
            adds: vec![],
        },
    );
    assert!(view_from_proto(absent_local_bm).is_err());

    let mut cancelling_local_bm = valid_view.clone();
    cancelling_local_bm.local_bookmarks.insert(
        "main".to_string(),
        jj_server_common::op_store::RefTarget {
            removes: vec![jj_server_common::op_store::RefTargetTerm {
                commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            }],
            adds: vec![jj_server_common::op_store::RefTargetTerm {
                commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
            }],
        },
    );
    assert!(view_from_proto(cancelling_local_bm).is_err());

    for bad_remote_key in ["no-at-sign", "@origin", "main@", "@"] {
        let mut bad_remote = valid_view.clone();
        bad_remote.remote_bookmarks.insert(
            bad_remote_key.to_string(),
            jj_server_common::op_store::RemoteRef {
                target: Some(jj_server_common::op_store::RefTarget {
                    removes: vec![],
                    adds: vec![jj_server_common::op_store::RefTargetTerm {
                        commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                    }],
                }),
                is_tracked: true,
            },
        );
        assert!(
            view_from_proto(bad_remote).is_err(),
            "expected malformed remote_bookmarks key {bad_remote_key:?} to be rejected"
        );
    }

    // Valid tracked remote bookmark with absent target remains allowed.
    let mut tracked_absent_remote = valid_view.clone();
    tracked_absent_remote.remote_bookmarks.insert(
        "main@origin".to_string(),
        jj_server_common::op_store::RemoteRef {
            target: Some(jj_server_common::op_store::RefTarget {
                removes: vec![],
                adds: vec![],
            }),
            is_tracked: true,
        },
    );
    assert!(view_from_proto(tracked_absent_remote).is_ok());

    // Missing remote_ref_proto.target (`None`) must be rejected (both tracked and untracked).
    for is_tracked in [false, true] {
        let mut missing_target_remote = valid_view.clone();
        missing_target_remote.remote_bookmarks.insert(
            "main@origin".to_string(),
            jj_server_common::op_store::RemoteRef {
                target: None,
                is_tracked,
            },
        );
        assert!(
            view_from_proto(missing_target_remote).is_err(),
            "remote bookmark with target=None (is_tracked={is_tracked}) must be rejected"
        );
    }

    // Absent untracked remote bookmark (empty or cancelling terms) must be rejected.
    let mut absent_untracked_remote = valid_view.clone();
    absent_untracked_remote.remote_bookmarks.insert(
        "main@origin".to_string(),
        jj_server_common::op_store::RemoteRef {
            target: Some(jj_server_common::op_store::RefTarget {
                removes: vec![],
                adds: vec![],
            }),
            is_tracked: false,
        },
    );
    assert!(view_from_proto(absent_untracked_remote).is_err());

    let mut cancelling_untracked_remote = valid_view.clone();
    cancelling_untracked_remote.remote_bookmarks.insert(
        "main@origin".to_string(),
        jj_server_common::op_store::RemoteRef {
            target: Some(jj_server_common::op_store::RefTarget {
                removes: vec![jj_server_common::op_store::RefTargetTerm {
                    commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                }],
                adds: vec![jj_server_common::op_store::RefTargetTerm {
                    commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                }],
            }),
            is_tracked: false,
        },
    );
    assert!(view_from_proto(cancelling_untracked_remote).is_err());

    // Non-absent untracked remote bookmark remains allowed.
    let mut present_untracked_remote = valid_view.clone();
    present_untracked_remote.remote_bookmarks.insert(
        "main@origin".to_string(),
        jj_server_common::op_store::RemoteRef {
            target: Some(jj_server_common::op_store::RefTarget {
                removes: vec![],
                adds: vec![jj_server_common::op_store::RefTargetTerm {
                    commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                }],
            }),
            is_tracked: false,
        },
    );
    assert!(view_from_proto(present_untracked_remote).is_ok());

    let mut bad_bm = valid_view;
    bad_bm.local_bookmarks.insert(
        "main".to_string(),
        jj_server_common::op_store::RefTarget {
            removes: vec![],
            adds: vec![jj_server_common::op_store::RefTargetTerm {
                commit_id: vec![0x33; 8],
            }],
        },
    );
    assert!(view_from_proto(bad_bm).is_err());
}

#[test]
fn verified_operation_from_proto_rejects_malformed_root_operation_payloads() {
    let root_op_id = OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES);
    let valid_root = jj_server_common::op_store::Operation {
        view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
        parents: vec![],
        metadata: None,
        commit_predecessors: vec![],
        commit_predecessors_set: true,
    };
    assert!(verified_operation_from_proto(&root_op_id, valid_root.clone()).is_ok());

    // Root operation with parents must be rejected.
    let mut root_with_parents = valid_root.clone();
    root_with_parents.parents = vec![vec![0x11; jj_server_common::OPERATION_ID_LENGTH]];
    let err = verified_operation_from_proto(&root_op_id, root_with_parents)
        .expect_err("ROOT_OPERATION_ID with non-empty parents must be rejected");
    assert!(
        err.to_string().contains("must not have parents"),
        "unexpected error: {err}"
    );

    // Root operation pointing to a non-root view_id must be rejected.
    let mut root_with_non_root_view = valid_root;
    root_with_non_root_view.view_id = vec![0x22; jj_server_common::VIEW_ID_LENGTH];
    let err = verified_operation_from_proto(&root_op_id, root_with_non_root_view)
        .expect_err("ROOT_OPERATION_ID with non-ROOT_VIEW_ID must be rejected");
    assert!(
        err.to_string().contains("ROOT_VIEW_ID"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn read_maps_not_found_and_writes_validate_id_lengths() {
    let url = spawn_mock_op_store(MockOpStoreServer {
        read_view_response_id: None,
        read_op_response: None,
        prefix_match_id: None,
    });

    let store = JjServerOpStore::new("repo-1".to_string(), url);
    let missing_view = ViewId::from_bytes(&[0x11; jj_server_common::VIEW_ID_LENGTH]);
    assert!(matches!(
        store.read_view(&missing_view).await,
        Err(OpStoreError::ObjectNotFound { object_type, .. }) if object_type == "view"
    ));

    let missing_op = OperationId::from_bytes(&[0x22; jj_server_common::OPERATION_ID_LENGTH]);
    assert!(matches!(
        store.read_operation(&missing_op).await,
        Err(OpStoreError::ObjectNotFound { object_type, .. }) if object_type == "operation"
    ));

    let sample_view = View::make_root(CommitId::from_bytes(
        &jj_server_common::ROOT_COMMIT_ID_BYTES,
    ));
    let sample_op = Operation {
        view_id: ViewId::from_bytes(&jj_server_common::ROOT_VIEW_ID_BYTES),
        parents: vec![OperationId::from_bytes(
            &jj_server_common::ROOT_OPERATION_ID_BYTES,
        )],
        metadata: OperationMetadata {
            time: TimestampRange {
                start: Timestamp {
                    timestamp: MillisSinceEpoch(0),
                    tz_offset: 0,
                },
                end: Timestamp {
                    timestamp: MillisSinceEpoch(0),
                    tz_offset: 0,
                },
            },
            description: "test".to_string(),
            hostname: String::new(),
            username: String::new(),
            is_snapshot: false,
            workspace_name: None,
            attributes: BTreeMap::new(),
        },
        commit_predecessors: None,
    };
    assert!(store.write_view(&sample_view).await.is_err());
    assert!(store.write_operation(&sample_op).await.is_err());
}

#[tokio::test]
async fn read_view_and_operation_validate_ids_and_non_root_parents() {
    // Mismatched ReadViewResponse.view_id must be rejected.
    let mismatched_view_url = spawn_mock_op_store(MockOpStoreServer {
        read_view_response_id: Some(vec![0x99; jj_server_common::VIEW_ID_LENGTH]),
        read_op_response: Some(jj_server_common::op_store::Operation {
            view_id: jj_server_common::ROOT_VIEW_ID_BYTES.to_vec(),
            parents: vec![],
            metadata: None,
            commit_predecessors: vec![],
            commit_predecessors_set: true,
        }),
        prefix_match_id: Some(vec![0x99; jj_server_common::OPERATION_ID_LENGTH]),
    });
    let store = JjServerOpStore::new("repo-1".to_string(), mismatched_view_url);
    let requested_view = ViewId::from_bytes(&[0x11; jj_server_common::VIEW_ID_LENGTH]);
    let err = store
        .read_view(&requested_view)
        .await
        .expect_err("mismatched ReadViewResponse.view_id must be rejected");
    assert!(
        err.to_string().contains("did not match requested"),
        "unexpected error: {err}"
    );

    // Non-root operation with empty parents (even pointing to ROOT_VIEW_ID) must be rejected,
    // while the root operation itself succeeds with empty parents.
    let root_op_id = OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES);
    assert!(store.read_operation(&root_op_id).await.is_ok());

    let non_root_op_id = OperationId::from_bytes(&[0x22; jj_server_common::OPERATION_ID_LENGTH]);
    let err = store
        .read_operation(&non_root_op_id)
        .await
        .expect_err("non-root operation with empty parents must be rejected");
    assert!(
        err.to_string().contains("must have at least one parent"),
        "unexpected error: {err}"
    );

    // Mismatched ResolveOperationPrefix matched_operation_id must be rejected.
    let prefix = HexPrefix::try_from_hex("1122").unwrap();
    let err = store
        .resolve_operation_id_prefix(&prefix)
        .await
        .expect_err("mismatched matched_operation_id must be rejected");
    assert!(
        err.to_string().contains("did not match requested prefix"),
        "unexpected error: {err}"
    );

    // Empty ReadViewResponse.view_id remains accepted for compatibility.
    let empty_view_id_url = spawn_mock_op_store(MockOpStoreServer {
        read_view_response_id: Some(Vec::new()),
        read_op_response: None,
        prefix_match_id: None,
    });
    let compat_store = JjServerOpStore::new("repo-1".to_string(), empty_view_id_url);
    assert!(compat_store.read_view(&requested_view).await.is_ok());
}

fn sample_commit_id(byte: u8) -> CommitId {
    CommitId::from_bytes(&[byte; jj_server_common::COMMIT_ID_LENGTH])
}

fn base_view() -> View {
    View::make_root(CommitId::from_bytes(
        &jj_server_common::ROOT_COMMIT_ID_BYTES,
    ))
}

#[test]
fn view_to_proto_rejects_local_tags() {
    let mut view = base_view();
    view.local_tags.insert(
        RefNameBuf::from("v1.0.0"),
        RefTarget::normal(sample_commit_id(0x11)),
    );
    let err = view_to_proto(&view).expect_err("non-empty local_tags must fail");
    assert!(matches!(err, OpStoreError::Other(_)));
    assert!(
        err.to_string().contains("local_tags"),
        "unexpected error message: {err}"
    );
}

#[test]
fn view_to_proto_rejects_remote_tags() {
    let mut view = base_view();
    let mut remote_view = RemoteView::default();
    remote_view.tags.insert(
        RefNameBuf::from("v1.0.0"),
        RemoteRef {
            target: RefTarget::normal(sample_commit_id(0x22)),
            state: RemoteRefState::Tracked,
        },
    );
    view.remote_views
        .insert(RemoteNameBuf::from("origin"), remote_view);

    let err = view_to_proto(&view).expect_err("non-empty remote tags must fail");
    assert!(matches!(err, OpStoreError::Other(_)));
    assert!(
        err.to_string().contains("remote tags"),
        "unexpected error message: {err}"
    );
}

#[test]
fn view_to_proto_rejects_git_refs() {
    use jj_lib::ref_name::GitRefNameBuf;

    let mut view = base_view();
    view.git_refs.insert(
        GitRefNameBuf::from("refs/heads/main"),
        RefTarget::normal(sample_commit_id(0x33)),
    );
    let err = view_to_proto(&view).expect_err("non-empty git_refs must fail");
    assert!(matches!(err, OpStoreError::Other(_)));
    assert!(
        err.to_string().contains("git_refs"),
        "unexpected error message: {err}"
    );
}

#[test]
fn view_to_proto_rejects_git_heads() {
    let mut view = base_view();
    view.git_heads.insert(
        WorkspaceNameBuf::from("default"),
        RefTarget::normal(sample_commit_id(0x44)),
    );
    let err = view_to_proto(&view).expect_err("non-empty git_heads must fail");
    assert!(matches!(err, OpStoreError::Other(_)));
    assert!(
        err.to_string().contains("git_heads"),
        "unexpected error message: {err}"
    );
}

#[test]
fn view_to_proto_rejects_remote_name_containing_at() {
    let mut view_with_bookmark = base_view();
    let mut remote_view = RemoteView::default();
    remote_view.bookmarks.insert(
        RefNameBuf::from("main"),
        RemoteRef {
            target: RefTarget::normal(sample_commit_id(0x55)),
            state: RemoteRefState::Tracked,
        },
    );
    view_with_bookmark
        .remote_views
        .insert(RemoteNameBuf::from("team@origin"), remote_view);

    let err = view_to_proto(&view_with_bookmark)
        .expect_err("remote name containing '@' must be rejected");
    assert!(matches!(err, OpStoreError::Other(_)));
    assert!(
        err.to_string().contains("team@origin"),
        "unexpected error message: {err}"
    );

    // Even an empty RemoteView under a remote containing '@' is rejected.
    let mut view_empty_remote = base_view();
    view_empty_remote
        .remote_views
        .insert(RemoteNameBuf::from("bad@remote"), RemoteView::default());
    assert!(matches!(
        view_to_proto(&view_empty_remote),
        Err(OpStoreError::Other(_))
    ));
}

#[test]
fn view_roundtrips_bookmark_name_containing_at_with_valid_remote() {
    let commit_a = sample_commit_id(0xaa);
    let commit_b = sample_commit_id(0xbb);

    let mut view = base_view();
    view.head_ids.insert(commit_a.clone());
    let mut remote_view = RemoteView::default();
    remote_view.bookmarks.insert(
        RefNameBuf::from("user@feat"),
        RemoteRef {
            target: RefTarget::normal(commit_a.clone()),
            state: RemoteRefState::Tracked,
        },
    );
    remote_view.bookmarks.insert(
        RefNameBuf::from("a@b@c"),
        RemoteRef {
            target: RefTarget::normal(commit_b.clone()),
            state: RemoteRefState::New,
        },
    );
    view.remote_views
        .insert(RemoteNameBuf::from("origin"), remote_view);

    let proto = view_to_proto(&view).expect("bookmark containing '@' must encode cleanly");
    assert!(proto.remote_bookmarks.contains_key("user@feat@origin"));
    assert!(proto.remote_bookmarks.contains_key("a@b@c@origin"));

    let decoded = view_from_proto(proto).expect("valid proto View must decode cleanly");
    assert_eq!(decoded, view);
    let origin = decoded
        .remote_views
        .get(&RemoteNameBuf::from("origin"))
        .expect("origin remote must round-trip");
    assert_eq!(
        origin
            .bookmarks
            .get(&RefNameBuf::from("user@feat"))
            .map(|r| (&r.target, r.state)),
        Some((&RefTarget::normal(commit_a), RemoteRefState::Tracked))
    );
    assert_eq!(
        origin
            .bookmarks
            .get(&RefNameBuf::from("a@b@c"))
            .map(|r| (&r.target, r.state)),
        Some((&RefTarget::normal(commit_b), RemoteRefState::New))
    );
}

#[test]
fn view_to_proto_rejects_empty_keys() {
    // Empty workspace name in wc_commit_ids.
    let mut empty_ws = base_view();
    empty_ws
        .wc_commit_ids
        .insert(WorkspaceNameBuf::from(""), sample_commit_id(0x11));
    assert!(matches!(
        view_to_proto(&empty_ws),
        Err(OpStoreError::Other(_))
    ));

    // Empty local bookmark name in local_bookmarks.
    let mut empty_local_bm = base_view();
    empty_local_bm.local_bookmarks.insert(
        RefNameBuf::from(""),
        RefTarget::normal(sample_commit_id(0x22)),
    );
    assert!(matches!(
        view_to_proto(&empty_local_bm),
        Err(OpStoreError::Other(_))
    ));

    // Empty remote name with a bookmark.
    let mut empty_remote_with_bm = base_view();
    let mut rv = RemoteView::default();
    rv.bookmarks.insert(
        RefNameBuf::from("main"),
        RemoteRef {
            target: RefTarget::normal(sample_commit_id(0x33)),
            state: RemoteRefState::Tracked,
        },
    );
    empty_remote_with_bm
        .remote_views
        .insert(RemoteNameBuf::from(""), rv);
    assert!(matches!(
        view_to_proto(&empty_remote_with_bm),
        Err(OpStoreError::Other(_))
    ));

    // Empty remote name with an empty RemoteView.
    let mut empty_remote_empty_view = base_view();
    empty_remote_empty_view
        .remote_views
        .insert(RemoteNameBuf::from(""), RemoteView::default());
    assert!(matches!(
        view_to_proto(&empty_remote_empty_view),
        Err(OpStoreError::Other(_))
    ));

    // Empty remote bookmark name on a valid remote.
    let mut empty_remote_bm = base_view();
    let mut rv_empty_bm = RemoteView::default();
    rv_empty_bm.bookmarks.insert(
        RefNameBuf::from(""),
        RemoteRef {
            target: RefTarget::normal(sample_commit_id(0x44)),
            state: RemoteRefState::Tracked,
        },
    );
    empty_remote_bm
        .remote_views
        .insert(RemoteNameBuf::from("origin"), rv_empty_bm);
    assert!(matches!(
        view_to_proto(&empty_remote_bm),
        Err(OpStoreError::Other(_))
    ));
}

#[test]
fn view_to_proto_validates_head_ids_commit_ids_and_absent_targets() {
    let short_commit = CommitId::from_bytes(&[0xaa; jj_server_common::COMMIT_ID_LENGTH - 1]);
    let long_commit = CommitId::from_bytes(&[0xaa; jj_server_common::COMMIT_ID_LENGTH + 1]);
    let good_a = sample_commit_id(0xbb);
    let good_b = sample_commit_id(0xcc);
    let canceling = RefTarget::from_legacy_form(vec![good_a.clone()], vec![good_a.clone()]);

    // Empty head_ids rejected.
    let mut empty_heads = base_view();
    empty_heads.head_ids.clear();
    assert!(matches!(
        view_to_proto(&empty_heads),
        Err(OpStoreError::Other(_))
    ));

    // Bad commit_id length in head_ids and wc_commit_ids rejected.
    for bad_commit in [&short_commit, &long_commit] {
        let mut bad_head = base_view();
        bad_head.head_ids.insert(bad_commit.clone());
        assert!(matches!(
            view_to_proto(&bad_head),
            Err(OpStoreError::Other(_))
        ));

        let mut bad_wc = base_view();
        bad_wc
            .wc_commit_ids
            .insert(WorkspaceNameBuf::from("default"), bad_commit.clone());
        assert!(matches!(
            view_to_proto(&bad_wc),
            Err(OpStoreError::Other(_))
        ));
    }

    // Bad commit_id length (in adds and removes), empty absent, and self-canceling
    // local bookmarks rejected.
    for bad_target in [
        RefTarget::normal(short_commit.clone()),
        RefTarget::normal(long_commit.clone()),
        RefTarget::from_legacy_form(
            vec![short_commit.clone()],
            vec![good_a.clone(), good_b.clone()],
        ),
        RefTarget::from_legacy_form(vec![long_commit.clone()], vec![good_a.clone()]),
        RefTarget::absent(),
        canceling.clone(),
    ] {
        let mut view = base_view();
        view.local_bookmarks
            .insert(RefNameBuf::from("main"), bad_target);
        assert!(matches!(view_to_proto(&view), Err(OpStoreError::Other(_))));
    }

    // Bad commit_id length (in adds and removes), untracked empty absent, and
    // untracked self-canceling remote bookmarks rejected.
    for bad_ref in [
        RemoteRef {
            target: RefTarget::normal(short_commit.clone()),
            state: RemoteRefState::Tracked,
        },
        RemoteRef {
            target: RefTarget::normal(long_commit.clone()),
            state: RemoteRefState::Tracked,
        },
        RemoteRef {
            target: RefTarget::from_legacy_form(vec![short_commit], vec![good_a.clone(), good_b]),
            state: RemoteRefState::Tracked,
        },
        RemoteRef {
            target: RefTarget::from_legacy_form(vec![long_commit], vec![good_a]),
            state: RemoteRefState::Tracked,
        },
        RemoteRef {
            target: RefTarget::absent(),
            state: RemoteRefState::New,
        },
        RemoteRef {
            target: canceling,
            state: RemoteRefState::New,
        },
    ] {
        let mut view = base_view();
        let mut remote_view = RemoteView::default();
        remote_view
            .bookmarks
            .insert(RefNameBuf::from("feat"), bad_ref);
        view.remote_views
            .insert(RemoteNameBuf::from("origin"), remote_view);
        assert!(matches!(view_to_proto(&view), Err(OpStoreError::Other(_))));
    }

    // Tracked absent remote bookmark is allowed and round-trips cleanly.
    let mut tracked_absent = base_view();
    let mut remote_view = RemoteView::default();
    remote_view.bookmarks.insert(
        RefNameBuf::from("feat"),
        RemoteRef {
            target: RefTarget::absent(),
            state: RemoteRefState::Tracked,
        },
    );
    tracked_absent
        .remote_views
        .insert(RemoteNameBuf::from("origin"), remote_view);
    let proto = view_to_proto(&tracked_absent).expect("tracked absent remote bookmark must encode");
    assert!(proto.remote_bookmarks["feat@origin"].is_tracked);
    let decoded = view_from_proto(proto).expect("tracked absent remote bookmark must decode");
    assert_eq!(decoded, tracked_absent);
}

#[test]
fn view_from_proto_simplifies_canceling_rejects_bad_removes_and_roundtrips_conflicts() {
    let commit_a = sample_commit_id(0xaa);
    let commit_b = sample_commit_id(0xbb);
    let commit_c = sample_commit_id(0xcc);
    let valid_head = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();

    // Tracked self-canceling remote bookmark decodes and simplifies cleanly to
    // RefTarget::absent() (not a conflict).
    let canceling_proto = jj_server_common::op_store::RefTarget {
        removes: vec![jj_server_common::op_store::RefTargetTerm {
            commit_id: commit_c.as_bytes().to_vec(),
        }],
        adds: vec![jj_server_common::op_store::RefTargetTerm {
            commit_id: commit_c.as_bytes().to_vec(),
        }],
    };
    let decoded_tracked_canceling = view_from_proto(jj_server_common::op_store::View {
        head_ids: vec![valid_head.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::from([(
            "canceling@origin".to_string(),
            jj_server_common::op_store::RemoteRef {
                target: Some(canceling_proto.clone()),
                is_tracked: true,
            },
        )]),
    })
    .expect("tracked self-canceling remote bookmark must decode");
    let tracked_ref = &decoded_tracked_canceling.remote_views[&RemoteNameBuf::from("origin")]
        .bookmarks[&RefNameBuf::from("canceling")];
    assert_eq!(tracked_ref.target, RefTarget::absent());
    assert!(tracked_ref.target.is_resolved());
    assert_eq!(tracked_ref.state, RemoteRefState::Tracked);

    // Untracked self-canceling remote bookmark is rejected.
    let untracked_canceling_err = view_from_proto(jj_server_common::op_store::View {
        head_ids: vec![valid_head.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::from([(
            "canceling@origin".to_string(),
            jj_server_common::op_store::RemoteRef {
                target: Some(canceling_proto),
                is_tracked: false,
            },
        )]),
    });
    assert!(matches!(
        untracked_canceling_err,
        Err(OpStoreError::Other(_))
    ));

    // Bad commit_id length inside RefTarget.removes is rejected for both local and
    // remote bookmarks (even when adds are valid).
    let bad_removes_target = jj_server_common::op_store::RefTarget {
        removes: vec![jj_server_common::op_store::RefTargetTerm {
            commit_id: vec![0xdd; jj_server_common::COMMIT_ID_LENGTH - 1],
        }],
        adds: vec![
            jj_server_common::op_store::RefTargetTerm {
                commit_id: commit_a.as_bytes().to_vec(),
            },
            jj_server_common::op_store::RefTargetTerm {
                commit_id: commit_b.as_bytes().to_vec(),
            },
        ],
    };
    assert!(matches!(
        view_from_proto(jj_server_common::op_store::View {
            head_ids: vec![valid_head.clone()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::from([("main".to_string(), bad_removes_target.clone())]),
            remote_bookmarks: HashMap::new(),
        }),
        Err(OpStoreError::Other(_))
    ));
    assert!(matches!(
        view_from_proto(jj_server_common::op_store::View {
            head_ids: vec![valid_head.clone()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::from([(
                "main@origin".to_string(),
                jj_server_common::op_store::RemoteRef {
                    target: Some(bad_removes_target),
                    is_tracked: true,
                },
            )]),
        }),
        Err(OpStoreError::Other(_))
    ));

    // Bad commit_id length inside RefTarget.adds for remote_bookmarks is also rejected.
    assert!(matches!(
        view_from_proto(jj_server_common::op_store::View {
            head_ids: vec![valid_head],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::new(),
            remote_bookmarks: HashMap::from([(
                "main@origin".to_string(),
                jj_server_common::op_store::RemoteRef {
                    target: Some(jj_server_common::op_store::RefTarget {
                        removes: vec![],
                        adds: vec![jj_server_common::op_store::RefTargetTerm {
                            commit_id: vec![0xee; jj_server_common::COMMIT_ID_LENGTH + 1],
                        }],
                    }),
                    is_tracked: true,
                },
            )]),
        }),
        Err(OpStoreError::Other(_))
    ));

    // Non-trivial conflicted bookmarks (3-way and modify/delete) round-trip faithfully
    // through view_to_proto -> view_from_proto.
    let three_way_conflict = RefTarget::from_legacy_form(
        vec![commit_a.clone()],
        vec![commit_b.clone(), commit_c.clone()],
    );
    let modify_delete_conflict =
        RefTarget::from_legacy_form(vec![commit_a.clone()], vec![commit_b.clone()]);
    assert!(!three_way_conflict.is_resolved());
    assert!(!modify_delete_conflict.is_resolved());

    let mut view = base_view();
    view.head_ids.insert(commit_b.clone());
    view.head_ids.insert(commit_c.clone());
    view.local_bookmarks
        .insert(RefNameBuf::from("three-way"), three_way_conflict.clone());
    view.local_bookmarks.insert(
        RefNameBuf::from("modify-delete"),
        modify_delete_conflict.clone(),
    );
    let mut remote_view = RemoteView::default();
    remote_view.bookmarks.insert(
        RefNameBuf::from("three-way"),
        RemoteRef {
            target: three_way_conflict.clone(),
            state: RemoteRefState::Tracked,
        },
    );
    remote_view.bookmarks.insert(
        RefNameBuf::from("modify-delete"),
        RemoteRef {
            target: modify_delete_conflict.clone(),
            state: RemoteRefState::New,
        },
    );
    view.remote_views
        .insert(RemoteNameBuf::from("origin"), remote_view);

    let proto = view_to_proto(&view).expect("conflicted bookmarks must encode cleanly");
    let decoded = view_from_proto(proto).expect("conflicted bookmarks must decode cleanly");
    assert_eq!(decoded, view);
    assert_eq!(
        decoded.local_bookmarks[&RefNameBuf::from("three-way")],
        three_way_conflict
    );
    assert_eq!(
        decoded.local_bookmarks[&RefNameBuf::from("modify-delete")],
        modify_delete_conflict
    );
    let origin = &decoded.remote_views[&RemoteNameBuf::from("origin")];
    assert_eq!(
        origin.bookmarks[&RefNameBuf::from("three-way")].target,
        three_way_conflict
    );
    assert_eq!(
        origin.bookmarks[&RefNameBuf::from("modify-delete")].target,
        modify_delete_conflict
    );
}

#[tokio::test]
async fn write_view_fails_closed_on_unsupported_view_fields() {
    // Unreachable URL proves validation fails client-side before any RPC is attempted.
    let store = JjServerOpStore::new("repo-fail-closed".to_string(), "http://127.0.0.1:1".into());
    let mut unsupported_view = base_view();
    unsupported_view.local_tags.insert(
        RefNameBuf::from("v1.0.0"),
        RefTarget::normal(sample_commit_id(0x77)),
    );

    let write_err = store
        .write_view(&unsupported_view)
        .await
        .expect_err("write_view must fail closed on unsupported local_tags");
    assert!(matches!(write_err, OpStoreError::Other(_)));
    assert!(
        write_err.to_string().contains("local_tags"),
        "unexpected error: {write_err}"
    );
}
