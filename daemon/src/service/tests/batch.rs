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
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::{Stream, StreamExt as _};
use jj_server_common::backend::backend_service_server::{BackendService, BackendServiceServer};
use jj_server_common::backend::*;
use jj_server_common::op_store::op_store_service_server::{OpStoreService, OpStoreServiceServer};
use jj_server_common::op_store::*;
use sha1::{Digest as _, Sha1};
use tonic::{Request, Response, Status, Streaming};

use super::super::DaemonProxy;
use super::req_with_upstream;
use crate::cache::TwoTierCache;
use crate::upstream::UpstreamPool;

fn sha1_20(data: &[u8]) -> Vec<u8> {
    let mut h = Sha1::new();
    h.update(format!("blob {}\0", data.len()).as_bytes());
    h.update(data);
    h.finalize().to_vec()
}

#[derive(Clone, Default)]
struct BatchUpstream {
    deny_writes: Arc<AtomicBool>,
    read_file_calls: Arc<AtomicUsize>,
    read_symlink_calls: Arc<AtomicUsize>,
    read_tree_calls: Arc<AtomicUsize>,
    read_commit_calls: Arc<AtomicUsize>,
    read_view_calls: Arc<AtomicUsize>,
    read_op_calls: Arc<AtomicUsize>,
    stored_commit: Arc<std::sync::Mutex<Option<Commit>>>,
}

#[tonic::async_trait]
impl BackendService for BatchUpstream {
    type ReadFileStream =
        Pin<Box<dyn Stream<Item = Result<ReadFileResponse, Status>> + Send + 'static>>;

    async fn register_project(
        &self,
        _: Request<RegisterProjectRequest>,
    ) -> Result<Response<RegisterProjectResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn register_repository(
        &self,
        _: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<RegisterRepositoryResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn delete_repository(
        &self,
        _: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_commit(
        &self,
        _: Request<ReadCommitRequest>,
    ) -> Result<Response<ReadCommitResponse>, Status> {
        self.read_commit_calls.fetch_add(1, Ordering::SeqCst);
        let commit = self.stored_commit.lock().unwrap().clone();
        Ok(Response::new(ReadCommitResponse { commit }))
    }
    async fn write_commit(
        &self,
        _: Request<WriteCommitRequest>,
    ) -> Result<Response<WriteCommitResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn list_commits(
        &self,
        _: Request<ListCommitsRequest>,
    ) -> Result<Response<ListCommitsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn resolve_commit_prefix(
        &self,
        _: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn resolve_change_prefix(
        &self,
        _: Request<ResolveChangePrefixRequest>,
    ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_tree(
        &self,
        _: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        self.read_tree_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_tree(
        &self,
        _: Request<WriteTreeRequest>,
    ) -> Result<Response<WriteTreeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_file(
        &self,
        _: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        self.read_file_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_file(
        &self,
        _: Request<WriteFileRequest>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn write_file_stream(
        &self,
        _: Request<Streaming<WriteFileChunk>>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_symlink(
        &self,
        _: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, Status> {
        self.read_symlink_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_symlink(
        &self,
        _: Request<WriteSymlinkRequest>,
    ) -> Result<Response<WriteSymlinkResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn write_files(
        &self,
        request: Request<WriteFilesRequest>,
    ) -> Result<Response<WriteFilesResponse>, Status> {
        if self.deny_writes.load(Ordering::SeqCst) {
            return Err(Status::permission_denied("denied"));
        }
        let ids = request
            .into_inner()
            .files
            .into_iter()
            .map(|f| sha1_20(&f.content))
            .collect();
        Ok(Response::new(WriteFilesResponse { file_ids: ids }))
    }
    async fn batch_write(
        &self,
        request: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        if self.deny_writes.load(Ordering::SeqCst) {
            return Err(Status::permission_denied("denied"));
        }
        let req = request.into_inner();
        let file_ids: Vec<Vec<u8>> = req.files.iter().map(|f| sha1_20(&f.content)).collect();
        let symlink_ids: Vec<Vec<u8>> = req
            .symlinks
            .iter()
            .map(|s| sha1_20(s.target.as_bytes()))
            .collect();
        let tree_ids: Vec<Vec<u8>> = req
            .trees
            .iter()
            .enumerate()
            .map(|(i, _)| vec![0x40 + i as u8; 20])
            .collect();
        let mut commit_ids = Vec::new();
        for (i, item) in req.commits.into_iter().enumerate() {
            let cid = vec![0x60 + i as u8; 20];
            if let Some(mut c) = item.commit {
                c.commit_id = cid.clone();
                c.external_ids
                    .insert("actor-sub".to_string(), b"server-stamped".to_vec());
                *self.stored_commit.lock().unwrap() = Some(c);
            }
            commit_ids.push(cid);
        }
        let publish = req.publish.map(|_| PublishOperationResponse {
            view_id: vec![0x71; 16],
            operation_id: vec![0x72; 16],
            current_op_head_ids: vec![vec![0x72; 16]],
        });
        Ok(Response::new(BatchWriteResponse {
            file_ids,
            symlink_ids,
            tree_ids,
            commit_ids,
            publish,
        }))
    }
}

#[tonic::async_trait]
impl OpStoreService for BatchUpstream {
    async fn read_operation(
        &self,
        _: Request<ReadOperationRequest>,
    ) -> Result<Response<ReadOperationResponse>, Status> {
        self.read_op_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_operation(
        &self,
        _: Request<WriteOperationRequest>,
    ) -> Result<Response<WriteOperationResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn resolve_operation_prefix(
        &self,
        _: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_view(
        &self,
        _: Request<ReadViewRequest>,
    ) -> Result<Response<ReadViewResponse>, Status> {
        self.read_view_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_view(
        &self,
        _: Request<WriteViewRequest>,
    ) -> Result<Response<WriteViewResponse>, Status> {
        Err(Status::unimplemented("unused"))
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
    async fn publish_operation(
        &self,
        _: Request<PublishOperationRequest>,
    ) -> Result<Response<PublishOperationResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

async fn spawn_batch_upstream(svc: BatchUpstream) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                BackendServiceServer::new(svc.clone())
                    .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
            )
            .add_service(
                OpStoreServiceServer::new(svc)
                    .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
            )
            .serve_with_incoming(incoming),
    );
    format!("http://{addr}")
}

#[tokio::test]
async fn daemon_write_files_and_batch_write_cache_safely_and_skip_commits() {
    let upstream = BatchUpstream::default();
    let url = spawn_batch_upstream(upstream.clone()).await;
    let cache = Arc::new(TwoTierCache::new_ram_only(64 * 1024 * 1024));
    let proxy = DaemonProxy::new(Arc::clone(&cache), Arc::new(UpstreamPool::new(None)), None);
    let auth = Some("Bearer tok-1");

    // 1. Permission-denied WriteFiles must not cache anything.
    upstream.deny_writes.store(true, Ordering::SeqCst);
    let err = BackendService::write_files(
        &proxy,
        req_with_upstream(
            WriteFilesRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: b"secret".to_vec(),
                    path: "a.txt".to_string(),
                    expected_file_id: None,
                }],
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert_eq!(cache.stats().write_through_objects, 0);
    let read_denied_err = match BackendService::read_file(
        &proxy,
        req_with_upstream(
            ReadFileRequest {
                project_id: "proj-1".to_string(),
                file_id: sha1_20(b"secret"),
                offset: 0,
                max_bytes: 0,
                path: "a.txt".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    {
        Ok(_) => panic!("denied WriteFiles blob must not be cached"),
        Err(err) => err,
    };
    assert_eq!(read_denied_err.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_file_calls.load(Ordering::SeqCst), 1);

    // 2. Successful WriteFiles populates cache so ReadFile hits locally without upstream RPC.
    upstream.deny_writes.store(false, Ordering::SeqCst);
    let wf_resp = BackendService::write_files(
        &proxy,
        req_with_upstream(
            WriteFilesRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: b"file-one".to_vec(),
                    path: "one.txt".to_string(),
                    expected_file_id: None,
                }],
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let file_id = wf_resp.file_ids[0].clone();

    let mut stream = BackendService::read_file(
        &proxy,
        req_with_upstream(
            ReadFileRequest {
                project_id: "proj-1".to_string(),
                file_id: file_id.clone(),
                offset: 0,
                max_bytes: 0,
                path: "one.txt".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let mut read_bytes = Vec::new();
    while let Some(frame) = stream.next().await {
        read_bytes.extend_from_slice(&frame.unwrap().chunk);
    }
    assert_eq!(read_bytes, b"file-one");
    assert_eq!(upstream.read_file_calls.load(Ordering::SeqCst), 1);

    // 2b. Permission-denied BatchWrite must not cache files, symlinks, trees, views, or ops
    //     (checked after caller auth is verified so reads inspect L1 directly).
    upstream.deny_writes.store(true, Ordering::SeqCst);
    let denied_batch_bytes = b"secret-batch".to_vec();
    let denied_batch_file_id = sha1_20(&denied_batch_bytes);
    let denied_sym_target = "secret-target".to_string();
    let denied_sym_id = sha1_20(denied_sym_target.as_bytes());
    let err = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: denied_batch_bytes,
                    path: "denied.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: denied_sym_target,
                    path: "denied-lnk".to_string(),
                    expected_symlink_id: None,
                }],
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: vec![TreeEntry {
                        name: "denied.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: denied_batch_file_id.clone(),
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    }],
                    expected_tree_id: None,
                }],
                commits: Vec::new(),
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-1".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x61; 20]],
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
                }),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert_eq!(cache.stats().write_through_objects, 1);
    let read_denied_batch_file = match BackendService::read_file(
        &proxy,
        req_with_upstream(
            ReadFileRequest {
                project_id: "proj-1".to_string(),
                file_id: denied_batch_file_id,
                offset: 0,
                max_bytes: 0,
                path: "denied.txt".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    {
        Ok(_) => panic!("denied BatchWrite file must not be cached"),
        Err(err) => err,
    };
    assert_eq!(read_denied_batch_file.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_file_calls.load(Ordering::SeqCst), 2);
    let read_denied_batch_sym = BackendService::read_symlink(
        &proxy,
        req_with_upstream(
            ReadSymlinkRequest {
                project_id: "proj-1".to_string(),
                symlink_id: denied_sym_id,
                path: "denied-lnk".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(read_denied_batch_sym.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_symlink_calls.load(Ordering::SeqCst), 1);

    // 3. BatchWrite caches files, symlinks, size-complete trees, views, and operations,
    //    but skips caching commits so ReadCommit fetches the server-stamped commit.
    upstream.deny_writes.store(false, Ordering::SeqCst);
    let f2_content = b"file-two".to_vec();
    let f2_id = sha1_20(&f2_content);
    let bw_resp = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: f2_content,
                    path: "two.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: "one.txt".to_string(),
                    path: "lnk".to_string(),
                    expected_symlink_id: None,
                }],
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: vec![TreeEntry {
                        name: "two.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: f2_id,
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    }],
                    expected_tree_id: None,
                }],
                commits: vec![BatchCommitItem {
                    commit: Some(Commit {
                        commit_id: Vec::new(),
                        change_id: vec![0x11; 16],
                        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                        root_tree_id: vec![vec![0x40; 20]],
                        description: "c1".to_string(),
                        ..Default::default()
                    }),
                }],
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-1".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x62; 20], vec![0x60; 20], vec![0x62; 20]],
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
                }),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();

    // Symlink, tree, view, and operation all hit cache (0 upstream reads).
    let sym = BackendService::read_symlink(
        &proxy,
        req_with_upstream(
            ReadSymlinkRequest {
                project_id: "proj-1".to_string(),
                symlink_id: bw_resp.symlink_ids[0].clone(),
                path: "lnk".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(sym.target, "one.txt");
    assert_eq!(upstream.read_symlink_calls.load(Ordering::SeqCst), 1);

    let tree = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-1".to_string(),
                tree_id: bw_resp.tree_ids[0].clone(),
                path: String::new(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(tree.entries.len(), 1);
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 0);

    let pub_resp = bw_resp.publish.unwrap();
    // The daemon caches the view with `head_ids` sorted and deduplicated, as the server
    // stores it.
    let cached_view = OpStoreService::read_view(
        &proxy,
        req_with_upstream(
            ReadViewRequest {
                repo_id: "repo-1".to_string(),
                view_id: pub_resp.view_id.clone(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner()
    .view
    .expect("BatchWrite caches the published view");
    assert_eq!(upstream.read_view_calls.load(Ordering::SeqCst), 0);
    assert_eq!(cached_view.head_ids, vec![vec![0x60; 20], vec![0x62; 20]]);

    let _ = OpStoreService::read_operation(
        &proxy,
        req_with_upstream(
            ReadOperationRequest {
                repo_id: "repo-1".to_string(),
                operation_id: pub_resp.operation_id.clone(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap();
    assert_eq!(upstream.read_op_calls.load(Ordering::SeqCst), 0);

    // Commit was NOT cached on write, so ReadCommit fetches the server-stamped copy.
    let commit = BackendService::read_commit(
        &proxy,
        req_with_upstream(
            ReadCommitRequest {
                project_id: "proj-1".to_string(),
                commit_id: bw_resp.commit_ids[0].clone(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner()
    .commit
    .unwrap();
    assert_eq!(upstream.read_commit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        commit.external_ids.get("actor-sub").map(Vec::as_slice),
        Some(b"server-stamped".as_slice())
    );
}

#[tokio::test]
async fn daemon_batch_write_gates_pre_call_cache_clones_on_caps_and_cache_limits() {
    let upstream = BatchUpstream::default();
    let url = spawn_batch_upstream(upstream.clone()).await;

    // 1. Combined file + symlink bytes exceeding MAX_BATCH_FILE_BYTES skips write-through
    //    caching for files, symlinks, trees, views, and operations.
    let cache = Arc::new(TwoTierCache::new_ram_only(64 * 1024 * 1024));
    let proxy = DaemonProxy::new(Arc::clone(&cache), Arc::new(UpstreamPool::new(None)), None);
    let half_plus = jj_server_common::MAX_BATCH_FILE_BYTES / 2 + 1;
    let big_file = vec![b'f'; half_plus];
    let big_file_id = sha1_20(&big_file);
    let big_sym = "s".repeat(half_plus);
    let resp = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-cap".to_string(),
                files: vec![WriteFileItem {
                    content: big_file,
                    path: "big.bin".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: big_sym,
                    path: "big-lnk".to_string(),
                    expected_symlink_id: None,
                }],
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: vec![TreeEntry {
                        name: "big.bin".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: big_file_id,
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                    }],
                    expected_tree_id: None,
                }],
                commits: Vec::new(),
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-cap".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x11; 20]],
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
                }),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(cache.stats().write_through_objects, 0);
    let pub_res = resp.publish.unwrap();
    let err = OpStoreService::read_view(
        &proxy,
        req_with_upstream(
            ReadViewRequest {
                repo_id: "repo-cap".to_string(),
                view_id: pub_res.view_id,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_view_calls.load(Ordering::SeqCst), 1);

    // 2. Per-tree and cumulative tree byte caps skip oversized and over-budget trees while
    //    still caching trees within budget.
    let small_entry = TreeEntry {
        name: "a".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(vec![0x22; 20])),
        }),
    };
    let big_entry = TreeEntry {
        name: "b".repeat(200),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(vec![0x33; 20])),
        }),
    };
    let tree_cache = Arc::new(TwoTierCache::new_ram_only(8 * 1024 * 1024));
    // A single-entry `small_entry` tree encodes to ~55 bytes; cap at 90 bytes so tree 0 fits,
    // tree 1 (same size) pushes cumulative bytes over 90, and tree 2 exceeds 90 individually.
    let tree_proxy = DaemonProxy::new_with_tree_limits(
        Arc::clone(&tree_cache),
        Arc::new(UpstreamPool::new(None)),
        None,
        100,
        90,
    );
    let bw = BackendService::batch_write(
        &tree_proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-tree".to_string(),
                files: Vec::new(),
                symlinks: Vec::new(),
                trees: vec![
                    BatchTreeItem {
                        path: "t0".to_string(),
                        entries: vec![small_entry.clone()],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: "t1".to_string(),
                        entries: vec![small_entry],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: "t2".to_string(),
                        entries: vec![big_entry],
                        expected_tree_id: None,
                    },
                ],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    // Tree 0 hits cache; trees 1 and 2 were skipped before cloning and miss to upstream.
    let t0 = BackendService::read_tree(
        &tree_proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-tree".to_string(),
                tree_id: bw.tree_ids[0].clone(),
                path: String::new(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(t0.entries.len(), 1);
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 0);

    for skipped_id in [&bw.tree_ids[1], &bw.tree_ids[2]] {
        let err = BackendService::read_tree(
            &tree_proxy,
            req_with_upstream(
                ReadTreeRequest {
                    project_id: "proj-tree".to_string(),
                    tree_id: skipped_id.clone(),
                    path: String::new(),
                    page_size: 0,
                    page_token: String::new(),
                },
                &url,
                None,
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
    }
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 2);

    // 3. Caching disabled (0-byte RAM-only cache) proxies BatchWrite cleanly with no writes.
    let disabled_cache = Arc::new(TwoTierCache::new_ram_only(0));
    let disabled_proxy = DaemonProxy::new(
        Arc::clone(&disabled_cache),
        Arc::new(UpstreamPool::new(None)),
        None,
    );
    let _ = BackendService::batch_write(
        &disabled_proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-off".to_string(),
                files: vec![WriteFileItem {
                    content: b"off".to_vec(),
                    path: "off.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: "t".to_string(),
                    path: "l".to_string(),
                    expected_symlink_id: None,
                }],
                trees: Vec::new(),
                commits: Vec::new(),
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-off".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x11; 20]],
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
                }),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap();
    assert_eq!(disabled_cache.stats().write_through_objects, 0);
}
