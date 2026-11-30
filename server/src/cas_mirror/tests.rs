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
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use cc_common::backend::{Commit, File, Signature, TreeEntry, TreeValue, tree_value};
use cc_common::cloudjj_v1::MirrorTreeRequest;
use cc_common::cloudjj_v1::admin_server::Admin;
use cc_common::reapi::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
use cc_common::reapi::build::bazel::remote::execution::v2::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};
use cc_common::reapi::build::bazel::remote::execution::v2::{
    BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, Digest, FindMissingBlobsRequest,
    FindMissingBlobsResponse, batch_update_blobs_response,
};
use cc_common::reapi::google::bytestream::byte_stream_client::ByteStreamClient;
use cc_common::reapi::google::bytestream::byte_stream_server::{ByteStream, ByteStreamServer};
use cc_common::reapi::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse,
};
use futures::StreamExt as _;
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use tonic::{Code, Request, Response, Status};

use super::*;
use crate::auth::AuthorizedStoreFactory;
use crate::hash_utils::{
    compute_git_tree_hash, try_compute_git_blob_hash, verify_or_compute_git_commit_hash,
};
use crate::metrics::ServerMetrics;
use crate::workspace_actions::{CloudJjWorkspacesService, WorkspacesConfig};

#[derive(Default)]
struct FakeCasState {
    blobs: HashMap<(String, String), Vec<u8>>,
    find_missing_calls: usize,
    batch_calls: usize,
    max_batch_items: usize,
    max_batch_bytes: usize,
    bytestream_writes: usize,
    auth_headers: HashSet<String>,
}

#[derive(Clone, Default)]
struct FakeCas(Arc<Mutex<FakeCasState>>);

impl FakeCas {
    fn record_auth<T>(&self, req: &Request<T>) {
        if let Some(v) = req.metadata().get("authorization") {
            self.0
                .lock()
                .unwrap()
                .auth_headers
                .insert(v.to_str().unwrap().to_string());
        }
    }

    fn has(&self, instance: &str, content: &[u8]) -> bool {
        self.0
            .lock()
            .unwrap()
            .blobs
            .contains_key(&(instance.to_string(), sha_hex(content)))
    }
}

fn sha_hex(content: &[u8]) -> String {
    hex::encode(Sha256::digest(content))
}

#[tonic::async_trait]
impl ContentAddressableStorage for FakeCas {
    async fn find_missing_blobs(
        &self,
        request: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        self.record_auth(&request);
        let req = request.into_inner();
        let mut state = self.0.lock().unwrap();
        state.find_missing_calls += 1;
        assert!(req.blob_digests.len() <= FIND_MISSING_CHUNK_SIZE);
        let missing = req
            .blob_digests
            .into_iter()
            .filter(|d| {
                !state
                    .blobs
                    .contains_key(&(req.instance_name.clone(), d.hash.clone()))
            })
            .collect();
        Ok(Response::new(FindMissingBlobsResponse {
            missing_blob_digests: missing,
        }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        self.record_auth(&request);
        let req = request.into_inner();
        let encoded = req.encoded_len();
        if encoded > MAX_INLINE_BLOB_BYTES {
            return Err(Status::resource_exhausted("batch exceeds 2 MiB"));
        }
        let mut state = self.0.lock().unwrap();
        state.batch_calls += 1;
        state.max_batch_items = state.max_batch_items.max(req.requests.len());
        state.max_batch_bytes = state.max_batch_bytes.max(encoded);
        let mut responses = Vec::new();
        for r in req.requests {
            let digest = r.digest.unwrap();
            assert_eq!(digest.hash, sha_hex(&r.data));
            assert_eq!(digest.size_bytes as usize, r.data.len());
            state
                .blobs
                .insert((req.instance_name.clone(), digest.hash.clone()), r.data);
            responses.push(batch_update_blobs_response::Response {
                digest: Some(digest),
                status: None,
            });
        }
        Ok(Response::new(BatchUpdateBlobsResponse { responses }))
    }
}

#[tonic::async_trait]
impl ByteStream for FakeCas {
    type ReadStream = futures::stream::BoxStream<'static, Result<ReadResponse, Status>>;

    async fn read(
        &self,
        _request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        Err(Status::unimplemented("read"))
    }

    async fn write(
        &self,
        request: Request<tonic::Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.record_auth(&request);
        let mut stream = request.into_inner();
        let mut resource = String::new();
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            assert_eq!(chunk.write_offset as usize, data.len());
            if resource.is_empty() {
                resource = chunk.resource_name.clone();
            }
            data.extend_from_slice(&chunk.data);
            if chunk.finish_write {
                break;
            }
        }
        // `{instance}/uploads/{uuid}/blobs/{hash}/{size}`
        let parts: Vec<&str> = resource.split('/').collect();
        let blobs_at = parts.iter().position(|p| *p == "blobs").unwrap();
        assert_eq!(parts[blobs_at - 2], "uploads");
        let instance = parts[..blobs_at - 2].join("/");
        let hash = parts[blobs_at + 1].to_string();
        assert_eq!(parts[blobs_at + 2].parse::<usize>().unwrap(), data.len());
        assert_eq!(hash, sha_hex(&data));
        let size = data.len() as i64;
        let mut state = self.0.lock().unwrap();
        state.bytestream_writes += 1;
        state.blobs.insert((instance, hash), data);
        Ok(Response::new(WriteResponse {
            committed_size: size,
        }))
    }

    async fn query_write_status(
        &self,
        _request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("query_write_status"))
    }
}

async fn spawn_fake_cas(cas: FakeCas) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(
                ContentAddressableStorageServer::new(cas.clone())
                    .max_decoding_message_size(16 * 1024 * 1024),
            )
            .add_service(ByteStreamServer::new(cas).max_decoding_message_size(16 * 1024 * 1024))
            .serve_with_incoming(incoming)
            .await;
    });
    (addr, handle)
}

fn file_entry(name: &str, id: Vec<u8>) -> TreeEntry {
    TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id,
                executable: false,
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

async fn put_file(store: &CompositeStore, project: &str, content: &[u8]) -> Vec<u8> {
    let id = try_compute_git_blob_hash(content).unwrap();
    store
        .put_file(project, &id, Bytes::copy_from_slice(content))
        .await
        .unwrap();
    id
}

async fn put_tree(store: &CompositeStore, project: &str, mut entries: Vec<TreeEntry>) -> Vec<u8> {
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    let id = compute_git_tree_hash(&entries).unwrap();
    store.put_tree(project, &id, &entries).await.unwrap();
    id
}

async fn put_commit(store: &CompositeStore, project: &str, tree_id: Vec<u8>) -> Vec<u8> {
    let sig = Signature {
        name: "Tester".into(),
        email: "tester@example.com".into(),
        ..Default::default()
    };
    let mut commit = Commit {
        change_id: vec![7; cc_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![cc_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![tree_id],
        description: "mirror me\n".into(),
        author: Some(sig.clone()),
        committer: Some(sig),
        ..Default::default()
    };
    let id = verify_or_compute_git_commit_hash(&mut commit).unwrap();
    commit.commit_id = id.clone();
    store.put_commit(project, &id, &commit).await.unwrap();
    id
}

async fn new_store(project: &str) -> Arc<CompositeStore> {
    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project(project, Some(project), None)
        .await
        .unwrap();
    store
}

fn mirror_for(addr: SocketAddr, token_path: Option<&Path>) -> CasMirror {
    CasMirror::connect_lazy(&CasMirrorConfig {
        endpoint: format!("grpc://{addr}"),
        instance_name: "cloud-jj".into(),
        mirror_instance_names: vec!["cloud-jj".into(), "cloud-jj/agents".into()],
        token_path: token_path.map(Path::to_path_buf),
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn endpoint_schemes_normalize() {
    assert_eq!(
        normalize_cas_endpoint("grpc://127.0.0.1:28980").unwrap(),
        "http://127.0.0.1:28980"
    );
    assert_eq!(
        normalize_cas_endpoint("grpcs://cas.example.com:443").unwrap(),
        "https://cas.example.com:443"
    );
    assert_eq!(
        normalize_cas_endpoint("localhost:8980").unwrap(),
        "http://localhost:8980"
    );
    assert!(normalize_cas_endpoint("ftp://x").is_err());
    assert!(normalize_cas_endpoint("  ").is_err());
    let res = bytestream_write_resource("cloud-jj/agents", "ab", 3);
    assert!(res.starts_with("cloud-jj/agents/uploads/"), "{res}");
    assert!(res.ends_with("/blobs/ab/3"), "{res}");
    assert!(bytestream_write_resource("", "ab", 3).starts_with("uploads/"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mirrors_missing_blobs_with_batches_bytestream_and_large_blob_instances() {
    let project = "proj-mirror";
    let store = new_store(project).await;
    let small = b"small file\n".to_vec();
    let medium = vec![b'm'; 300 * 1024];
    let big: Vec<u8> = (0..3 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    let small_id = put_file(&store, project, &small).await;
    let medium_id = put_file(&store, project, &medium).await;
    let big_id = put_file(&store, project, &big).await;
    let empty_id = put_file(&store, project, b"").await;
    let sub = put_tree(
        &store,
        project,
        vec![
            file_entry("dup.txt", small_id.clone()),
            file_entry("big.bin", big_id),
        ],
    )
    .await;
    let root = put_tree(
        &store,
        project,
        vec![
            file_entry("a.txt", small_id),
            file_entry("empty", empty_id),
            file_entry("medium.bin", medium_id),
            tree_entry("sub", sub),
        ],
    )
    .await;
    let commit = put_commit(&store, project, root.clone()).await;

    let cas = FakeCas::default();
    // The small blob is already cached.
    cas.0
        .lock()
        .unwrap()
        .blobs
        .insert(("cloud-jj".to_string(), sha_hex(&small)), small.clone());
    let (addr, server) = spawn_fake_cas(cas.clone()).await;
    let token_dir = tempfile::tempdir().unwrap();
    let token_path = token_dir.path().join("token");
    std::fs::write(&token_path, "secret-token\n").unwrap();
    let mirror = mirror_for(addr, Some(&token_path));

    let stats = mirror
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap();
    assert_eq!(stats.tree_id, hex::encode(&root));
    assert_eq!(stats.total_blobs, 3, "empty blob skipped, duplicate folded");
    assert_eq!(stats.uploaded_blobs, 2);
    assert_eq!(stats.uploaded_bytes, (medium.len() + big.len()) as i64);
    for content in [&small, &medium, &big] {
        assert!(cas.has("cloud-jj", content));
    }
    // Blobs of 256 KiB or more are replicated to the extra instance; small ones are not.
    assert!(cas.has("cloud-jj/agents", &medium));
    assert!(cas.has("cloud-jj/agents", &big));
    assert!(!cas.has("cloud-jj/agents", &small));
    {
        let state = cas.0.lock().unwrap();
        assert_eq!(
            state.bytestream_writes, 2,
            "3 MiB blob goes through ByteStream"
        );
        assert!(state.max_batch_bytes <= MAX_INLINE_BLOB_BYTES);
        assert_eq!(
            state.auth_headers,
            HashSet::from(["Bearer secret-token".to_string()])
        );
    }

    // A second mirror finds everything present.
    let again = mirror
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap();
    assert_eq!(again.total_blobs, 3);
    assert_eq!(again.uploaded_blobs, 0);
    assert_eq!(again.uploaded_bytes, 0);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_small_blobs_chunk_find_missing_and_coalesce_batches() {
    let project = "proj-many";
    let store = new_store(project).await;
    let mut entries = Vec::new();
    let mut total_bytes = 0;
    for i in 0..1_500 {
        let content = format!("file {i}\n{}", "x".repeat(i % 2_000)).into_bytes();
        total_bytes += content.len();
        let id = put_file(&store, project, &content).await;
        entries.push(file_entry(&format!("f{i:04}"), id));
    }
    let root = put_tree(&store, project, entries).await;
    let commit = put_commit(&store, project, root).await;

    let cas = FakeCas::default();
    let (addr, server) = spawn_fake_cas(cas.clone()).await;
    let stats = mirror_for(addr, None)
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap();
    assert_eq!(stats.total_blobs, 1_500);
    assert_eq!(stats.uploaded_blobs, 1_500);
    assert_eq!(stats.uploaded_bytes, total_bytes as i64);
    let state = cas.0.lock().unwrap();
    assert_eq!(
        state.find_missing_calls, 2,
        "1,500 digests in chunks of 1,000"
    );
    assert!(state.max_batch_items <= 64);
    assert!(state.batch_calls >= 1_500usize.div_ceil(64));
    assert!(state.max_batch_bytes <= MAX_INLINE_BLOB_BYTES);
    assert!(state.auth_headers.is_empty(), "no token file configured");
    drop(state);
    server.abort();
}

fn admin_with_mirror(
    store: Arc<CompositeStore>,
    mirror: Option<CasMirror>,
) -> (
    crate::workspace_actions::CloudJjAdminService,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
    let svc = CloudJjWorkspacesService::new(
        AuthorizedStoreFactory::new(store),
        ServerMetrics::new(),
        WorkspacesConfig {
            index_dir: dir.path().to_path_buf(),
            cas_mirror: mirror.map(Arc::new),
            ..WorkspacesConfig::default()
        },
    );
    (svc.admin_service(), dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admin_mirror_tree_uses_configured_cas() {
    let project = "proj-admin";
    let store = new_store(project).await;
    let content = b"hello mirror\n".to_vec();
    let id = put_file(&store, project, &content).await;
    let root = put_tree(&store, project, vec![file_entry("hello.txt", id)]).await;
    let commit = put_commit(&store, project, root.clone()).await;
    let request = || {
        Request::new(MirrorTreeRequest {
            project_id: project.into(),
            commit_id: hex::encode(&commit),
        })
    };

    let (unconfigured, _d1) = admin_with_mirror(store.clone(), None);
    let err = unconfigured.mirror_tree(request()).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("--bazel-cas-endpoint"), "{err}");

    let cas = FakeCas::default();
    let (addr, server) = spawn_fake_cas(cas.clone()).await;
    let (admin, _d2) = admin_with_mirror(store.clone(), Some(mirror_for(addr, None)));
    let resp = admin.mirror_tree(request()).await.unwrap().into_inner();
    assert_eq!(resp.tree_id, hex::encode(&root));
    assert_eq!(resp.total_blobs, 1);
    assert_eq!(resp.uploaded_blobs, 1);
    assert_eq!(resp.uploaded_bytes, content.len() as i64);
    assert!(cas.has("cloud-jj", &content));

    let bad = admin
        .mirror_tree(Request::new(MirrorTreeRequest {
            project_id: project.into(),
            commit_id: "zz".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(bad.code(), Code::InvalidArgument);
    let missing = admin
        .mirror_tree(Request::new(MirrorTreeRequest {
            project_id: project.into(),
            commit_id: "ab".repeat(20),
        }))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::NotFound);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreachable_cas_reports_unavailable() {
    let project = "proj-down";
    let store = new_store(project).await;
    let id = put_file(&store, project, b"x\n").await;
    let root = put_tree(&store, project, vec![file_entry("x", id)]).await;
    let commit = put_commit(&store, project, root).await;
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let err = mirror_for(addr, None)
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable, "{err}");
}

// Mirrors `bb-deployments/bare/config/storage.jsonnet` (chunked local CAS) with small block
// files in the test's working directory.
const BB_STORAGE_CONFIG: &str = r#"
local localStore(dir, keyMapBytes, blockBytes, newBlocks) = {
  'local': {
    keyLocationMap: {
      onBlockDevice: { file: { path: dir + '/key_location_map', sizeBytes: keyMapBytes } },
      maximumGetAttempts: 16,
      maximumPutAttempts: 64,
    },
    oldBlocks: 2,
    currentBlocks: 6,
    newBlocks: newBlocks,
    blocksOnBlockDevice: {
      source: { file: { path: dir + '/blocks', sizeBytes: blockBytes } },
      spareBlocks: 2,
    },
  },
};
{
  grpcServers: [{
    listenAddresses: [std.extVar('BB_LISTEN_ADDR')],
    authenticationPolicy: { allow: {} },
  }],
  maximumMessageSizeBytes: 2 * 1024 * 1024,
  contentAddressableStorageServer: {
    contentAddressableStorage: {
      chunkStorage: localStore('storage-cs', 4 * 1024 * 1024, 256 * 1024 * 1024, 2) + {
        'local'+: {
          chunkingParameters: { minChunkSizeBytes: 256 * 1024, horizonSizeBytes: 8 * 256 * 1024 },
        },
      },
      chunkMappingStorage: localStore('storage-cms', 1024 * 1024, 16 * 1024 * 1024, 1),
    },
    getAuthorizer: { allow: {} },
    putAuthorizer: { allow: {} },
    findMissingAuthorizer: { allow: {} },
    maximumChunkCount: 100000,
  },
}
"#;

/// Spawns a real `bb_storage` when `JJ_CC_BB_STORAGE_BIN` points at the binary and mirrors a
/// commit into it, then verifies every blob is present and readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_buildbarn_mirror_roundtrip() {
    let Some(bin) = std::env::var_os("JJ_CC_BB_STORAGE_BIN") else {
        eprintln!("skipping live_buildbarn_mirror_roundtrip: set JJ_CC_BB_STORAGE_BIN");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("storage.jsonnet");
    std::fs::write(&cfg, BB_STORAGE_CONFIG).unwrap();
    for sub in ["storage-cs", "storage-cms"] {
        std::fs::create_dir_all(dir.path().join(sub)).unwrap();
    }
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let log = std::fs::File::create(dir.path().join("bb_storage.log")).unwrap();
    let mut child = std::process::Command::new(bin)
        .arg(&cfg)
        .env("BB_LISTEN_ADDR", addr.to_string())
        .current_dir(dir.path())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while tokio::net::TcpStream::connect(addr).await.is_err() {
        if let Ok(Some(status)) = child.try_wait() {
            panic!(
                "bb_storage exited with {status}: {}",
                std::fs::read_to_string(dir.path().join("bb_storage.log")).unwrap_or_default()
            );
        }
        assert!(
            std::time::Instant::now() < deadline,
            "bb_storage did not start"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let _child = Kill(child);

    let project = "proj-live";
    let store = new_store(project).await;
    let small = b"live small\n".to_vec();
    let medium = vec![b'q'; 512 * 1024];
    let big: Vec<u8> = (0..5 * 1024 * 1024).map(|i| (i % 241) as u8).collect();
    let mut entries = Vec::new();
    for (name, content) in [("small", &small), ("medium", &medium), ("big", &big)] {
        let id = put_file(&store, project, content).await;
        entries.push(file_entry(name, id));
    }
    let root = put_tree(&store, project, entries).await;
    let commit = put_commit(&store, project, root).await;

    let mirror = mirror_for(addr, None);
    let stats = mirror
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap();
    assert_eq!(stats.total_blobs, 3);
    assert_eq!(stats.uploaded_blobs, 3);
    let again = mirror
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap();
    assert_eq!(
        again.uploaded_blobs, 0,
        "Buildbarn reports every blob present"
    );

    let endpoint = format!("http://{addr}");
    let mut cas = ContentAddressableStorageClient::connect(endpoint.clone())
        .await
        .unwrap();
    for instance in ["cloud-jj", "cloud-jj/agents"] {
        let digests: Vec<Digest> = [&small, &medium, &big]
            .iter()
            .filter(|c| instance == "cloud-jj" || c.len() >= LARGE_BLOB_MULTI_INSTANCE_BYTES)
            .map(|c| Digest {
                hash: sha_hex(c),
                size_bytes: c.len() as i64,
            })
            .collect();
        let missing = cas
            .find_missing_blobs(FindMissingBlobsRequest {
                instance_name: instance.into(),
                blob_digests: digests,
                digest_function: 1,
            })
            .await
            .unwrap()
            .into_inner()
            .missing_blob_digests;
        assert!(missing.is_empty(), "{instance}: {missing:?}");
    }
    let mut bs = ByteStreamClient::connect(endpoint)
        .await
        .unwrap()
        .max_decoding_message_size(16 * 1024 * 1024);
    let mut stream = bs
        .read(ReadRequest {
            resource_name: format!("cloud-jj/blobs/{}/{}", sha_hex(&big), big.len()),
            read_offset: 0,
            read_limit: 0,
        })
        .await
        .unwrap()
        .into_inner();
    let mut read_back = Vec::new();
    while let Some(chunk) = stream.next().await {
        read_back.extend_from_slice(&chunk.unwrap().data);
    }
    assert_eq!(read_back, big);
}

async fn wait_for_cas_blob(
    cas: &FakeCas,
    instance: &str,
    sha_hex: &str,
    timeout: std::time::Duration,
) -> Option<Vec<u8>> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Some(bytes) = cas
            .0
            .lock()
            .unwrap()
            .blobs
            .get(&(instance.to_string(), sha_hex.to_string()))
            .cloned()
        {
            return Some(bytes);
        }
        if std::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_put_file_mirrors_small_large_and_bytestream_without_mirror_tree() {
    let cas = FakeCas::default();
    let (addr, _server) = spawn_fake_cas(cas.clone()).await;
    let mirror = Arc::new(mirror_for(addr, None));
    let project = "proj-async";
    let store = (*new_store(project).await)
        .clone()
        .with_cas_mirror(Arc::clone(&mirror));

    let small = b"async small file\n".to_vec();
    let empty = Vec::new();
    let medium = vec![b'm'; LARGE_BLOB_MULTI_INSTANCE_BYTES + 128];
    let big: Vec<u8> = (0..MAX_INLINE_BLOB_BYTES + 65_536)
        .map(|i| (i % 251) as u8)
        .collect();

    let s_id = put_file(&store, project, &small).await;
    let _e_id = put_file(&store, project, &empty).await;
    let m_id = put_file(&store, project, &medium).await;
    let b_id = put_file(&store, project, &big).await;
    let root = put_tree(
        &store,
        project,
        vec![
            file_entry("small.txt", s_id),
            file_entry("medium.bin", m_id),
            file_entry("big.bin", b_id),
        ],
    )
    .await;
    let commit = put_commit(&store, project, root).await;

    let wait = std::time::Duration::from_secs(5);
    assert_eq!(
        wait_for_cas_blob(&cas, "cloud-jj", &sha_hex(&small), wait).await,
        Some(small.clone())
    );
    assert_eq!(
        wait_for_cas_blob(&cas, "cloud-jj", &sha_hex(&medium), wait).await,
        Some(medium.clone())
    );
    assert_eq!(
        wait_for_cas_blob(&cas, "cloud-jj/agents", &sha_hex(&medium), wait).await,
        Some(medium.clone())
    );
    assert_eq!(
        wait_for_cas_blob(&cas, "cloud-jj", &sha_hex(&big), wait).await,
        Some(big.clone())
    );
    assert_eq!(
        wait_for_cas_blob(&cas, "cloud-jj/agents", &sha_hex(&big), wait).await,
        Some(big.clone())
    );
    assert!(
        !cas.has("cloud-jj", &empty),
        "empty blob should not be uploaded"
    );
    assert!(
        cas.0.lock().unwrap().bytestream_writes >= 2,
        "2 MiB+ blob should stream to both instances"
    );

    // Explicit MirrorTree afterwards sees all blobs already present (0 uploads).
    let stats = mirror
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap();
    assert_eq!(stats.total_blobs, 3);
    assert_eq!(stats.uploaded_blobs, 0);
    assert_eq!(mirror.dropped_total(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_put_file_from_temp_file_mirrors_spilled_blob() {
    let cas = FakeCas::default();
    let (addr, _server) = spawn_fake_cas(cas.clone()).await;
    let mirror = Arc::new(mirror_for(addr, None));
    let project = "proj-async-spilled";
    let store = (*new_store(project).await)
        .clone()
        .with_cas_mirror(Arc::clone(&mirror));

    let payload = vec![b's'; LARGE_BLOB_MULTI_INSTANCE_BYTES + 1024];
    let file_id = try_compute_git_blob_hash(&payload).unwrap();
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(tmp.path(), &payload).unwrap();

    store
        .put_file_from_temp_file(project, &file_id, tmp.path(), payload.len() as u64)
        .await
        .unwrap();

    let wait = std::time::Duration::from_secs(5);
    assert_eq!(
        wait_for_cas_blob(&cas, "cloud-jj", &sha_hex(&payload), wait).await,
        Some(payload.clone())
    );
    assert_eq!(
        wait_for_cas_blob(&cas, "cloud-jj/agents", &sha_hex(&payload), wait).await,
        Some(payload)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_mirror_disabled_skips_background_uploads_while_mirror_tree_works() {
    let cas = FakeCas::default();
    let (addr, _server) = spawn_fake_cas(cas.clone()).await;
    let mirror = Arc::new(
        CasMirror::connect_lazy(&CasMirrorConfig {
            endpoint: format!("grpc://{addr}"),
            instance_name: "cloud-jj".into(),
            mirror_instance_names: vec!["cloud-jj".into(), "cloud-jj/agents".into()],
            async_mirror: false,
            ..Default::default()
        })
        .unwrap(),
    );
    assert!(!mirror.is_async_mirror_enabled());
    let project = "proj-no-async";
    let store = (*new_store(project).await)
        .clone()
        .with_cas_mirror(Arc::clone(&mirror));

    let payload = b"explicit mirror only\n".to_vec();
    let id = put_file(&store, project, &payload).await;
    let root = put_tree(&store, project, vec![file_entry("only.txt", id)]).await;
    let commit = put_commit(&store, project, root).await;

    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert!(
        cas.0.lock().unwrap().blobs.is_empty(),
        "background uploads must not run when async_mirror is false"
    );

    let stats = mirror
        .mirror_commit(&store, project, &commit)
        .await
        .unwrap();
    assert_eq!(stats.total_blobs, 1);
    assert_eq!(stats.uploaded_blobs, 1);
    assert!(cas.has("cloud-jj", &payload));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_mirror_backpressure_drops_and_reports_to_metrics() {
    // Point at a closed port with a tiny queue budget so blobs exceed max_queue_bytes immediately.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let unused_addr = listener.local_addr().unwrap();
    drop(listener);

    let mirror = Arc::new(
        CasMirror::connect_lazy(&CasMirrorConfig {
            endpoint: format!("grpc://{unused_addr}"),
            instance_name: "cloud-jj".into(),
            mirror_instance_names: vec!["cloud-jj".into()],
            async_mirror: true,
            uploaders: 1,
            max_queue_bytes: 16,
            ..Default::default()
        })
        .unwrap(),
    );
    let metrics = ServerMetrics::new();
    metrics.attach_cas_mirror_dropped(mirror.dropped_counter());

    let project = "proj-drop";
    let store = (*new_store(project).await)
        .clone()
        .with_cas_mirror(Arc::clone(&mirror));

    // Each blob is larger than the 16-byte queue cap, so put_file must still succeed immediately
    // and record drops without blocking.
    for i in 0..3u8 {
        let payload = vec![i + 1; 64];
        let _ = put_file(&store, project, &payload).await;
    }

    assert_eq!(mirror.dropped_total(), 3);
    assert_eq!(metrics.snapshot().cas_mirror_dropped_total, 3);
    assert!(
        metrics
            .render_prometheus()
            .contains("cloudjj_cas_mirror_dropped_total 3"),
        "Prometheus output should export cas_mirror_dropped_total"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_mirror_skips_failed_metadata_writes() {
    let cas = FakeCas::default();
    let (addr, _server) = spawn_fake_cas(cas.clone()).await;
    let mirror = Arc::new(mirror_for(addr, None));
    let store = CompositeStore::in_memory().with_cas_mirror(Arc::clone(&mirror));

    let payload = b"unregistered project blob\n".to_vec();
    let id = try_compute_git_blob_hash(&payload).unwrap();
    assert!(
        store
            .put_file("no-such-project", &id, Bytes::from(payload))
            .await
            .is_err()
    );

    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert!(
        cas.0.lock().unwrap().blobs.is_empty(),
        "failed put_file must not enqueue blobs to CAS"
    );
}
